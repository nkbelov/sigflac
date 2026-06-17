use std::{
    collections::HashMap,
    hash::Hash,
    ops::Deref,
    sync::{Arc, Mutex},
};

use scopeguard::defer;
use tokio::{
    runtime::{Handle, Runtime},
    sync::watch,
    task::{AbortHandle, JoinHandle},
};

struct TaskState<V> {
    generation: usize,
    waiters: usize,
    handle: JoinHandle<()>,
    watch_rx: tokio::sync::watch::Receiver<Option<V>>,
}

struct State<K, V> {
    generation: usize,
    map: HashMap<K, TaskState<V>>,
}

impl<K, V> State<K, V> {
    fn new() -> Self {
        Self {
            generation: 0,
            map: HashMap::default(),
        }
    }
}

impl<K, V> State<K, V>
where
    K: Eq + Hash,
{
    fn next_generation(&mut self) -> usize {
        let ret = self.generation;
        self.generation += 1;
        return ret;
    }

    fn decrement(&mut self, key: &K, generation: usize) {
        let Some(state) = self.map.get_mut(key) else {
            return;
        };

        if state.generation != generation {
            return;
        }
        state.waiters -= 1;
        if state.waiters == 0 {
            state.handle.abort();
            self.map.remove(key);
        }
    }
}

struct SharedState<K, V>(Arc<Mutex<State<K, V>>>);

pub struct Group<K, V, W> {
    rt: tokio::runtime::Handle,
    state: SharedState<K, V>,
    worker: W,
}

pub trait Worker<K, V>: Send + Sync {
    type F: Future<Output = V>;

    fn make_future(&self, key: K) -> Self::F;
}

impl<T, K, V, Fut> Worker<K, V> for T
where
    T: Fn(K) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = V> + Send + 'static,
{
    type F = Fut;
    
    fn make_future(&self, key: K) -> Self::F {
        self(key)
    }
}

impl<K, V, W> Group<K, V, W>
where
    K: Hash + Eq + Send + Sync + Clone,
    V: Clone + Send + Sync + 'static,
    W: Worker<K, V>,
    W::F: Future<Output = V> + Send + 'static,
{
    fn new(rt: Handle, worker: W) -> Self {
        let shared = SharedState(Arc::new(Mutex::new(State::<K, V>::new())));

        Self {
            rt,
            state: shared,
            worker,
        }
    }

    async fn get(&self, key: &K) -> Result<V, ()> {
        let mut state = self.state.0.lock().unwrap();
        let task_state = state.map.get_mut(key);

        let generation: usize;

        let mut rx = match task_state {
            Some(task_state) => {
                task_state.waiters += 1;
                generation = task_state.generation;
                task_state.watch_rx.clone()
            }
            None => {
                let fut = self.worker.make_future(key.clone());
                let (tx, rx) = watch::channel(None);

                let task_handle = self.rt.spawn(async move {
                    let val = fut.await;
                    tx.send_replace(Some(val));
                });

                let g = state.next_generation();

                let state = TaskState {
                    generation: g,
                    waiters: 1,
                    handle: task_handle,
                    watch_rx: rx.clone(),
                };

                generation = g;

                rx
            }
        };

        std::mem::drop(state);

        defer! {
            let mut state = self.state.0.lock().unwrap();
            let Some(task_state) = state.map.get_mut(key) else {
                return;
            };

            if task_state.generation != generation { return; }
            task_state.waiters -= 1;
        }

        loop {
            _ = rx.changed().await;

            let val = (*rx.borrow_and_update()).clone();
            match val {
                None => continue,
                Some(val) => return Ok(val.clone()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::runtime::Runtime;

    fn make_rt() -> Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .name("test-runtime")
            .build()
            .unwrap()
    }

    #[test]
    fn executes_one() {
        let rt = make_rt();
        let handle = rt.handle();

        async fn worker(key: usize) -> usize {
            return key;
        }
       
        rt.block_on(async move {
            let group = Group::new(handle.clone(), worker);
            let val = group.get(&0).await;
            assert_eq!(val, Ok(0));
        });
    }
}

