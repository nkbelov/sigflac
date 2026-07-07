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

#[derive(Clone)]
struct SharedState<K, V>(Arc<Mutex<State<K, V>>>);

#[derive(Clone)]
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
    pub fn new(rt: Handle, worker: W) -> Self {
        let shared = SharedState(Arc::new(Mutex::new(State::<K, V>::new())));

        Self {
            rt,
            state: shared,
            worker,
        }
    }

    pub async fn get(&self, key: &K) -> Result<V, ()> {
        let generation: usize;
        let mut watch_rx: tokio::sync::watch::Receiver<Option<V>>;

        {
            let mut state = self.state.0.lock().unwrap();

            if let Some(task_state) = state.map.get_mut(key) {
                task_state.waiters += 1;
                generation = task_state.generation;
                watch_rx = task_state.watch_rx.clone();
            } else {
                let fut = self.worker.make_future(key.clone());
                let (tx, rx) = watch::channel(None);

                let task_handle = self.rt.spawn(async move {
                    let val = fut.await;
                    tx.send_replace(Some(val));
                });

                let g = state.next_generation();

                let task_state = TaskState {
                    generation: g,
                    waiters: 1,
                    handle: task_handle,
                    watch_rx: rx.clone(),
                };

                state.map.insert(key.clone(), task_state);

                generation = g;
                watch_rx = rx;
            }
        }

        defer! {
            let mut state = self.state.0.lock().unwrap();
            let Some(task_state) = state.map.get_mut(key) else {
                return;
            };

            if task_state.generation != generation { return; }
            task_state.waiters -= 1;
            if task_state.waiters == 0 {
                task_state.handle.abort();
            }
        }

        loop {
            _ = watch_rx.changed().await;

            let val = (*watch_rx.borrow_and_update()).clone();
            match val {
                None => continue,
                Some(val) => return Ok(val.clone()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::ready,
        sync::atomic::{AtomicBool, AtomicUsize},
        time::Duration,
    };

    use super::*;
    use tokio::{runtime::Runtime, sync::Barrier, task::JoinError};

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

    #[test]
    fn deduplicates() {
        let rt = make_rt();
        let handle = rt.handle();

        let counter = Arc::new(AtomicUsize::new(0));
        let c_clone = counter.clone();

        let barrier = Arc::new(Barrier::new(2));

        let worker = move |_key| {
            let c = c_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

            let barrier_c = barrier.clone();
            async move {
                barrier_c.wait().await;
                return c;
            }
        };

        rt.block_on(async move {
            let group = Group::new(handle.clone(), worker);

            let group_c = group.clone();
            tokio::spawn(async move {
                let val = group_c.get(&0).await;
                assert_eq!(val, Ok(1));
            });

            let group_c = group.clone();
            tokio::spawn(async move {
                let val = group_c.get(&0).await;
                assert_eq!(val, Ok(1));
            });
        });
    }

    #[test]
    #[ntest::timeout(1000)]
    fn cancels() {
        let rt = make_rt();
        let handle = rt.handle();
        let handle_c = handle.clone();

        let barrier = Arc::new(Barrier::new(2));
        let barrier_c = barrier.clone();

        let worker = move |_key: usize| {
            let b = barrier_c.clone();
            async move {
                let ready = AtomicBool::new(false);
                defer! {
                    assert!(!ready.load(std::sync::atomic::Ordering::Relaxed));
                }

                b.wait().await;
                tokio::time::sleep(Duration::from_millis(1000)).await;
                ready.store(true, std::sync::atomic::Ordering::Relaxed);

                return 0;
            }
        };

        let barrier_c = barrier.clone();
        rt.block_on(async move {
            let handle = tokio::spawn(async move {
                let group = Group::new(handle_c.clone(), worker);
                let val = group.get(&0).await;
                assert!(matches!(val, Err(_)));
            });

            barrier_c.wait().await;
            handle.abort();

            let result = handle.await;
            assert!(result.unwrap_err().is_cancelled());
        });
    }
}
