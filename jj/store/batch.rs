//! Coalescing of concurrent reads. jj reads many objects at once (a tree diff, an index
//! build, a checkout); each read joins the pending batch, and a flush on the store runtime
//! — a moment later, so concurrent reads can join — fetches the whole batch in one RPC. Up to
//! `MAX_IN_FLIGHT` fetches of a kind run at once: a read made while one is in flight goes out at
//! the next flush rather than waiting for it to return. A read of a key a fetch is already reading
//! joins that fetch: nothing is fetched twice at once.
//!
//! Foreground reads take priority over background prefetches: `FOREGROUND_RESERVE` slots stay
//! reserved for foreground work, a foreground read for a queued background key promotes that key,
//! and keys whose waiters have all been dropped are pruned before issuing RPCs.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::oneshot;
use tonic::Status;

use crate::shared;

/// How long a flush waits for concurrent reads to join its batch.
const GATHER: Duration = Duration::from_millis(1);

/// How many fetches of one kind run at once. A request's round trip is most of a small read, so
/// overlapping them is what lets concurrent readers go at the network's pace rather than one
/// request's; the bound keeps one client from flooding the SCM.
pub(crate) const MAX_IN_FLIGHT: usize = 8;

/// In-flight slots reserved exclusively for foreground reads so background prefetches cannot
/// starve interactive VFS reads.
pub(crate) const FOREGROUND_RESERVE: usize = 2;

const MAX_BG_IN_FLIGHT: usize = MAX_IN_FLIGHT - FOREGROUND_RESERVE;

/// Scheduling priority for a batched fetch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    Foreground,
    Background,
}

type Fetch<K, V> =
    dyn Fn(Vec<K>) -> BoxFuture<'static, Result<HashMap<K, V>, Status>> + Send + Sync;

pub struct Batcher<K, V> {
    state: Mutex<State<K, V>>,
    fetch: Box<Fetch<K, V>>,
    max: usize,
    /// What it fetches, for its statistics (`crate::calls::fetches`).
    kind: &'static str,
}

/// A reader waiting for a key's value.
type Waiter<V> = oneshot::Sender<Result<Option<V>, Status>>;

/// A batch's keys, each with the readers waiting for it.
type Readers<K, V> = Vec<(K, Vec<Waiter<V>>)>;

struct Waiting<V> {
    priority: Priority,
    generation: u64,
    waiters: Vec<Waiter<V>>,
}

struct State<K, V> {
    waiting: HashMap<K, Waiting<V>>,
    fg_order: VecDeque<(K, u64)>,
    bg_order: VecDeque<(K, u64)>,
    next_gen: u64,
    /// The keys the fetches in flight are reading, with every reader waiting for each.
    inflight: HashMap<K, Vec<Waiter<V>>>,
    /// A flush is gathering: it will send what is waiting.
    gathering: bool,
    /// Fetches in flight.
    active: usize,
}

/// Releases in-flight state and fails waiters if `fetch_batch` panics or is cancelled mid-await.
struct InFlightGuard<K, V>
where
    K: Hash + Eq + Clone + Send + 'static,
    V: Clone + Send + 'static,
{
    batcher: Arc<Batcher<K, V>>,
    keys: Vec<K>,
    completed: bool,
}

impl<K, V> Drop for InFlightGuard<K, V>
where
    K: Hash + Eq + Clone + Send + 'static,
    V: Clone + Send + 'static,
{
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let keys = std::mem::take(&mut self.keys);
        let (batch, next) = self.batcher.finish_inflight(keys);
        self.batcher.send(next);
        for (_, waiters) in batch {
            for w in waiters {
                let _ = w.send(Err(Status::internal("a batched fetch aborted")));
            }
        }
    }
}

impl<K, V> Batcher<K, V>
where
    K: Hash + Eq + Clone + Send + 'static,
    V: Clone + Send + 'static,
{
    /// A batcher fetching at most `max` keys per call with `fetch`, whose result omits keys
    /// that do not exist.
    pub fn new(kind: &'static str, max: usize, fetch: Box<Fetch<K, V>>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                waiting: HashMap::new(),
                fg_order: VecDeque::new(),
                bg_order: VecDeque::new(),
                next_gen: 1,
                inflight: HashMap::new(),
                gathering: false,
                active: 0,
            }),
            fetch,
            max,
            kind,
        })
    }

    /// The value of `key` (None if it does not exist), fetched at foreground priority with
    /// whatever else is being read concurrently.
    pub async fn get(self: &Arc<Self>, key: K) -> Result<Option<V>, Status> {
        self.get_with_priority(key, Priority::Foreground).await
    }

    /// The value of `key` (None if it does not exist), fetched at `priority`.
    pub async fn get_with_priority(
        self: &Arc<Self>,
        key: K,
        priority: Priority,
    ) -> Result<Option<V>, Status> {
        let (tx, rx) = oneshot::channel();
        let gather = {
            let mut state = self.state.lock().unwrap();
            if let Some(readers) = state.inflight.get_mut(&key) {
                readers.push(tx);
                false
            } else {
                let seq = state.next_gen;
                state.next_gen = state.next_gen.wrapping_add(1);
                if let Some(entry) = state.waiting.get_mut(&key) {
                    entry.waiters.push(tx);
                    if priority == Priority::Foreground && entry.priority == Priority::Background {
                        entry.priority = Priority::Foreground;
                        entry.generation = seq;
                        state.fg_order.push_back((key, seq));
                    }
                } else {
                    state.waiting.insert(
                        key.clone(),
                        Waiting {
                            priority,
                            generation: seq,
                            waiters: vec![tx],
                        },
                    );
                    match priority {
                        Priority::Foreground => state.fg_order.push_back((key, seq)),
                        Priority::Background => state.bg_order.push_back((key, seq)),
                    }
                }
                let slot_available = match priority {
                    Priority::Foreground => state.active < MAX_IN_FLIGHT,
                    Priority::Background => state.active < MAX_BG_IN_FLIGHT,
                };
                // At the limit, the next fetch to return sends what waits.
                let start = !state.gathering && slot_available;
                if start {
                    state.gathering = true;
                }
                start
            }
        };
        if gather {
            let this = self.clone();
            shared::spawn(async move {
                tokio::time::sleep(GATHER).await;
                let batches = {
                    let mut state = this.state.lock().unwrap();
                    state.gathering = false;
                    this.take(&mut state)
                };
                this.send(batches);
            });
        }
        rx.await
            .map_err(|_| Status::internal("a batched read was dropped"))?
    }

    /// Pops up to `limit` live entries of `want_priority` in FIFO order, pruning any keys whose
    /// waiters have all been dropped.
    fn pop_live(
        order: &mut VecDeque<(K, u64)>,
        waiting: &mut HashMap<K, Waiting<V>>,
        want_priority: Priority,
        limit: usize,
    ) -> Vec<(K, Vec<Waiter<V>>)> {
        let mut out = Vec::new();
        while out.len() < limit {
            let Some((key, seq)) = order.pop_front() else {
                break;
            };
            let live = match waiting.get_mut(&key) {
                Some(entry) if entry.priority == want_priority && entry.generation == seq => {
                    entry.waiters.retain(|tx| !tx.is_closed());
                    !entry.waiters.is_empty()
                }
                _ => continue,
            };
            let entry = waiting.remove(&key).unwrap();
            if live {
                out.push((key, entry.waiters));
            }
        }
        out
    }

    /// Moves what waits into batches of at most `max` keys: foreground FIFO first up to
    /// `MAX_IN_FLIGHT`, then background FIFO while `active < MAX_BG_IN_FLIGHT`.
    fn take(&self, state: &mut State<K, V>) -> Vec<Vec<K>> {
        let mut batches = Vec::new();
        while state.active < MAX_IN_FLIGHT {
            let taken = Self::pop_live(
                &mut state.fg_order,
                &mut state.waiting,
                Priority::Foreground,
                self.max,
            );
            if taken.is_empty() {
                break;
            }
            let mut keys = Vec::with_capacity(taken.len());
            for (k, waiters) in taken {
                state.inflight.insert(k.clone(), waiters);
                keys.push(k);
            }
            state.active += 1;
            batches.push(keys);
        }
        while state.active < MAX_BG_IN_FLIGHT {
            let taken = Self::pop_live(
                &mut state.bg_order,
                &mut state.waiting,
                Priority::Background,
                self.max,
            );
            if taken.is_empty() {
                break;
            }
            let mut keys = Vec::with_capacity(taken.len());
            for (k, waiters) in taken {
                state.inflight.insert(k.clone(), waiters);
                keys.push(k);
            }
            state.active += 1;
            batches.push(keys);
        }
        batches
    }

    /// Removes a finished batch from `inflight`, decrements `active`, and takes the next batches.
    fn finish_inflight(&self, keys: Vec<K>) -> (Readers<K, V>, Vec<Vec<K>>) {
        let mut state = self.state.lock().unwrap();
        let batch = keys
            .into_iter()
            .filter_map(|k| state.inflight.remove(&k).map(|waiters| (k, waiters)))
            .collect();
        state.active = state.active.saturating_sub(1);
        let next = if state.gathering {
            Vec::new()
        } else {
            self.take(&mut state)
        };
        (batch, next)
    }

    /// Starts a fetch of each batch.
    fn send(self: &Arc<Self>, batches: Vec<Vec<K>>) {
        for keys in batches {
            let this = self.clone();
            shared::spawn(async move { this.fetch_batch(keys).await });
        }
    }

    /// Fetches one batch and answers its readers; then sends what waited for a fetch to return.
    async fn fetch_batch(self: Arc<Self>, keys: Vec<K>) {
        let mut guard = InFlightGuard {
            batcher: self.clone(),
            keys: keys.clone(),
            completed: false,
        };
        let started = std::time::Instant::now();
        let result = (self.fetch)(keys.clone()).await;
        crate::calls::fetched(self.kind, keys.len(), started.elapsed());
        guard.completed = true;
        let (batch, next) = self.finish_inflight(keys);
        self.send(next);
        match result {
            Ok(mut found) => {
                for (key, waiters) in batch {
                    let value = found.remove(&key);
                    for w in waiters {
                        let _ = w.send(Ok(value.clone()));
                    }
                }
            }
            Err(status) => {
                for (_, waiters) in batch {
                    for w in waiters {
                        let _ = w.send(Err(status.clone()));
                    }
                }
            }
        }
    }
}
