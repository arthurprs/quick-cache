#![no_main]
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use ahash::{HashMap, HashSet};
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use quick_cache::sync::{Cache, EntryAction, EntryResult, GuardResult, PlaceholderGuard};
use quick_cache_fuzz::{
    CacheConfig, CapacitySpec, FuzzHasher, FuzzLifecycle, FuzzWeighter, LifecycleEvent,
    ShadowModel, Value, ValueSpec,
};

static KEYS: [u8; 256] = {
    let mut arr = [0u8; 256];
    let mut i = 0;
    while i < 256 {
        arr[i] = i as u8;
        i += 1;
    }
    arr
};

type SyncValue = Value<bool>;
type SyncCache = Cache<u8, SyncValue, FuzzWeighter, FuzzHasher, FuzzLifecycle<bool>>;
type SyncGuard<'a> =
    PlaceholderGuard<'a, u8, SyncValue, FuzzWeighter, FuzzHasher, FuzzLifecycle<bool>>;
type RetainReport = (SyncValue, SyncValue);
type SyncEntryResult<'a> =
    EntryResult<'a, u8, SyncValue, FuzzWeighter, FuzzHasher, FuzzLifecycle<bool>, RetainReport>;
type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

struct CountingWaker(AtomicUsize);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn new_waker() -> (Waker, Arc<CountingWaker>) {
    let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
    (Waker::from(Arc::clone(&counter)), counter)
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum EntryChoice {
    Retain(ValueSpec<bool>),
    Remove,
    ReplaceWithGuard,
}

#[derive(Debug, Arbitrary)]
enum Op {
    Insert(u8, ValueSpec<bool>, bool),
    Replace(u8, ValueSpec<bool>, bool),
    Get(u8, bool),
    Remove(u8, bool),
    RemoveIf(u8, u8),
    Retain(u8),
    GetValueOrGuard(u8, bool),
    GetOrInsertWith(u8, ValueSpec<bool>, bool),
    Entry(u8, EntryChoice, bool),
    StartAsyncWaiter(u8, Option<EntryChoice>),
    PollWaiter(u8, bool),
    DropWaiter(u8),
    SetPlaceholder(u8, ValueSpec<bool>),
    DropPlaceholder(u8),
    SetCapacity(CapacitySpec),
    Reserve(u8),
    Iter,
    Clear,
    Drain(Option<u8>),
}

#[derive(Debug, Arbitrary)]
struct Input {
    config: CacheConfig,
    shards: u8,
    estimated_items_capacity: Option<u16>,
    operations: Vec<Op>,
}

enum WaiterFut<'a> {
    GetOrGuard(BoxFut<'a, Result<SyncValue, SyncGuard<'a>>>),
    Entry(BoxFut<'a, SyncEntryResult<'a>>),
}

struct PendingWaiter<'a> {
    key: u8,
    waker: Waker,
    counter: Arc<CountingWaker>,
    fut: WaiterFut<'a>,
}

// Waiters are declared before guards so waiters drop first at scope exit.
struct SyncHarness<'a> {
    cache: &'a SyncCache,
    lifecycle: &'a FuzzLifecycle<bool>,
    model: ShadowModel<bool>,
    waiters: Vec<PendingWaiter<'a>>,
    guards: Vec<(u8, bool, SyncGuard<'a>)>,
    published_seqs: HashMap<u8, HashSet<u32>>,
    overweight_allowed: bool,
}

impl<'a> SyncHarness<'a> {
    fn assert_matches(&self) {
        assert_eq!(self.cache.len(), self.model.entries.len());
        assert_eq!(self.cache.is_empty(), self.model.entries.is_empty());
        assert_eq!(self.cache.weight(), self.model.total_weight());
    }

    fn invalidate_guards(&mut self, key: Option<u8>) {
        for (gk, live, _) in &mut self.guards {
            if key.is_none() || key == Some(*gk) {
                *live = false;
            }
        }
    }

    fn make_entry_cb(
        &mut self,
        choice: EntryChoice,
    ) -> impl FnOnce(&u8, &mut SyncValue) -> EntryAction<RetainReport> {
        let replacement = match choice {
            EntryChoice::Retain(spec) => Some(self.model.make_value(spec)),
            _ => None,
        };
        move |_k, v| match choice {
            EntryChoice::Retain(_) => {
                let new_val = replacement.unwrap();
                let old = std::mem::replace(v, new_val.clone());
                EntryAction::Retain((old, new_val))
            }
            EntryChoice::Remove => EntryAction::Remove,
            EntryChoice::ReplaceWithGuard => EntryAction::ReplaceWithGuard,
        }
    }

    fn verify_insert(
        &mut self,
        k: u8,
        val: SyncValue,
        lcs: Option<&[LifecycleEvent<bool>]>,
        is_placeholder: bool,
    ) {
        let (admitted, expected_val) =
            self.model
                .reconcile_insert(self.lifecycle, lcs, k, val, self.cache.shard_capacity());
        if admitted {
            self.published_seqs
                .entry(k)
                .or_default()
                .insert(expected_val.seq);
            let peek = self.cache.peek(&k).expect("admitted sync item missing");
            assert_eq!(peek.id(), expected_val.id());
            assert_eq!(self.cache.item_stats(&k).unwrap().access_count, 0);
            if (!is_placeholder || expected_val.current != 0) && self.cache.num_shards() == 1 {
                self.overweight_allowed = false;
            }
        } else {
            assert!(self.cache.peek(&k).is_none());
        }
    }

    fn handle_entry(&mut self, k: u8, res: SyncEntryResult<'a>) {
        match res {
            EntryResult::Retained((old, new_val)) => {
                let exp = self
                    .model
                    .entries
                    .get_mut(&k)
                    .expect("entry Retained missing key");
                assert_eq!(exp.val.id(), old.id());
                assert_eq!(exp.val.pin, old.pin);
                let grew = old.grew_or_unpinned(&new_val);
                self.published_seqs
                    .entry(k)
                    .or_default()
                    .insert(new_val.seq);
                exp.val = new_val;
                if grew {
                    self.overweight_allowed = true;
                }
            }
            EntryResult::Removed(rk, rv) => {
                assert_eq!(rk, k);
                let exp = self
                    .model
                    .entries
                    .remove(&k)
                    .expect("entry Removed missing key");
                assert_eq!(rv.id(), exp.val.id());
                assert!(self.cache.peek(&k).is_none());
            }
            EntryResult::Replaced(g, old_val) => {
                let exp = self
                    .model
                    .entries
                    .remove(&k)
                    .expect("entry Replaced missing key");
                assert_eq!(old_val.id(), exp.val.id());
                assert!(self.cache.peek(&k).is_none());
                self.guards.push((k, true, g));
            }
            EntryResult::Vacant(g) => {
                assert!(!self.model.entries.contains_key(&k));
                self.guards.push((k, true, g));
            }
            EntryResult::Timeout => {
                assert!(!self.model.entries.contains_key(&k));
                assert!(self.cache.placeholder_count() > 0);
            }
        }
    }

    fn poll_waiter(
        &mut self,
        waiter: &mut PendingWaiter<'a>,
        first_poll: bool,
        swap_waker: bool,
    ) -> bool {
        let (poll_waker, poll_counter) = if swap_waker {
            new_waker()
        } else {
            (waiter.waker.clone(), Arc::clone(&waiter.counter))
        };
        let mut cx = Context::from_waker(&poll_waker);
        let k = waiter.key;
        let ready = match &mut waiter.fut {
            WaiterFut::GetOrGuard(fut) => match fut.as_mut().poll(&mut cx) {
                Poll::Pending => false,
                Poll::Ready(Ok(v)) => {
                    if first_poll {
                        let exp = self.model.entries.get(&k).expect("async hit missing");
                        assert_eq!(v.id(), exp.val.id());
                    } else {
                        // Published value may arrive even after cache removal/replacement.
                        assert!(
                            self.published_seqs
                                .get(&k)
                                .is_some_and(|seqs| seqs.contains(&v.seq)),
                            "waiter received unpublished seq {} for key {k}",
                            v.seq
                        );
                    }
                    true
                }
                Poll::Ready(Err(g)) => {
                    assert!(!self.model.entries.contains_key(&k));
                    self.guards.push((k, true, g));
                    true
                }
            },
            WaiterFut::Entry(fut) => match fut.as_mut().poll(&mut cx) {
                Poll::Pending => false,
                Poll::Ready(res) => {
                    self.handle_entry(k, res);
                    true
                }
            },
        };
        if ready {
            if !first_poll {
                assert!(
                    waiter.counter.0.load(Ordering::Relaxed) > 0,
                    "waiter resolved Ready without wake on registered waker"
                );
            }
        } else {
            poll_counter.0.store(0, Ordering::Relaxed);
            waiter.waker = poll_waker;
            waiter.counter = poll_counter;
        }
        ready
    }
}

fuzz_target!(|input: Input| {
    let key_domain = input.config.key_domain;
    let (options, hasher) = input.config.build(
        (input.shards % 16) as usize + 1,
        input.estimated_items_capacity,
    );
    let lifecycle = FuzzLifecycle::<bool>::default();
    let cache = Cache::with_options(options, FuzzWeighter, hasher, lifecycle.clone());

    let mut h = SyncHarness {
        cache: &cache,
        lifecycle: &lifecycle,
        model: ShadowModel::<bool>::default(),
        waiters: Vec::new(),
        guards: Vec::new(),
        published_seqs: HashMap::default(),
        overweight_allowed: false,
    };

    for op in input.operations {
        match op {
            Op::Insert(k, spec, use_try) => {
                let k = key_domain.map(k);
                let val = h.model.make_value(spec);
                let mut lcs = Vec::new();
                if use_try {
                    h.cache
                        .try_insert_with_lifecycle(k, val.clone(), &mut lcs)
                        .expect("single-threaded try_insert contended");
                } else {
                    h.cache.insert_with_lifecycle(k, val.clone(), &mut lcs);
                }
                h.invalidate_guards(Some(k));
                h.verify_insert(k, val, Some(&lcs), false);
            }
            Op::Replace(k, spec, soft) => {
                let k = key_domain.map(k);
                let was_present = h.model.entries.contains_key(&k);
                let val = h.model.make_value(spec);
                let mut lcs = Vec::new();
                match h
                    .cache
                    .replace_with_lifecycle(k, val.clone(), soft, &mut lcs)
                {
                    Ok(()) => {
                        assert!(was_present, "sync replace succeeded for absent key {k}");
                        h.verify_insert(k, val, Some(&lcs), false);
                        if h.cache.num_shards() == 1 {
                            h.overweight_allowed = false;
                        }
                    }
                    Err(returned) => {
                        h.model.verify_replace_err(
                            h.lifecycle,
                            k,
                            val,
                            &lcs,
                            h.cache.shard_capacity(),
                            returned,
                        );
                        assert!(h.cache.peek(&k).is_none());
                    }
                }
            }
            Op::Get(k, use_try) => {
                let k = key_domain.map(k);
                let (prev_hits, prev_misses) = (h.cache.hits(), h.cache.misses());
                let prev_access = h.cache.item_stats(&k).map(|s| s.access_count);
                let (got, contains, peeked, stats) = if use_try {
                    (
                        h.cache
                            .try_get(&k)
                            .expect("single-threaded try_get contended"),
                        h.cache.try_contains_key(&k).unwrap(),
                        h.cache.try_peek(&k).unwrap(),
                        h.cache.try_item_stats(&k).unwrap(),
                    )
                } else {
                    (
                        h.cache.get(&k),
                        h.cache.contains_key(&k),
                        h.cache.peek(&k),
                        h.cache.item_stats(&k),
                    )
                };
                match (got, h.model.entries.get(&k)) {
                    (Some(v), Some(exp)) => {
                        assert!(contains);
                        assert_eq!(v.id(), exp.val.id());
                        assert_eq!(peeked.unwrap().id(), exp.val.id());
                        assert_eq!(stats.unwrap().access_count, prev_access.unwrap() + 1);
                        assert_eq!(h.cache.hits(), prev_hits + 1);
                        assert_eq!(h.cache.misses(), prev_misses);
                    }
                    (None, None) => {
                        assert!(!contains);
                        assert!(peeked.is_none());
                        assert!(stats.is_none());
                        assert!(prev_access.is_none());
                        assert_eq!(h.cache.hits(), prev_hits);
                        assert_eq!(h.cache.misses(), prev_misses + 1);
                    }
                    _ => panic!("sync get({k}) disagreed with shadow model"),
                }
            }
            Op::Remove(k, use_try) => {
                let k = key_domain.map(k);
                let removed = if use_try {
                    h.cache
                        .try_remove(&k)
                        .expect("single-threaded try_remove contended")
                } else {
                    h.cache.remove(&k)
                };
                h.invalidate_guards(Some(k));
                h.model.verify_remove(k, removed);
                assert!(h.cache.peek(&k).is_none());
            }
            Op::RemoveIf(k, salt) => {
                let k = key_domain.map(k);
                let pred = |v: &SyncValue| (v.seq as u8).wrapping_add(salt) & 1 == 0;
                let removed = h.cache.remove_if(&k, pred);
                h.model.verify_remove_if(k, pred, removed);
            }
            Op::Retain(mask) => {
                let pred = |&k: &u8, v: &SyncValue| ((k ^ (v.seq as u8)) & mask) == 0;
                h.cache.retain(pred);
                h.model.entries.retain(|k, e| pred(k, &e.val));
            }
            Op::GetValueOrGuard(k, tiny_timeout) => {
                let k = key_domain.map(k);
                let timeout = Some(Duration::from_nanos(tiny_timeout as u64));
                match h.cache.get_value_or_guard(&k, timeout) {
                    GuardResult::Value(v) => {
                        let exp = h
                            .model
                            .entries
                            .get(&k)
                            .expect("get_value_or_guard returned value not in model");
                        assert_eq!(v.id(), exp.val.id());
                    }
                    GuardResult::Guard(g) => {
                        assert!(!h.model.entries.contains_key(&k));
                        h.guards.push((k, true, g));
                    }
                    GuardResult::Timeout => {
                        assert!(!h.model.entries.contains_key(&k));
                        assert!(h.cache.placeholder_count() > 0);
                    }
                }
            }
            Op::GetOrInsertWith(k, spec, fail) => {
                let k = key_domain.map(k);
                // Avoid blocking on a placeholder held by this same thread.
                if h.guards.iter().any(|(gk, live, _)| *gk == k && *live)
                    || h.waiters.iter().any(|w| w.key == k)
                {
                    continue;
                }
                let was_present = h.model.entries.contains_key(&k);
                let val = h.model.make_value(spec);
                let res =
                    h.cache
                        .get_or_insert_with(&k, || if fail { Err(()) } else { Ok(val.clone()) });
                if was_present {
                    assert!(h.lifecycle.is_log_empty());
                    assert_eq!(res.unwrap().id(), h.model.entries[&k].val.id());
                } else if fail {
                    assert!(res.is_err());
                    assert!(h.lifecycle.is_log_empty());
                    assert!(h.cache.peek(&k).is_none());
                } else {
                    assert_eq!(res.unwrap().seq, val.seq);
                    h.verify_insert(k, val, None, true);
                }
            }
            Op::Entry(k, choice, tiny_timeout) => {
                let k = key_domain.map(k);
                let timeout = Some(Duration::from_nanos(tiny_timeout as u64));
                let cb = h.make_entry_cb(choice);
                let res = h.cache.entry(&k, timeout, cb);
                h.handle_entry(k, res);
            }
            Op::StartAsyncWaiter(k, entry_choice) => {
                if h.waiters.len() >= 16 {
                    continue;
                }
                let k = key_domain.map(k);
                let key_ref = &KEYS[k as usize];
                let (waker, counter) = new_waker();
                let fut = match entry_choice {
                    None => {
                        WaiterFut::GetOrGuard(Box::pin(h.cache.get_value_or_guard_async(key_ref)))
                    }
                    Some(choice) => {
                        let cb = h.make_entry_cb(choice);
                        WaiterFut::Entry(Box::pin(h.cache.entry_async(key_ref, cb)))
                    }
                };
                let mut waiter = PendingWaiter {
                    key: k,
                    waker,
                    counter,
                    fut,
                };
                if !h.poll_waiter(&mut waiter, true, false) {
                    h.waiters.push(waiter);
                }
            }
            Op::PollWaiter(idx, swap_waker) => {
                if h.waiters.is_empty() {
                    continue;
                }
                let idx = (idx as usize) % h.waiters.len();
                let mut waiter = h.waiters.swap_remove(idx);
                if !h.poll_waiter(&mut waiter, false, swap_waker) {
                    h.waiters.push(waiter);
                }
            }
            Op::DropWaiter(idx) => {
                if !h.waiters.is_empty() {
                    let idx = (idx as usize) % h.waiters.len();
                    drop(h.waiters.swap_remove(idx));
                }
            }
            Op::SetPlaceholder(idx, spec) => {
                if h.guards.is_empty() {
                    continue;
                }
                let idx = (idx as usize) % h.guards.len();
                let (k, live, g) = h.guards.swap_remove(idx);
                let val = h.model.make_value(spec);
                let mut lcs = Vec::new();
                match g.insert_with_lifecycle(val.clone(), &mut lcs) {
                    Ok(()) => {
                        assert!(live, "invalidated guard for key {k} unexpectedly succeeded");
                        // A live placeholder publishes to waiters even if admission rejects it.
                        h.published_seqs.entry(k).or_default().insert(val.seq);
                        h.verify_insert(k, val, Some(&lcs), true);
                    }
                    Err(rv) => {
                        assert!(!live, "live guard for key {k} unexpectedly failed");
                        assert!(lcs.is_empty(), "stale guard produced lifecycle events");
                        assert!(
                            h.lifecycle.is_log_empty(),
                            "stale guard produced shared log events"
                        );
                        assert_eq!(rv.id(), val.id());
                    }
                }
            }
            Op::DropPlaceholder(idx) => {
                if !h.guards.is_empty() {
                    let idx = (idx as usize) % h.guards.len();
                    drop(h.guards.swap_remove(idx));
                }
            }
            Op::SetCapacity(cap) => {
                let cap = cap.value();
                h.cache.set_capacity(cap);
                let events = h.lifecycle.take_log();
                h.model.apply_eviction_only(&events);
                assert_eq!(
                    h.cache.capacity(),
                    h.cache.shard_capacity() * h.cache.num_shards() as u64
                );
                h.overweight_allowed = false;
            }
            Op::Reserve(additional) => h.cache.reserve(additional as usize),
            Op::Iter => h.model.verify_iter(h.cache.iter(), |_, _| {}),
            Op::Clear => {
                let (prev_hits, prev_misses) = (h.cache.hits(), h.cache.misses());
                h.cache.clear();
                h.invalidate_guards(None);
                h.model.entries.clear();
                h.overweight_allowed = false;
                assert!(h.cache.is_empty());
                assert_eq!(h.cache.hits(), prev_hits);
                assert_eq!(h.cache.misses(), prev_misses);
            }
            Op::Drain(take) => {
                h.model.verify_drain(h.cache.drain(), take, false);
                if take.is_none() {
                    h.overweight_allowed = false;
                }
            }
        }
        assert!(h.lifecycle.is_log_empty(), "unconsumed sync log events");
        h.assert_matches();
        h.cache.validate(h.overweight_allowed);
    }

    h.model.verify_iter(h.cache.iter(), |_, _| {});
    h.waiters.clear();
    h.guards.clear();
    assert_eq!(
        h.cache.placeholder_count(),
        0,
        "leaked placeholders after dropping all guards and waiters"
    );
    if h.overweight_allowed {
        h.cache.set_capacity(h.cache.capacity());
        let events = h.lifecycle.take_log();
        h.model.apply_eviction_only(&events);
        h.assert_matches();
    }
    h.cache.validate(false);
});
