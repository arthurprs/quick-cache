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

    fn wake_by_ref(self: &Arc<Self>) {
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
    Insert {
        k: u8,
        spec: ValueSpec<bool>,
        use_try: bool,
    },
    Replace {
        k: u8,
        spec: ValueSpec<bool>,
        soft: bool,
    },
    Get {
        k: u8,
        use_try: bool,
    },
    Remove {
        k: u8,
        use_try: bool,
    },
    RemoveIf {
        k: u8,
        salt: u8,
    },
    Retain {
        mask: u8,
    },
    GetValueOrGuard {
        k: u8,
        tiny_timeout: bool,
    },
    GetOrInsertWith {
        k: u8,
        spec: ValueSpec<bool>,
        fail: bool,
    },
    Entry {
        k: u8,
        choice: EntryChoice,
        tiny_timeout: bool,
    },
    StartAsyncWaiter {
        k: u8,
        entry_choice: Option<EntryChoice>,
    },
    PollWaiter {
        idx: u8,
        swap_waker: bool,
    },
    DropWaiter {
        idx: u8,
    },
    SetPlaceholder {
        idx: u8,
        spec: ValueSpec<bool>,
    },
    DropPlaceholder {
        idx: u8,
    },
    SetCapacity(CapacitySpec),
    Reserve(u8),
    Iter,
    Clear,
    Drain {
        take: Option<u8>,
    },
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

fuzz_target!(|input: Input| {
    run(input);
});

fn assert_matches_model(cache: &SyncCache, model: &ShadowModel<bool>) {
    assert_eq!(cache.len(), model.entries.len());
    assert_eq!(cache.is_empty(), model.entries.is_empty());
    assert_eq!(cache.weight(), model.total_weight());
}

fn assert_iter_matches(cache: &SyncCache, model: &ShadowModel<bool>) {
    let mut seen = HashSet::default();
    for (k, v) in cache.iter() {
        assert!(seen.insert(k), "duplicate key {k} in sync iter()");
        let exp = model
            .entries
            .get(&k)
            .expect("sync iter() yielded key not in model");
        assert_eq!(v.id(), exp.val.id());
    }
    assert_eq!(seen.len(), model.entries.len());
}

#[allow(clippy::too_many_arguments)]
fn verify_sync_insert(
    cache: &SyncCache,
    lifecycle: &FuzzLifecycle<bool>,
    model: &mut ShadowModel<bool>,
    published_seqs: &mut HashMap<u8, HashSet<u32>>,
    k: u8,
    val: SyncValue,
    lcs: Option<&[LifecycleEvent<bool>]>,
    is_placeholder: bool,
    overweight_allowed: &mut bool,
) -> bool {
    let events = lifecycle.take_log();
    if let Some(lcs) = lcs {
        assert_eq!(lcs, events.as_slice());
    }
    let (admitted, expected_val) =
        model.apply_insert_events(k, val, true, cache.shard_capacity(), &events);
    if admitted {
        published_seqs
            .entry(k)
            .or_default()
            .insert(expected_val.seq);
        let peek = cache.peek(&k).expect("admitted sync item missing");
        assert_eq!(peek.id(), expected_val.id());
        assert_eq!(cache.item_stats(&k).unwrap().access_count, 0);
        if (!is_placeholder || expected_val.current != 0) && cache.num_shards() == 1 {
            *overweight_allowed = false;
        }
    } else {
        assert!(cache.peek(&k).is_none());
    }
    admitted
}

fn handle_entry_result<'a>(
    k: u8,
    res: SyncEntryResult<'a>,
    cache: &SyncCache,
    model: &mut ShadowModel<bool>,
    guards: &mut Vec<(u8, bool, SyncGuard<'a>)>,
    published_seqs: &mut HashMap<u8, HashSet<u32>>,
    overweight_allowed: &mut bool,
) {
    match res {
        EntryResult::Retained((old, new_val)) => {
            let exp = model
                .entries
                .get_mut(&k)
                .expect("entry Retained missing key");
            assert_eq!(exp.val.id(), old.id());
            assert_eq!(exp.val.pin, old.pin);
            let grew_or_unpinned = old.current < new_val.current || (old.pin && !new_val.pin);
            published_seqs.entry(k).or_default().insert(new_val.seq);
            exp.val = new_val;
            if grew_or_unpinned {
                *overweight_allowed = true;
            }
        }
        EntryResult::Removed(rk, rv) => {
            assert_eq!(rk, k);
            let exp = model.entries.remove(&k).expect("entry Removed missing key");
            assert_eq!(rv.id(), exp.val.id());
            assert!(cache.peek(&k).is_none());
        }
        EntryResult::Replaced(g, old_val) => {
            let exp = model
                .entries
                .remove(&k)
                .expect("entry Replaced missing key");
            assert_eq!(old_val.id(), exp.val.id());
            assert!(cache.peek(&k).is_none());
            guards.push((k, true, g));
        }
        EntryResult::Vacant(g) => {
            assert!(!model.entries.contains_key(&k));
            guards.push((k, true, g));
        }
        EntryResult::Timeout => {
            assert!(!model.entries.contains_key(&k));
            assert!(cache.placeholder_count() > 0);
        }
    }
}

fn make_entry_callback(
    choice: EntryChoice,
    replacement: Option<SyncValue>,
) -> impl FnOnce(&u8, &mut SyncValue) -> EntryAction<RetainReport> {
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

#[allow(clippy::too_many_arguments)]
fn poll_waiter<'a>(
    waiter: &mut PendingWaiter<'a>,
    first_poll: bool,
    swap_waker: bool,
    cache: &SyncCache,
    model: &mut ShadowModel<bool>,
    guards: &mut Vec<(u8, bool, SyncGuard<'a>)>,
    published_seqs: &mut HashMap<u8, HashSet<u32>>,
    overweight_allowed: &mut bool,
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
                    let exp = model.entries.get(&k).expect("async hit missing");
                    assert_eq!(v.id(), exp.val.id());
                } else {
                    assert!(
                        waiter.counter.0.load(Ordering::Relaxed) > 0,
                        "waiter resolved Ready without wake on registered waker"
                    );
                    // Published value may arrive even after cache removal/replacement.
                    assert!(
                        published_seqs
                            .get(&k)
                            .is_some_and(|seqs| seqs.contains(&v.seq)),
                        "waiter received unpublished seq {} for key {k}",
                        v.seq
                    );
                }
                true
            }
            Poll::Ready(Err(g)) => {
                if !first_poll {
                    assert!(
                        waiter.counter.0.load(Ordering::Relaxed) > 0,
                        "waiter took guard without wake on registered waker"
                    );
                }
                assert!(!model.entries.contains_key(&k));
                guards.push((k, true, g));
                true
            }
        },
        WaiterFut::Entry(fut) => match fut.as_mut().poll(&mut cx) {
            Poll::Pending => false,
            Poll::Ready(res) => {
                if !first_poll {
                    assert!(
                        waiter.counter.0.load(Ordering::Relaxed) > 0,
                        "entry_async waiter resolved Ready without wake on registered waker"
                    );
                }
                handle_entry_result(
                    k,
                    res,
                    cache,
                    model,
                    guards,
                    published_seqs,
                    overweight_allowed,
                );
                true
            }
        },
    };
    if !ready {
        poll_counter.0.store(0, Ordering::Relaxed);
        waiter.waker = poll_waker;
        waiter.counter = poll_counter;
    }
    ready
}

fn run(input: Input) {
    let Input {
        config,
        shards,
        estimated_items_capacity,
        operations,
    } = input;

    let key_domain = config.key_domain;
    let (options, hasher) = config.build((shards % 16) as usize + 1, estimated_items_capacity);
    let lifecycle = FuzzLifecycle::<bool>::new();
    let cache = Cache::with_options(options, FuzzWeighter, hasher, lifecycle.clone());
    let mut model = ShadowModel::<bool>::default();
    let mut published_seqs: HashMap<u8, HashSet<u32>> = HashMap::default();
    let mut overweight_allowed = false;

    {
        let mut guards: Vec<(u8, bool, SyncGuard<'_>)> = Vec::new();
        let mut waiters: Vec<PendingWaiter<'_>> = Vec::new();

        for op in operations {
            match op {
                Op::Insert { k, spec, use_try } => {
                    let k = key_domain.map(k);
                    let val = model.make_value(spec);
                    let mut lcs = Vec::new();
                    if use_try {
                        cache
                            .try_insert_with_lifecycle(k, val.clone(), &mut lcs)
                            .expect("single-threaded try_insert contended");
                    } else {
                        cache.insert_with_lifecycle(k, val.clone(), &mut lcs);
                    }
                    for (gk, live, _) in &mut guards {
                        if *gk == k {
                            *live = false;
                        }
                    }
                    verify_sync_insert(
                        &cache,
                        &lifecycle,
                        &mut model,
                        &mut published_seqs,
                        k,
                        val,
                        Some(&lcs),
                        false,
                        &mut overweight_allowed,
                    );
                }
                Op::Replace { k, spec, soft } => {
                    let k = key_domain.map(k);
                    let was_present = model.entries.contains_key(&k);
                    let val = model.make_value(spec);
                    let mut lcs = Vec::new();
                    match cache.replace_with_lifecycle(k, val.clone(), soft, &mut lcs) {
                        Ok(()) => {
                            assert!(was_present, "sync replace succeeded for absent key {k}");
                            verify_sync_insert(
                                &cache,
                                &lifecycle,
                                &mut model,
                                &mut published_seqs,
                                k,
                                val,
                                Some(&lcs),
                                false,
                                &mut overweight_allowed,
                            );
                            if cache.num_shards() == 1 {
                                overweight_allowed = false;
                            }
                        }
                        Err((rk, rv)) => {
                            let events = lifecycle.take_log();
                            assert_eq!(lcs, events);
                            let (_, expected_val) = model.apply_insert_events(
                                k,
                                val,
                                false,
                                cache.shard_capacity(),
                                &events,
                            );
                            assert_eq!(rk, k);
                            assert_eq!(rv.id(), expected_val.id());
                            assert!(!model.entries.contains_key(&k));
                            assert!(cache.peek(&k).is_none());
                        }
                    }
                }
                Op::Get { k, use_try } => {
                    let k = key_domain.map(k);
                    let prev_hits = cache.hits();
                    let prev_misses = cache.misses();
                    let prev_access = cache.item_stats(&k).map(|s| s.access_count);
                    let (got, contains, peeked, stats) = if use_try {
                        (
                            cache
                                .try_get(&k)
                                .expect("single-threaded try_get contended"),
                            cache.try_contains_key(&k).unwrap(),
                            cache.try_peek(&k).unwrap(),
                            cache.try_item_stats(&k).unwrap(),
                        )
                    } else {
                        (
                            cache.get(&k),
                            cache.contains_key(&k),
                            cache.peek(&k),
                            cache.item_stats(&k),
                        )
                    };
                    match (got, model.entries.get(&k)) {
                        (Some(v), Some(exp)) => {
                            assert!(contains);
                            assert_eq!(v.id(), exp.val.id());
                            assert_eq!(peeked.unwrap().id(), exp.val.id());
                            assert_eq!(stats.unwrap().access_count, prev_access.unwrap() + 1);
                            assert_eq!(cache.hits(), prev_hits + 1);
                            assert_eq!(cache.misses(), prev_misses);
                        }
                        (None, None) => {
                            assert!(!contains);
                            assert!(peeked.is_none());
                            assert!(stats.is_none());
                            assert!(prev_access.is_none());
                            assert_eq!(cache.hits(), prev_hits);
                            assert_eq!(cache.misses(), prev_misses + 1);
                        }
                        _ => panic!("sync get({k}) disagreed with shadow model"),
                    }
                }
                Op::Remove { k, use_try } => {
                    let k = key_domain.map(k);
                    let removed = if use_try {
                        cache
                            .try_remove(&k)
                            .expect("single-threaded try_remove contended")
                    } else {
                        cache.remove(&k)
                    };
                    for (gk, live, _) in &mut guards {
                        if *gk == k {
                            *live = false;
                        }
                    }
                    match (removed, model.entries.remove(&k)) {
                        (Some((rk, rv)), Some(exp)) => {
                            assert_eq!(rk, k);
                            assert_eq!(rv.id(), exp.val.id());
                        }
                        (None, None) => {}
                        _ => panic!("sync remove({k}) disagreed with shadow model"),
                    }
                    assert!(cache.peek(&k).is_none());
                }
                Op::RemoveIf { k, salt } => {
                    let k = key_domain.map(k);
                    let pred = |v: &SyncValue| (v.seq as u8).wrapping_add(salt) & 1 == 0;
                    let removed = cache.remove_if(&k, pred);
                    if model.entries.get(&k).is_some_and(|e| pred(&e.val)) {
                        let exp = model.entries.remove(&k).unwrap();
                        let (rk, rv) = removed.expect("sync remove_if should have removed key");
                        assert_eq!(rk, k);
                        assert_eq!(rv.id(), exp.val.id());
                    } else {
                        assert!(removed.is_none());
                    }
                }
                Op::Retain { mask } => {
                    let pred = |&k: &u8, v: &SyncValue| ((k ^ (v.seq as u8)) & mask) == 0;
                    cache.retain(pred);
                    model.entries.retain(|k, e| pred(k, &e.val));
                }
                Op::GetValueOrGuard { k, tiny_timeout } => {
                    let k = key_domain.map(k);
                    let timeout = Some(Duration::from_nanos(tiny_timeout as u64));
                    match cache.get_value_or_guard(&k, timeout) {
                        GuardResult::Value(v) => {
                            let exp = model
                                .entries
                                .get(&k)
                                .expect("get_value_or_guard returned value not in model");
                            assert_eq!(v.id(), exp.val.id());
                        }
                        GuardResult::Guard(g) => {
                            assert!(!model.entries.contains_key(&k));
                            guards.push((k, true, g));
                        }
                        GuardResult::Timeout => {
                            assert!(!model.entries.contains_key(&k));
                            assert!(cache.placeholder_count() > 0);
                        }
                    }
                }
                Op::GetOrInsertWith { k, spec, fail } => {
                    let k = key_domain.map(k);
                    // Avoid blocking on a placeholder held by this same thread.
                    if guards.iter().any(|(gk, live, _)| *gk == k && *live)
                        || waiters.iter().any(|waiter| waiter.key == k)
                    {
                        continue;
                    }
                    let was_present = model.entries.contains_key(&k);
                    let val = model.make_value(spec);
                    let res =
                        cache.get_or_insert_with(
                            &k,
                            || if fail { Err(()) } else { Ok(val.clone()) },
                        );
                    if was_present {
                        assert!(lifecycle.is_log_empty());
                        let exp = model.entries.get(&k).unwrap();
                        assert_eq!(res.unwrap().id(), exp.val.id());
                    } else if fail {
                        assert!(res.is_err());
                        assert!(lifecycle.is_log_empty());
                        assert!(cache.peek(&k).is_none());
                    } else {
                        assert_eq!(res.unwrap().seq, val.seq);
                        verify_sync_insert(
                            &cache,
                            &lifecycle,
                            &mut model,
                            &mut published_seqs,
                            k,
                            val,
                            None,
                            true,
                            &mut overweight_allowed,
                        );
                    }
                }
                Op::Entry {
                    k,
                    choice,
                    tiny_timeout,
                } => {
                    let k = key_domain.map(k);
                    let timeout = Some(Duration::from_nanos(tiny_timeout as u64));
                    let replacement = match choice {
                        EntryChoice::Retain(spec) => Some(model.make_value(spec)),
                        _ => None,
                    };
                    let res = cache.entry(&k, timeout, make_entry_callback(choice, replacement));
                    handle_entry_result(
                        k,
                        res,
                        &cache,
                        &mut model,
                        &mut guards,
                        &mut published_seqs,
                        &mut overweight_allowed,
                    );
                }
                Op::StartAsyncWaiter { k, entry_choice } => {
                    if waiters.len() >= 16 {
                        continue;
                    }
                    let k = key_domain.map(k);
                    let key_ref = &KEYS[k as usize];
                    let (waker, counter) = new_waker();
                    let fut = match entry_choice {
                        None => {
                            WaiterFut::GetOrGuard(Box::pin(cache.get_value_or_guard_async(key_ref)))
                        }
                        Some(choice) => {
                            let replacement = match choice {
                                EntryChoice::Retain(spec) => Some(model.make_value(spec)),
                                _ => None,
                            };
                            WaiterFut::Entry(Box::pin(
                                cache
                                    .entry_async(key_ref, make_entry_callback(choice, replacement)),
                            ))
                        }
                    };
                    let mut waiter = PendingWaiter {
                        key: k,
                        waker,
                        counter,
                        fut,
                    };
                    if !poll_waiter(
                        &mut waiter,
                        true,
                        false,
                        &cache,
                        &mut model,
                        &mut guards,
                        &mut published_seqs,
                        &mut overweight_allowed,
                    ) {
                        waiters.push(waiter);
                    }
                }
                Op::PollWaiter { idx, swap_waker } => {
                    if waiters.is_empty() {
                        continue;
                    }
                    let idx = (idx as usize) % waiters.len();
                    if poll_waiter(
                        &mut waiters[idx],
                        false,
                        swap_waker,
                        &cache,
                        &mut model,
                        &mut guards,
                        &mut published_seqs,
                        &mut overweight_allowed,
                    ) {
                        waiters.swap_remove(idx);
                    }
                }
                Op::DropWaiter { idx } => {
                    if !waiters.is_empty() {
                        let idx = (idx as usize) % waiters.len();
                        drop(waiters.swap_remove(idx));
                    }
                }
                Op::SetPlaceholder { idx, spec } => {
                    if guards.is_empty() {
                        continue;
                    }
                    let idx = (idx as usize) % guards.len();
                    let (k, live, g) = guards.swap_remove(idx);
                    let val = model.make_value(spec);
                    let mut lcs = Vec::new();
                    match g.insert_with_lifecycle(val.clone(), &mut lcs) {
                        Ok(()) => {
                            assert!(live, "invalidated guard for key {k} unexpectedly succeeded");
                            // A live placeholder publishes to waiters even if admission rejects it.
                            published_seqs.entry(k).or_default().insert(val.seq);
                            verify_sync_insert(
                                &cache,
                                &lifecycle,
                                &mut model,
                                &mut published_seqs,
                                k,
                                val,
                                Some(&lcs),
                                true,
                                &mut overweight_allowed,
                            );
                        }
                        Err(rv) => {
                            assert!(!live, "live guard for key {k} unexpectedly failed");
                            assert!(lcs.is_empty(), "stale guard produced lifecycle events");
                            assert!(
                                lifecycle.is_log_empty(),
                                "stale guard produced shared log events"
                            );
                            assert_eq!(rv.id(), val.id());
                        }
                    }
                }
                Op::DropPlaceholder { idx } => {
                    if !guards.is_empty() {
                        let idx = (idx as usize) % guards.len();
                        drop(guards.swap_remove(idx));
                    }
                }
                Op::SetCapacity(cap) => {
                    let cap = cap.value();
                    cache.set_capacity(cap);
                    let events = lifecycle.take_log();
                    model.apply_eviction_only(&events);
                    assert_eq!(
                        cache.capacity(),
                        cache.shard_capacity() * cache.num_shards() as u64
                    );
                    overweight_allowed = false;
                }
                Op::Reserve(additional) => {
                    cache.reserve(additional as usize);
                }
                Op::Iter => {
                    assert_iter_matches(&cache, &model);
                }
                Op::Clear => {
                    let prev_hits = cache.hits();
                    let prev_misses = cache.misses();
                    cache.clear();
                    for (_, live, _) in &mut guards {
                        *live = false;
                    }
                    model.entries.clear();
                    overweight_allowed = false;
                    assert!(cache.is_empty());
                    assert_eq!(cache.hits(), prev_hits);
                    assert_eq!(cache.misses(), prev_misses);
                }
                Op::Drain { take } => {
                    let prev_len = model.entries.len();
                    let limit = take.map_or(usize::MAX, usize::from);
                    let mut count = 0usize;
                    // sync::Cache::drain only removes items actually yielded.
                    for (k, v) in cache.drain().take(limit) {
                        count += 1;
                        let exp = model
                            .entries
                            .remove(&k)
                            .expect("sync drain yielded unknown or duplicate key");
                        assert_eq!(v.id(), exp.val.id());
                    }
                    assert_eq!(count, prev_len.min(limit));
                    if take.is_none() {
                        assert!(model.entries.is_empty(), "sync drain missed entries");
                        overweight_allowed = false;
                    }
                }
            }
            assert!(lifecycle.is_log_empty(), "unconsumed sync log events");
            assert_matches_model(&cache, &model);
            cache.validate(overweight_allowed);
        }

        assert_iter_matches(&cache, &model);
        // Drop all waiters and guards inside this scope so placeholder cleanup runs before final check.
        drop(waiters);
        drop(guards);
    }

    assert_eq!(
        cache.placeholder_count(),
        0,
        "leaked placeholders after dropping all guards and waiters"
    );
    if overweight_allowed {
        cache.set_capacity(cache.capacity());
        let events = lifecycle.take_log();
        model.apply_eviction_only(&events);
        assert_matches_model(&cache, &model);
    }
    cache.validate(false);
}
