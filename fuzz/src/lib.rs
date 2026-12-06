use ahash::{HashMap, HashSet};
use arbitrary::Arbitrary;
use quick_cache::{unsync::Cache, Lifecycle, Options, OptionsBuilder, Weighter};
use std::{
    borrow::Borrow,
    fmt::Debug,
    hash::{BuildHasher, Hasher},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum HashMode {
    Normal(u32),
    /// Hashes every key to 0 (100% hash collision across all keys).
    Constant,
    /// Masks hashes down to 1..=4 bits (2..=16 buckets) to force collisions.
    Colliding(u32, u8),
}

#[derive(Clone)]
pub struct FuzzHasher {
    inner: ahash::RandomState,
    mask: u64,
}

impl FuzzHasher {
    pub fn new(mode: HashMode) -> Self {
        let (seed, mask) = match mode {
            HashMode::Normal(s) => (s as usize, u64::MAX),
            HashMode::Constant => (0, 0),
            HashMode::Colliding(s, b) => (s as usize, (1u64 << ((b % 4) + 1)) - 1),
        };
        Self {
            inner: ahash::RandomState::with_seed(seed),
            mask,
        }
    }
}

pub struct FuzzHash {
    inner: ahash::AHasher,
    mask: u64,
}

impl Hasher for FuzzHash {
    fn finish(&self) -> u64 {
        self.inner.finish() & self.mask
    }
    fn write(&mut self, bytes: &[u8]) {
        self.inner.write(bytes);
    }
}

impl BuildHasher for FuzzHasher {
    type Hasher = FuzzHash;
    fn build_hasher(&self) -> Self::Hasher {
        FuzzHash {
            inner: self.inner.build_hasher(),
            mask: self.mask,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum KeyDomain {
    Tiny(u8),
    Small(u8),
    Full,
}

impl KeyDomain {
    pub fn map(self, key: u8) -> u8 {
        match self {
            Self::Tiny(n) => key % ((n % 8) + 1),
            Self::Small(n) => key % ((n % 32) + 1),
            Self::Full => key,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum WeightSpec {
    Zero,
    One,
    Small(u8),
    Large(u16),
}

impl WeightSpec {
    pub fn value(self) -> u16 {
        match self {
            Self::Zero => 0,
            Self::One => 1,
            Self::Small(w) => w as u16,
            Self::Large(w) => w,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum CapacitySpec {
    Zero,
    One,
    Tiny(u8),
    Medium(u16),
    Max,
}

impl CapacitySpec {
    pub fn value(self) -> u64 {
        match self {
            Self::Zero => 0,
            Self::One => 1,
            Self::Tiny(c) => c as u64,
            Self::Medium(c) => c as u64,
            Self::Max => u64::MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary, PartialEq, Eq)]
pub enum BeforeEvictMode {
    Keep,
    Zero,
    Shrink(u8),
}

impl BeforeEvictMode {
    pub fn apply(self, current: &mut u16) -> bool {
        let old = *current;
        match self {
            Self::Keep => {}
            Self::Zero => *current = 0,
            Self::Shrink(limit) => *current = old.min(limit as u16),
        }
        *current != old
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
pub struct ValueSpec<PinInput> {
    pub w: WeightSpec,
    pub be: BeforeEvictMode,
    pub pin: PinInput,
}

#[derive(Debug, Clone, Copy, Arbitrary)]
pub struct CacheConfig {
    pub hash_mode: HashMode,
    pub key_domain: KeyDomain,
    pub weight_capacity: CapacitySpec,
    pub hot_allocation: u8,
    pub ghost_allocation: u8,
}

impl CacheConfig {
    pub fn build(
        &self,
        shards: usize,
        estimated_items_capacity: Option<u16>,
    ) -> (Options, FuzzHasher) {
        let mut builder = OptionsBuilder::new();
        builder
            .weight_capacity(self.weight_capacity.value())
            .hot_allocation(self.hot_allocation as f64 / u8::MAX as f64)
            .ghost_allocation(self.ghost_allocation as f64 / u8::MAX as f64)
            .shards(shards);
        if let Some(est) = estimated_items_capacity {
            builder.estimated_items_capacity(est as usize);
        }
        (builder.build().unwrap(), FuzzHasher::new(self.hash_mode))
    }
}

pub trait PinModel: Clone + Debug {
    type Input: for<'a> Arbitrary<'a> + Clone + Debug;
    fn from_input(input: Self::Input) -> Self;
    fn check_pinned(&self, frozen: bool) -> bool;
    fn is_pinned_now(&self) -> bool;
    fn is_dynamic() -> bool;
}

impl PinModel for bool {
    type Input = bool;
    fn from_input(input: bool) -> Self {
        input
    }
    fn check_pinned(&self, _frozen: bool) -> bool {
        *self
    }
    fn is_pinned_now(&self) -> bool {
        *self
    }
    fn is_dynamic() -> bool {
        false
    }
}

#[derive(Debug, Clone)]
pub struct Value<P> {
    pub seq: u32,
    pub current: u16,
    pub before_evict: BeforeEvictMode,
    pub pin: P,
}

impl<P> Value<P> {
    pub fn id(&self) -> (u32, u16) {
        (self.seq, self.current)
    }

    pub fn grew_or_unpinned(&self, new: &Self) -> bool
    where
        P: PinModel,
    {
        self.current < new.current || (self.pin.is_pinned_now() && !new.pin.is_pinned_now())
    }
}

#[derive(Clone, Copy)]
pub struct FuzzWeighter;

impl<P> Weighter<u8, Value<P>> for FuzzWeighter {
    fn weight(&self, _key: &u8, val: &Value<P>) -> u64 {
        val.current as u64
    }
}

#[derive(Debug, Clone)]
pub enum LifecycleEvent<P> {
    BeforeEvict {
        key: u8,
        seq: u32,
        new_current: u16,
    },
    Evict {
        is_hot: bool,
        key: u8,
        val: Value<P>,
    },
}

impl<P> LifecycleEvent<P> {
    fn cmp_key(&self) -> (u8, bool, u8, u32, u16) {
        match self {
            Self::BeforeEvict {
                key,
                seq,
                new_current,
            } => (0, false, *key, *seq, *new_current),
            Self::Evict { is_hot, key, val } => (1, *is_hot, *key, val.seq, val.current),
        }
    }
}

impl<P> PartialEq for LifecycleEvent<P> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_key() == other.cmp_key()
    }
}

impl<P> Eq for LifecycleEvent<P> {}

#[derive(Clone)]
pub struct FuzzLifecycle<P> {
    log: Arc<Mutex<Vec<LifecycleEvent<P>>>>,
    frozen: Arc<AtomicBool>,
}

impl<P> Default for FuzzLifecycle<P> {
    fn default() -> Self {
        Self {
            log: Arc::new(Mutex::new(Vec::new())),
            frozen: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl<P> FuzzLifecycle<P> {
    pub fn take_log(&self) -> Vec<LifecycleEvent<P>> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }

    pub fn is_log_empty(&self) -> bool {
        self.log.lock().unwrap().is_empty()
    }

    pub fn set_frozen(&self, frozen: bool) {
        self.frozen.store(frozen, Ordering::Relaxed);
    }

    fn record(&self, state: &mut Vec<LifecycleEvent<P>>, ev: LifecycleEvent<P>)
    where
        P: Clone,
    {
        state.push(ev.clone());
        self.log.lock().unwrap().push(ev);
    }
}

impl<P: PinModel> Lifecycle<u8, Value<P>> for FuzzLifecycle<P> {
    type RequestState = Vec<LifecycleEvent<P>>;

    fn is_pinned(&self, _key: &u8, val: &Value<P>) -> bool {
        val.pin
            .check_pinned(P::is_dynamic() && self.frozen.load(Ordering::Relaxed))
    }

    fn before_evict(&self, state: &mut Self::RequestState, key: &u8, val: &mut Value<P>) {
        if val.before_evict.apply(&mut val.current) {
            let ev = LifecycleEvent::BeforeEvict {
                key: *key,
                seq: val.seq,
                new_current: val.current,
            };
            self.record(state, ev);
        }
    }

    fn on_evict_cold(&self, state: &mut Self::RequestState, key: u8, val: Value<P>) {
        let ev = LifecycleEvent::Evict {
            is_hot: false,
            key,
            val,
        };
        self.record(state, ev);
    }

    fn on_evict_hot(&self, state: &mut Self::RequestState, key: u8, val: Value<P>) {
        let ev = LifecycleEvent::Evict {
            is_hot: true,
            key,
            val,
        };
        self.record(state, ev);
    }
}

#[derive(Debug, Clone)]
pub struct ModelEntry<P> {
    pub val: Value<P>,
    pub accesses: u64,
}

/// Shared shadow model reconciliation for both unsync and sync cache fuzzers.
pub struct ShadowModel<P> {
    pub entries: HashMap<u8, ModelEntry<P>>,
    pub next_seq: u32,
}

impl<P: PinModel> Default for ShadowModel<P> {
    fn default() -> Self {
        Self {
            entries: HashMap::default(),
            next_seq: 1,
        }
    }
}

impl<P: PinModel> ShadowModel<P> {
    pub fn make_value(&mut self, spec: ValueSpec<P::Input>) -> Value<P> {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        Value {
            seq,
            current: spec.w.value(),
            before_evict: spec.be,
            pin: P::from_input(spec.pin),
        }
    }

    pub fn total_weight(&self) -> u64 {
        self.entries.values().map(|e| e.val.current as u64).sum()
    }

    fn apply_existing_event(&mut self, ev: &LifecycleEvent<P>, displaced_key: Option<u8>) {
        match ev {
            LifecycleEvent::BeforeEvict {
                key,
                seq,
                new_current,
            } => {
                let entry = self
                    .entries
                    .get_mut(key)
                    .expect("before_evict for unknown key");
                assert_eq!(entry.val.seq, *seq);
                entry.val.current = *new_current;
            }
            LifecycleEvent::Evict { key, val, .. } => {
                if displaced_key != Some(*key) {
                    assert_ne!(val.current, 0, "evicted 0-weight item {key}");
                    assert!(!val.pin.is_pinned_now(), "evicted pinned item {key}");
                }
                let removed = self
                    .entries
                    .remove(key)
                    .expect("evicted key not in shadow model (or evicted twice)");
                assert_eq!(removed.val.id(), val.id());
            }
        }
    }

    pub fn apply_eviction_only(&mut self, events: &[LifecycleEvent<P>]) {
        for ev in events {
            self.apply_existing_event(ev, None);
        }
    }

    /// Reconciles lifecycle events from an insert / replace / placeholder-insert.
    /// Returns `(admitted, new_val_after_before_evict)`.
    pub fn apply_insert_events(
        &mut self,
        key: u8,
        mut new_val: Value<P>,
        returned_ok: bool,
        shard_capacity: u64,
        events: &[LifecycleEvent<P>],
    ) -> (bool, Value<P>) {
        let mut new_val_evicted = false;
        for ev in events {
            match ev {
                LifecycleEvent::BeforeEvict {
                    key: bk,
                    seq,
                    new_current,
                } if *seq == new_val.seq => {
                    assert_eq!(*bk, key);
                    new_val.current = *new_current;
                }
                LifecycleEvent::Evict {
                    is_hot,
                    key: ek,
                    val,
                } if val.seq == new_val.seq => {
                    assert_eq!(*ek, key);
                    assert!(
                        returned_ok,
                        "Err replace/placeholder must not emit new value to on_evict"
                    );
                    assert!(!new_val_evicted, "new value evicted twice");
                    assert_ne!(val.current, 0, "new 0-weight value evicted");
                    assert!(!val.pin.is_pinned_now(), "new pinned value evicted");
                    assert_eq!(val.current, new_val.current);
                    // Dynamic pin can enter Hot while pinned, then flip unpinned during advance_hot.
                    if !P::is_dynamic() && val.current as u64 > shard_capacity {
                        assert!(
                            !is_hot,
                            "overweight rejected item must route to on_evict_cold"
                        );
                    }
                    new_val_evicted = true;
                }
                _ => self.apply_existing_event(ev, Some(key)),
            }
        }
        if returned_ok && !new_val_evicted {
            let prev = self.entries.insert(
                key,
                ModelEntry {
                    val: new_val.clone(),
                    accesses: 0,
                },
            );
            assert!(prev.is_none(), "displaced resident {key} missing on_evict");
            (true, new_val)
        } else {
            (false, new_val)
        }
    }

    pub fn verify_iter<V: Borrow<Value<P>>>(
        &self,
        iter: impl IntoIterator<Item = (u8, V)>,
        mut check_extra: impl FnMut(u8, &ModelEntry<P>),
    ) {
        let mut seen = HashSet::default();
        for (k, v) in iter {
            assert!(seen.insert(k), "duplicate key {k} in iter()");
            let exp = self
                .entries
                .get(&k)
                .expect("iter() yielded key not in model");
            assert_eq!(v.borrow().id(), exp.val.id());
            check_extra(k, exp);
        }
        assert_eq!(seen.len(), self.entries.len());
    }

    pub fn verify_remove(&mut self, k: u8, removed: Option<(u8, Value<P>)>) {
        match (removed, self.entries.remove(&k)) {
            (Some((rk, rv)), Some(exp)) => {
                assert_eq!(rk, k);
                assert_eq!(rv.id(), exp.val.id());
            }
            (None, None) => {}
            _ => panic!("remove({k}) disagreed with shadow model"),
        }
    }

    pub fn verify_remove_if(
        &mut self,
        k: u8,
        pred: impl Fn(&Value<P>) -> bool,
        removed: Option<(u8, Value<P>)>,
    ) {
        if self.entries.get(&k).is_some_and(|e| pred(&e.val)) {
            let exp = self.entries.remove(&k).unwrap();
            let (rk, rv) = removed.expect("remove_if should have removed key");
            assert_eq!(rk, k);
            assert_eq!(rv.id(), exp.val.id());
        } else {
            assert!(removed.is_none());
        }
    }

    pub fn reconcile_insert(
        &mut self,
        lifecycle: &FuzzLifecycle<P>,
        lcs: Option<&[LifecycleEvent<P>]>,
        k: u8,
        val: Value<P>,
        shard_cap: u64,
    ) -> (bool, Value<P>) {
        let events = lifecycle.take_log();
        if let Some(lcs) = lcs {
            assert_eq!(lcs, events.as_slice());
        }
        self.apply_insert_events(k, val, true, shard_cap, &events)
    }

    pub fn verify_replace_err(
        &mut self,
        lifecycle: &FuzzLifecycle<P>,
        k: u8,
        val: Value<P>,
        lcs: &[LifecycleEvent<P>],
        shard_cap: u64,
        (rk, rv): (u8, Value<P>),
    ) {
        let events = lifecycle.take_log();
        assert_eq!(lcs, events.as_slice());
        let (_, expected_val) = self.apply_insert_events(k, val, false, shard_cap, &events);
        assert_eq!(rk, k);
        assert_eq!(rv.id(), expected_val.id());
        assert!(!self.entries.contains_key(&k));
    }

    pub fn verify_drain(
        &mut self,
        drain: impl Iterator<Item = (u8, Value<P>)>,
        take: Option<u8>,
        clears_unyielded: bool,
    ) {
        let prev_len = self.entries.len();
        let limit = take.map_or(usize::MAX, usize::from);
        let mut count = 0usize;
        for (k, v) in drain.take(limit) {
            count += 1;
            let exp = self
                .entries
                .remove(&k)
                .expect("drain yielded unknown or duplicate key");
            assert_eq!(v.id(), exp.val.id());
        }
        assert_eq!(count, prev_len.min(limit));
        if clears_unyielded {
            self.entries.clear();
        } else if take.is_none() {
            assert!(self.entries.is_empty(), "drain missed entries");
        }
    }
}

#[derive(Debug, Arbitrary)]
pub enum UnsyncOp<PinInput> {
    Insert(u8, ValueSpec<PinInput>),
    Replace(u8, ValueSpec<PinInput>, bool),
    Get(u8),
    Update(u8, ValueSpec<PinInput>, bool),
    GetOrGuard(u8, Option<ValueSpec<PinInput>>, bool),
    GetOrInsertWith(u8, ValueSpec<PinInput>, bool, Option<ValueSpec<PinInput>>),
    Remove(u8),
    RemoveIf(u8, u8),
    Retain(u8),
    SetCapacity(CapacitySpec),
    Reserve(u8),
    Iter,
    Clear,
    Drain(Option<u8>),
    CloneCheck,
}

#[derive(Debug, Arbitrary)]
pub struct UnsyncInput<PinInput> {
    pub config: CacheConfig,
    pub operations: Vec<UnsyncOp<PinInput>>,
}

type UnsyncCache<P> = Cache<u8, Value<P>, FuzzWeighter, FuzzHasher, FuzzLifecycle<P>>;

struct UnsyncHarness<P: PinModel> {
    cache: UnsyncCache<P>,
    lifecycle: FuzzLifecycle<P>,
    model: ShadowModel<P>,
    overweight_allowed: bool,
    hits: u64,
    misses: u64,
}

impl<P: PinModel> UnsyncHarness<P> {
    fn assert_matches(&self, cache: &UnsyncCache<P>) {
        assert_eq!(cache.len(), self.model.entries.len());
        assert_eq!(cache.is_empty(), self.model.entries.is_empty());
        assert_eq!(cache.weight(), self.model.total_weight());
        assert_eq!(cache.hits(), self.hits);
        assert_eq!(cache.misses(), self.misses);
    }

    fn assert_iter(&self, cache: &UnsyncCache<P>) {
        self.model
            .verify_iter(cache.iter().map(|(&k, v)| (k, v)), |k, exp| {
                assert_eq!(
                    cache.item_stats(&k).map(|s| s.access_count),
                    Some(exp.accesses)
                );
            });
    }

    fn verify_insert(
        &mut self,
        k: u8,
        val: Value<P>,
        lcs: Option<&[LifecycleEvent<P>]>,
        is_placeholder: bool,
    ) -> (bool, Value<P>) {
        let (admitted, expected_val) =
            self.model
                .reconcile_insert(&self.lifecycle, lcs, k, val, self.cache.capacity());
        if admitted {
            let peek = self
                .cache
                .peek(&k)
                .expect("admitted item missing from peek");
            assert_eq!(peek.id(), expected_val.id());
            assert_eq!(self.cache.item_stats(&k).unwrap().access_count, 0);
            if (!is_placeholder || expected_val.current != 0) && !P::is_dynamic() {
                self.overweight_allowed = false;
            }
        } else {
            assert!(self.cache.peek(&k).is_none());
        }
        assert_eq!(
            self.cache.contains_key(&k),
            self.model.entries.contains_key(&k)
        );
        (admitted, expected_val)
    }
}

pub fn run_unsync<P: PinModel>(input: UnsyncInput<P::Input>) {
    let key_domain = input.config.key_domain;
    let (options, hasher) = input.config.build(1, None);
    let lifecycle = FuzzLifecycle::<P>::default();
    let mut h = UnsyncHarness {
        cache: Cache::with_options(options, FuzzWeighter, hasher, lifecycle.clone()),
        lifecycle,
        model: ShadowModel::<P>::default(),
        overweight_allowed: false,
        hits: 0,
        misses: 0,
    };

    for op in input.operations {
        match op {
            UnsyncOp::Insert(k, spec) => {
                let k = key_domain.map(k);
                let was_present = h.model.entries.contains_key(&k);
                let val = h.model.make_value(spec);
                let mut lcs = Vec::new();
                h.cache.insert_with_lifecycle(k, val.clone(), &mut lcs);
                let (admitted, expected_val) = h.verify_insert(k, val, Some(&lcs), false);
                if !was_present
                    && !admitted
                    && lcs.iter().any(|ev| {
                        matches!(
                            ev,
                            LifecycleEvent::Evict { is_hot: false, val, .. }
                                if val.seq == expected_val.seq
                        )
                    })
                {
                    assert!(
                        expected_val.current as u64 > h.cache.weight_target_hot(),
                        "fitting new item {k} (weight {} <= target {}) was cold-rejected",
                        expected_val.current,
                        h.cache.weight_target_hot()
                    );
                }
            }
            UnsyncOp::Replace(k, spec, soft) => {
                let k = key_domain.map(k);
                let was_present = h.model.entries.contains_key(&k);
                let val = h.model.make_value(spec);
                let mut lcs = Vec::new();
                match h
                    .cache
                    .replace_with_lifecycle(k, val.clone(), soft, &mut lcs)
                {
                    Ok(()) => {
                        assert!(was_present, "replace succeeded for absent key {k}");
                        h.verify_insert(k, val, Some(&lcs), false);
                        if !P::is_dynamic() {
                            h.overweight_allowed = false;
                        }
                    }
                    Err(returned) => {
                        h.model.verify_replace_err(
                            &h.lifecycle,
                            k,
                            val,
                            &lcs,
                            h.cache.capacity(),
                            returned,
                        );
                        assert!(h.cache.peek(&k).is_none());
                    }
                }
            }
            UnsyncOp::Get(k) => {
                let k = key_domain.map(k);
                match (h.cache.get(&k), h.model.entries.get_mut(&k)) {
                    (Some(v), Some(exp)) => {
                        assert_eq!(v.id(), exp.val.id());
                        h.hits += 1;
                        exp.accesses += 1;
                        assert_eq!(h.cache.item_stats(&k).unwrap().access_count, exp.accesses);
                    }
                    (None, None) => {
                        h.misses += 1;
                        assert!(h.cache.item_stats(&k).is_none());
                    }
                    _ => panic!("get({k}) disagreed with shadow model"),
                }
            }
            UnsyncOp::Update(k, spec, peek) => {
                let k = key_domain.map(k);
                let new_val = h.model.make_value(spec);
                let ref_mut = if peek {
                    h.cache.peek_mut(&k)
                } else {
                    h.cache.get_mut(&k)
                };
                let grew = match (ref_mut, h.model.entries.get_mut(&k)) {
                    (Some(mut r), Some(exp)) => {
                        assert_eq!(r.id(), exp.val.id());
                        let grew = r.grew_or_unpinned(&new_val);
                        *r = new_val.clone();
                        exp.val = new_val;
                        if !peek {
                            h.hits += 1;
                            exp.accesses += 1;
                        }
                        grew
                    }
                    (None, None) => {
                        if !peek {
                            h.misses += 1;
                        }
                        false
                    }
                    _ => panic!("update({k}, peek={peek}) disagreed with shadow model"),
                };
                if grew && h.cache.weight() > h.cache.capacity() {
                    h.overweight_allowed = true;
                }
            }
            UnsyncOp::GetOrGuard(k, value, mutable) => {
                let k = key_domain.map(k);
                let mut prepared = value.map(|s| h.model.make_value(s));
                let inserted = {
                    let guard = if mutable {
                        match h.cache.get_mut_or_guard(&k) {
                            Ok(Some(mut r)) => {
                                let exp = h
                                    .model
                                    .entries
                                    .get_mut(&k)
                                    .expect("get_mut_or_guard hit missing");
                                assert_eq!(r.id(), exp.val.id());
                                h.hits += 1;
                                exp.accesses += 1;
                                Ok(prepared.take().is_some_and(|new_val| {
                                    let grew = r.grew_or_unpinned(&new_val);
                                    *r = new_val.clone();
                                    exp.val = new_val;
                                    grew
                                }))
                            }
                            Ok(None) => panic!("get_mut_or_guard returned Ok(None)"),
                            Err(g) => Err(g),
                        }
                    } else {
                        match h.cache.get_ref_or_guard(&k) {
                            Ok(v) => {
                                let exp = h
                                    .model
                                    .entries
                                    .get_mut(&k)
                                    .expect("get_ref_or_guard hit missing");
                                assert_eq!(v.id(), exp.val.id());
                                h.hits += 1;
                                exp.accesses += 1;
                                Ok(false)
                            }
                            Err(g) => Err(g),
                        }
                    };
                    match guard {
                        Ok(grew) => Ok(grew),
                        Err(g) => {
                            assert!(!h.model.entries.contains_key(&k));
                            h.misses += 1;
                            Err(match prepared.take() {
                                Some(val) if mutable => {
                                    g.insert(val.clone());
                                    Some((val, None))
                                }
                                Some(val) => {
                                    let mut lcs = Vec::new();
                                    g.insert_with_lifecycle(val.clone(), &mut lcs);
                                    Some((val, Some(lcs)))
                                }
                                None => {
                                    drop(g);
                                    None
                                }
                            })
                        }
                    }
                };
                match inserted {
                    Ok(true) if h.cache.weight() > h.cache.capacity() => {
                        h.overweight_allowed = true;
                    }
                    Ok(_) => {}
                    Err(Some((val, lcs))) => {
                        h.verify_insert(k, val, lcs.as_deref(), true);
                    }
                    Err(None) => assert!(h.cache.peek(&k).is_none()),
                }
            }
            UnsyncOp::GetOrInsertWith(k, spec, fail, mutate_after) => {
                let k = key_domain.map(k);
                let was_present = h.model.entries.contains_key(&k);
                let val = h.model.make_value(spec);
                let mutation = mutate_after.map(|s| h.model.make_value(s));
                let mut mutated_grew = false;
                let loader = || if fail { Err(()) } else { Ok(val.clone()) };
                let res: Result<Option<(u32, u16)>, ()> = match mutation.clone() {
                    Some(new_val) => h.cache.get_mut_or_insert_with(&k, loader).map(|opt| {
                        opt.map(|mut r| {
                            let before = r.id();
                            mutated_grew = r.grew_or_unpinned(&new_val);
                            *r = new_val;
                            before
                        })
                    }),
                    None => h
                        .cache
                        .get_or_insert_with(&k, loader)
                        .map(|opt| opt.map(|r| r.id())),
                };
                let has_entry = if was_present {
                    assert!(h.lifecycle.is_log_empty());
                    let exp = h.model.entries.get_mut(&k).unwrap();
                    assert_eq!(res, Ok(Some(exp.val.id())));
                    h.hits += 1;
                    exp.accesses += 1;
                    true
                } else {
                    h.misses += 1;
                    if fail {
                        assert_eq!(res, Err(()));
                        assert!(h.lifecycle.is_log_empty());
                        assert!(h.cache.peek(&k).is_none());
                        false
                    } else {
                        let (admitted, expected_val) = h.model.reconcile_insert(
                            &h.lifecycle,
                            None,
                            k,
                            val,
                            h.cache.capacity(),
                        );
                        if admitted {
                            assert_eq!(res, Ok(Some(expected_val.id())));
                            if expected_val.current != 0 && !P::is_dynamic() {
                                h.overweight_allowed = false;
                            }
                        } else {
                            assert_eq!(res, Ok(None));
                            assert!(h.cache.peek(&k).is_none());
                        }
                        admitted
                    }
                };
                if has_entry {
                    if let Some(new_val) = mutation {
                        h.model.entries.get_mut(&k).unwrap().val = new_val;
                        if mutated_grew && h.cache.weight() > h.cache.capacity() {
                            h.overweight_allowed = true;
                        }
                    }
                }
            }
            UnsyncOp::Remove(k) => {
                let k = key_domain.map(k);
                let removed = h.cache.remove(&k);
                h.model.verify_remove(k, removed);
                assert!(h.cache.peek(&k).is_none());
            }
            UnsyncOp::RemoveIf(k, salt) => {
                let k = key_domain.map(k);
                let pred = |v: &Value<P>| (v.seq as u8).wrapping_add(salt) & 1 == 0;
                let removed = h.cache.remove_if(&k, pred);
                h.model.verify_remove_if(k, pred, removed);
            }
            UnsyncOp::Retain(mask) => {
                let pred = |&k: &u8, v: &Value<P>| ((k ^ (v.seq as u8)) & mask) == 0;
                h.cache.retain(pred);
                h.model.entries.retain(|k, e| pred(k, &e.val));
            }
            UnsyncOp::SetCapacity(cap) => {
                let cap = cap.value();
                h.cache.set_capacity(cap);
                let events = h.lifecycle.take_log();
                h.model.apply_eviction_only(&events);
                assert_eq!(h.cache.capacity(), cap);
                if !P::is_dynamic() {
                    h.overweight_allowed = false;
                }
            }
            UnsyncOp::Reserve(additional) => h.cache.reserve(additional as usize),
            UnsyncOp::Iter => h.assert_iter(&h.cache),
            UnsyncOp::Clear => {
                h.cache.clear();
                h.model.entries.clear();
                h.overweight_allowed = false;
            }
            UnsyncOp::Drain(take) => {
                h.model.verify_drain(h.cache.drain(), take, true);
                h.overweight_allowed = false;
            }
            UnsyncOp::CloneCheck => {
                let cloned = h.cache.clone();
                h.assert_matches(&cloned);
                h.assert_iter(&cloned);
                cloned.validate(h.overweight_allowed || P::is_dynamic());
            }
        }
        assert!(h.lifecycle.is_log_empty(), "unconsumed lifecycle events");
        h.assert_matches(&h.cache);
        h.cache.validate(h.overweight_allowed || P::is_dynamic());
    }

    h.assert_iter(&h.cache);
    // Freeze dynamic pin flips, trigger eviction if overweight was allowed, and check strict bound.
    h.lifecycle.set_frozen(true);
    if h.overweight_allowed || P::is_dynamic() {
        h.cache.set_capacity(h.cache.capacity());
        let events = h.lifecycle.take_log();
        h.model.apply_eviction_only(&events);
        h.assert_matches(&h.cache);
    }
    h.cache.validate(false);
}
