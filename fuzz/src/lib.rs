use ahash::{HashMap, HashSet};
use arbitrary::Arbitrary;
use quick_cache::{unsync::Cache, Lifecycle, Options, OptionsBuilder, Weighter};
use std::{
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
    /// Masks hashes down to 1..=4 bits (2..=16 buckets) to force hash collisions
    /// across residents, ghosts, and placeholders.
    Colliding {
        seed: u32,
        bits: u8,
    },
}

#[derive(Clone)]
pub struct FuzzHasher {
    inner: ahash::RandomState,
    mask: u64,
}

impl FuzzHasher {
    pub fn new(mode: HashMode) -> Self {
        match mode {
            HashMode::Normal(seed) => Self {
                inner: ahash::RandomState::with_seed(seed as usize),
                mask: u64::MAX,
            },
            HashMode::Constant => Self {
                inner: ahash::RandomState::with_seed(0),
                mask: 0,
            },
            HashMode::Colliding { seed, bits } => Self {
                inner: ahash::RandomState::with_seed(seed as usize),
                mask: (1u64 << ((bits % 4) + 1)) - 1,
            },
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
            KeyDomain::Tiny(n) => key % ((n % 8) + 1),
            KeyDomain::Small(n) => key % ((n % 32) + 1),
            KeyDomain::Full => key,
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
            WeightSpec::Zero => 0,
            WeightSpec::One => 1,
            WeightSpec::Small(w) => w as u16,
            WeightSpec::Large(w) => w,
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
            CapacitySpec::Zero => 0,
            CapacitySpec::One => 1,
            CapacitySpec::Tiny(c) => c as u64,
            CapacitySpec::Medium(c) => c as u64,
            CapacitySpec::Max => u64::MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary, PartialEq, Eq)]
pub enum BeforeEvictMode {
    Keep,
    Zero,
    /// Reduces weight to at most `limit` (can shrink an overweight entry to a
    /// non-zero fitting weight or to 0).
    Shrink(u8),
}

impl BeforeEvictMode {
    pub fn apply(self, current: &mut u16) -> bool {
        let old = *current;
        match self {
            BeforeEvictMode::Keep => {}
            BeforeEvictMode::Zero => *current = 0,
            BeforeEvictMode::Shrink(limit) => *current = old.min(limit as u16),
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
            .hot_allocation(self.hot_allocation as f64 / (u8::MAX as f64))
            .ghost_allocation(self.ghost_allocation as f64 / (u8::MAX as f64))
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
    /// Called from `Lifecycle::is_pinned`. When `frozen` is true, must not mutate.
    fn check_pinned(&self, frozen: bool) -> bool;
    /// Side-effect-free read for assertions.
    fn is_pinned_now(&self) -> bool;
    /// True if pin state can flip spontaneously on `is_pinned` calls.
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

impl<P> PartialEq for LifecycleEvent<P> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::BeforeEvict {
                    key: k1,
                    seq: s1,
                    new_current: c1,
                },
                Self::BeforeEvict {
                    key: k2,
                    seq: s2,
                    new_current: c2,
                },
            ) => (k1, s1, c1) == (k2, s2, c2),
            (
                Self::Evict {
                    is_hot: h1,
                    key: k1,
                    val: v1,
                },
                Self::Evict {
                    is_hot: h2,
                    key: k2,
                    val: v2,
                },
            ) => (h1, k1, v1.id()) == (h2, k2, v2.id()),
            _ => false,
        }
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
        Self::new()
    }
}

impl<P> FuzzLifecycle<P> {
    pub fn new() -> Self {
        Self {
            log: Arc::new(Mutex::new(Vec::new())),
            frozen: Arc::new(AtomicBool::new(false)),
        }
    }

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
            self.record(
                state,
                LifecycleEvent::BeforeEvict {
                    key: *key,
                    seq: val.seq,
                    new_current: val.current,
                },
            );
        }
    }

    fn on_evict_cold(&self, state: &mut Self::RequestState, key: u8, val: Value<P>) {
        self.record(
            state,
            LifecycleEvent::Evict {
                is_hot: false,
                key,
                val,
            },
        );
    }

    fn on_evict_hot(&self, state: &mut Self::RequestState, key: u8, val: Value<P>) {
        self.record(
            state,
            LifecycleEvent::Evict {
                is_hot: true,
                key,
                val,
            },
        );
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

    /// Reconciles lifecycle events from an op that did not insert a new value
    /// (e.g. `set_capacity`).
    pub fn apply_eviction_only(&mut self, events: &[LifecycleEvent<P>]) {
        for ev in events {
            self.apply_existing_event(ev, None);
        }
    }

    /// Reconciles lifecycle events from an insert / replace / placeholder-insert of `(key, new_val)`.
    ///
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
                    // With dynamic pinning, a pinned overweight entry can enter Hot, flip
                    // unpinned during advance_hot, and legitimately route to on_evict_hot.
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
            assert!(
                self.entries
                    .insert(
                        key,
                        ModelEntry {
                            val: new_val.clone(),
                            accesses: 0,
                        },
                    )
                    .is_none(),
                "displaced resident {key} missing on_evict"
            );
            (true, new_val)
        } else {
            (false, new_val)
        }
    }
}

#[derive(Debug, Arbitrary)]
pub enum UnsyncOp<PinInput> {
    Insert {
        k: u8,
        spec: ValueSpec<PinInput>,
    },
    Replace {
        k: u8,
        spec: ValueSpec<PinInput>,
        soft: bool,
    },
    Get(u8),
    Update {
        k: u8,
        spec: ValueSpec<PinInput>,
        peek: bool,
    },
    PlaceholderRef {
        k: u8,
        insert: Option<ValueSpec<PinInput>>,
    },
    PlaceholderMut {
        k: u8,
        value: Option<ValueSpec<PinInput>>,
    },
    GetOrInsertWith {
        k: u8,
        spec: ValueSpec<PinInput>,
        fail: bool,
        mutate_after: Option<ValueSpec<PinInput>>,
    },
    Remove(u8),
    RemoveIf {
        k: u8,
        salt: u8,
    },
    Retain {
        mask: u8,
    },
    SetCapacity(CapacitySpec),
    Reserve(u8),
    Iter,
    Clear,
    Drain {
        take: Option<u8>,
    },
    CloneCheck,
}

#[derive(Debug, Arbitrary)]
pub struct UnsyncInput<PinInput> {
    pub config: CacheConfig,
    pub operations: Vec<UnsyncOp<PinInput>>,
}

type UnsyncCache<P> = Cache<u8, Value<P>, FuzzWeighter, FuzzHasher, FuzzLifecycle<P>>;

fn assert_unsync_matches_model<P: PinModel>(
    cache: &UnsyncCache<P>,
    model: &ShadowModel<P>,
    expected_hits: u64,
    expected_misses: u64,
) {
    assert_eq!(cache.len(), model.entries.len());
    assert_eq!(cache.is_empty(), model.entries.is_empty());
    assert_eq!(cache.weight(), model.total_weight());
    assert_eq!(cache.hits(), expected_hits);
    assert_eq!(cache.misses(), expected_misses);
}

fn assert_unsync_iter_matches<P: PinModel>(cache: &UnsyncCache<P>, model: &ShadowModel<P>) {
    let mut seen = HashSet::default();
    for (&k, v) in cache.iter() {
        assert!(seen.insert(k), "duplicate key {k} in iter()");
        let exp = model
            .entries
            .get(&k)
            .expect("iter() yielded key not in model");
        assert_eq!(v.id(), exp.val.id());
        assert_eq!(
            cache.item_stats(&k).map(|s| s.access_count),
            Some(exp.accesses)
        );
    }
    assert_eq!(seen.len(), model.entries.len());
}

#[allow(clippy::too_many_arguments)]
fn verify_unsync_insert<P: PinModel>(
    cache: &UnsyncCache<P>,
    lifecycle: &FuzzLifecycle<P>,
    model: &mut ShadowModel<P>,
    k: u8,
    val: Value<P>,
    lcs: Option<&[LifecycleEvent<P>]>,
    is_placeholder: bool,
    overweight_allowed: &mut bool,
) -> (bool, Value<P>) {
    let events = lifecycle.take_log();
    if let Some(lcs) = lcs {
        assert_eq!(lcs, events.as_slice());
    }
    let (admitted, expected_val) =
        model.apply_insert_events(k, val, true, cache.capacity(), &events);
    if admitted {
        let peek = cache.peek(&k).expect("admitted item missing from peek");
        assert_eq!(peek.id(), expected_val.id());
        assert_eq!(cache.item_stats(&k).unwrap().access_count, 0);
        if (!is_placeholder || expected_val.current != 0) && !P::is_dynamic() {
            *overweight_allowed = false;
        }
    } else {
        assert!(cache.peek(&k).is_none());
    }
    assert_eq!(cache.contains_key(&k), model.entries.contains_key(&k));
    (admitted, expected_val)
}

pub fn run_unsync<P: PinModel>(input: UnsyncInput<P::Input>) {
    let UnsyncInput { config, operations } = input;
    let key_domain = config.key_domain;
    let (options, hasher) = config.build(1, None);
    let lifecycle = FuzzLifecycle::<P>::new();

    let mut cache = Cache::with_options(options, FuzzWeighter, hasher, lifecycle.clone());
    let mut model = ShadowModel::<P>::default();
    let mut overweight_allowed = false;
    let mut expected_hits: u64 = 0;
    let mut expected_misses: u64 = 0;

    for op in operations {
        match op {
            UnsyncOp::Insert { k, spec } => {
                let k = key_domain.map(k);
                let was_present = model.entries.contains_key(&k);
                let val = model.make_value(spec);
                let mut lcs = Vec::new();
                cache.insert_with_lifecycle(k, val.clone(), &mut lcs);
                let (admitted, expected_val) = verify_unsync_insert(
                    &cache,
                    &lifecycle,
                    &mut model,
                    k,
                    val,
                    Some(&lcs),
                    false,
                    &mut overweight_allowed,
                );
                if !was_present && !admitted {
                    let cold_rejected = lcs.iter().any(|ev| {
                        matches!(
                            ev,
                            LifecycleEvent::Evict {
                                is_hot: false,
                                val,
                                ..
                            } if val.seq == expected_val.seq
                        )
                    });
                    if cold_rejected {
                        assert!(
                            expected_val.current as u64 > cache.weight_target_hot(),
                            "fitting new item {k} (weight {} <= target {}) was cold-rejected",
                            expected_val.current,
                            cache.weight_target_hot()
                        );
                    }
                }
            }
            UnsyncOp::Replace { k, spec, soft } => {
                let k = key_domain.map(k);
                let was_present = model.entries.contains_key(&k);
                let val = model.make_value(spec);
                let mut lcs = Vec::new();
                match cache.replace_with_lifecycle(k, val.clone(), soft, &mut lcs) {
                    Ok(()) => {
                        assert!(was_present, "replace succeeded for absent key {k}");
                        verify_unsync_insert(
                            &cache,
                            &lifecycle,
                            &mut model,
                            k,
                            val,
                            Some(&lcs),
                            false,
                            &mut overweight_allowed,
                        );
                        if !P::is_dynamic() {
                            overweight_allowed = false;
                        }
                    }
                    Err((rk, rv)) => {
                        let events = lifecycle.take_log();
                        assert_eq!(lcs, events);
                        let (_, expected_val) =
                            model.apply_insert_events(k, val, false, cache.capacity(), &events);
                        assert_eq!(rk, k);
                        assert_eq!(rv.id(), expected_val.id());
                        assert!(!model.entries.contains_key(&k));
                        assert!(cache.peek(&k).is_none());
                    }
                }
            }
            UnsyncOp::Get(k) => {
                let k = key_domain.map(k);
                match (cache.get(&k), model.entries.get_mut(&k)) {
                    (Some(v), Some(exp)) => {
                        assert_eq!(v.id(), exp.val.id());
                        expected_hits += 1;
                        exp.accesses += 1;
                        assert_eq!(cache.item_stats(&k).unwrap().access_count, exp.accesses);
                    }
                    (None, None) => {
                        expected_misses += 1;
                        assert!(cache.item_stats(&k).is_none());
                    }
                    _ => panic!("get({k}) disagreed with shadow model"),
                }
            }
            UnsyncOp::Update { k, spec, peek } => {
                let k = key_domain.map(k);
                let new_val = model.make_value(spec);
                let ref_mut = if peek {
                    cache.peek_mut(&k)
                } else {
                    cache.get_mut(&k)
                };
                let grew_or_unpinned = match (ref_mut, model.entries.get_mut(&k)) {
                    (Some(mut r), Some(exp)) => {
                        assert_eq!(r.id(), exp.val.id());
                        let grew = r.current < new_val.current
                            || (r.pin.is_pinned_now() && !new_val.pin.is_pinned_now());
                        *r = new_val.clone();
                        exp.val = new_val;
                        if !peek {
                            expected_hits += 1;
                            exp.accesses += 1;
                        }
                        grew
                    }
                    (None, None) => {
                        if !peek {
                            expected_misses += 1;
                        }
                        false
                    }
                    _ => panic!("update({k}, peek={peek}) disagreed with shadow model"),
                };
                if grew_or_unpinned && cache.weight() > cache.capacity() {
                    overweight_allowed = true;
                }
            }
            UnsyncOp::PlaceholderRef { k, insert } => {
                let k = key_domain.map(k);
                let inserted = match cache.get_ref_or_guard(&k) {
                    Ok(v) => {
                        let exp = model
                            .entries
                            .get_mut(&k)
                            .expect("get_ref_or_guard hit missing key");
                        assert_eq!(v.id(), exp.val.id());
                        expected_hits += 1;
                        exp.accesses += 1;
                        None
                    }
                    Err(g) => {
                        assert!(!model.entries.contains_key(&k));
                        expected_misses += 1;
                        if let Some(spec) = insert {
                            let val = model.make_value(spec);
                            let mut lcs = Vec::new();
                            g.insert_with_lifecycle(val.clone(), &mut lcs);
                            Some(Some((val, lcs)))
                        } else {
                            drop(g);
                            Some(None)
                        }
                    }
                };
                match inserted {
                    Some(Some((val, lcs))) => {
                        verify_unsync_insert(
                            &cache,
                            &lifecycle,
                            &mut model,
                            k,
                            val,
                            Some(&lcs),
                            true,
                            &mut overweight_allowed,
                        );
                    }
                    Some(None) => assert!(cache.peek(&k).is_none()),
                    None => {}
                }
            }
            UnsyncOp::PlaceholderMut { k, value } => {
                let k = key_domain.map(k);
                let prepared = value.map(|spec| model.make_value(spec));
                let outcome = match cache.get_mut_or_guard(&k) {
                    Ok(Some(mut r)) => {
                        let exp = model
                            .entries
                            .get_mut(&k)
                            .expect("get_mut_or_guard hit missing key");
                        assert_eq!(r.id(), exp.val.id());
                        expected_hits += 1;
                        exp.accesses += 1;
                        let grew = if let Some(new_val) = prepared {
                            let grew = r.current < new_val.current
                                || (r.pin.is_pinned_now() && !new_val.pin.is_pinned_now());
                            *r = new_val.clone();
                            exp.val = new_val;
                            grew
                        } else {
                            false
                        };
                        Ok(grew)
                    }
                    Ok(None) => panic!("get_mut_or_guard returned Ok(None)"),
                    Err(g) => {
                        assert!(!model.entries.contains_key(&k));
                        expected_misses += 1;
                        if let Some(val) = prepared {
                            g.insert(val.clone());
                            Err(Some(val))
                        } else {
                            drop(g);
                            Err(None)
                        }
                    }
                };
                match outcome {
                    Ok(grew_or_unpinned) => {
                        if grew_or_unpinned && cache.weight() > cache.capacity() {
                            overweight_allowed = true;
                        }
                    }
                    Err(Some(val)) => {
                        verify_unsync_insert(
                            &cache,
                            &lifecycle,
                            &mut model,
                            k,
                            val,
                            None,
                            true,
                            &mut overweight_allowed,
                        );
                    }
                    Err(None) => assert!(cache.peek(&k).is_none()),
                }
            }
            UnsyncOp::GetOrInsertWith {
                k,
                spec,
                fail,
                mutate_after,
            } => {
                let k = key_domain.map(k);
                let was_present = model.entries.contains_key(&k);
                let val = model.make_value(spec);
                let mutation = mutate_after.map(|s| model.make_value(s));
                let mut mutated_grew = false;
                let res: Result<Option<(u32, u16)>, ()> = match mutation.clone() {
                    Some(new_val) => cache
                        .get_mut_or_insert_with(&k, || if fail { Err(()) } else { Ok(val.clone()) })
                        .map(|opt| {
                            opt.map(|mut r| {
                                let before_id = r.id();
                                mutated_grew = r.current < new_val.current
                                    || (r.pin.is_pinned_now() && !new_val.pin.is_pinned_now());
                                *r = new_val;
                                before_id
                            })
                        }),
                    None => cache
                        .get_or_insert_with(&k, || if fail { Err(()) } else { Ok(val.clone()) })
                        .map(|opt| opt.map(|r| r.id())),
                };
                if was_present {
                    assert!(lifecycle.is_log_empty());
                    let exp = model.entries.get_mut(&k).unwrap();
                    assert_eq!(res, Ok(Some(exp.val.id())));
                    expected_hits += 1;
                    exp.accesses += 1;
                    if let Some(new_val) = mutation {
                        exp.val = new_val;
                        if mutated_grew && cache.weight() > cache.capacity() {
                            overweight_allowed = true;
                        }
                    }
                } else {
                    expected_misses += 1;
                    if fail {
                        assert_eq!(res, Err(()));
                        assert!(lifecycle.is_log_empty());
                        assert!(cache.peek(&k).is_none());
                    } else {
                        let events = lifecycle.take_log();
                        let (admitted, expected_val) =
                            model.apply_insert_events(k, val, true, cache.capacity(), &events);
                        if admitted {
                            assert_eq!(res, Ok(Some(expected_val.id())));
                            if expected_val.current != 0 && !P::is_dynamic() {
                                overweight_allowed = false;
                            }
                            if let Some(new_val) = mutation {
                                model.entries.get_mut(&k).unwrap().val = new_val;
                                if mutated_grew && cache.weight() > cache.capacity() {
                                    overweight_allowed = true;
                                }
                            }
                        } else {
                            assert_eq!(res, Ok(None));
                            assert!(cache.peek(&k).is_none());
                        }
                    }
                }
            }
            UnsyncOp::Remove(k) => {
                let k = key_domain.map(k);
                match (cache.remove(&k), model.entries.remove(&k)) {
                    (Some((rk, rv)), Some(exp)) => {
                        assert_eq!(rk, k);
                        assert_eq!(rv.id(), exp.val.id());
                    }
                    (None, None) => {}
                    _ => panic!("remove({k}) disagreed with shadow model"),
                }
                assert!(cache.peek(&k).is_none());
            }
            UnsyncOp::RemoveIf { k, salt } => {
                let k = key_domain.map(k);
                let pred = |v: &Value<P>| (v.seq as u8).wrapping_add(salt) & 1 == 0;
                let removed = cache.remove_if(&k, pred);
                if model.entries.get(&k).is_some_and(|e| pred(&e.val)) {
                    let exp = model.entries.remove(&k).unwrap();
                    let (rk, rv) = removed.expect("remove_if should have removed key");
                    assert_eq!(rk, k);
                    assert_eq!(rv.id(), exp.val.id());
                } else {
                    assert!(removed.is_none());
                }
            }
            UnsyncOp::Retain { mask } => {
                let pred = |&k: &u8, v: &Value<P>| ((k ^ (v.seq as u8)) & mask) == 0;
                cache.retain(pred);
                model.entries.retain(|k, e| pred(k, &e.val));
            }
            UnsyncOp::SetCapacity(cap) => {
                let cap = cap.value();
                cache.set_capacity(cap);
                let events = lifecycle.take_log();
                model.apply_eviction_only(&events);
                assert_eq!(cache.capacity(), cap);
                if !P::is_dynamic() {
                    overweight_allowed = false;
                }
            }
            UnsyncOp::Reserve(additional) => {
                cache.reserve(additional as usize);
            }
            UnsyncOp::Iter => {
                assert_unsync_iter_matches(&cache, &model);
            }
            UnsyncOp::Clear => {
                cache.clear();
                model.entries.clear();
                overweight_allowed = false;
            }
            UnsyncOp::Drain { take } => {
                let prev_len = model.entries.len();
                let limit = take.map_or(usize::MAX, usize::from);
                let mut count = 0usize;
                for (k, v) in cache.drain().take(limit) {
                    count += 1;
                    let exp = model
                        .entries
                        .remove(&k)
                        .expect("drain yielded unknown or duplicate key");
                    assert_eq!(v.id(), exp.val.id());
                }
                assert_eq!(count, prev_len.min(limit));
                model.entries.clear();
                overweight_allowed = false;
            }
            UnsyncOp::CloneCheck => {
                let cloned = cache.clone();
                assert_unsync_matches_model(&cloned, &model, expected_hits, expected_misses);
                assert_unsync_iter_matches(&cloned, &model);
                cloned.validate(overweight_allowed || P::is_dynamic());
            }
        }
        assert!(lifecycle.is_log_empty(), "unconsumed lifecycle events");
        assert_unsync_matches_model(&cache, &model, expected_hits, expected_misses);
        cache.validate(overweight_allowed || P::is_dynamic());
    }

    assert_unsync_iter_matches(&cache, &model);

    // Freeze dynamic pin flips, trigger eviction if overweight was allowed, and check strict weight bound.
    lifecycle.set_frozen(true);
    if overweight_allowed || P::is_dynamic() {
        cache.set_capacity(cache.capacity());
        let events = lifecycle.take_log();
        model.apply_eviction_only(&events);
        assert_unsync_matches_model(&cache, &model, expected_hits, expected_misses);
    }
    cache.validate(false);
}
