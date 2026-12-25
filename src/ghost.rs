use std::mem;

const WORDS_PER_BUCKET: usize = 16;
const SLOTS_PER_BUCKET: usize = WORDS_PER_BUCKET - 1;

/// Derives an odd 31-bit fingerprint from a 64-bit key hash.
///
/// Mixing the upper and rotated lower halves preserves entropy inside a single
/// sync shard (whose shard index consumes bits `32..` on 64-bit targets) and
/// inside a bucket (whose index consumes the low `k` bits). Setting bit 0
/// ensures a valid fingerprint is never `0` (empty slot) and never equals the
/// bucket metadata word (whose bit 0 is always `0`).
#[inline(always)]
fn fingerprint(hash: u64) -> u32 {
    (((hash >> 32) as u32) ^ (hash as u32).rotate_right(16)) | 1
}

/// One 64-byte cache-line bucket holding a 15-entry circular FIFO of odd 31-bit
/// fingerprints plus packed `(head, len)` metadata in `words[15]`.
///
/// Invariant: `words[15] = (head << 1) | (len << 8)` has bit 0 cleared, so an
/// unconditional 16-lane scan for an odd fingerprint never matches metadata or
/// empty (`0`) slots and auto-vectorizes cleanly. The `len` live entries occupy
/// the cyclic range `[tail .. head)` mod 15, and all remaining slots are `0`.
#[repr(C, align(64))]
#[derive(Clone, Copy)]
struct Bucket {
    words: [u32; WORDS_PER_BUCKET],
}

const _: () = assert!(mem::size_of::<Bucket>() == 64);
const _: () = assert!(mem::align_of::<Bucket>() == 64);

impl Bucket {
    const ZERO: Self = Self {
        words: [0; WORDS_PER_BUCKET],
    };

    #[inline(always)]
    fn head(&self) -> usize {
        ((self.words[SLOTS_PER_BUCKET] >> 1) as usize) % WORDS_PER_BUCKET
    }

    #[inline(always)]
    fn len(&self) -> usize {
        ((self.words[SLOTS_PER_BUCKET] >> 8) as usize) % WORDS_PER_BUCKET
    }

    #[inline(always)]
    fn set_meta(&mut self, head: usize, len: usize) {
        debug_assert!(head < SLOTS_PER_BUCKET && len <= SLOTS_PER_BUCKET);
        self.words[SLOTS_PER_BUCKET] = ((head as u32) << 1) | ((len as u32) << 8);
    }

    #[inline(always)]
    fn tail(head: usize, len: usize) -> usize {
        // `head < 15` and `len <= 15` keep the result in `0..15`; `% WORDS_PER_BUCKET`
        // lowers to a mask and lets LLVM prove `< 16` without a runtime bounds check.
        (if head >= len {
            head - len
        } else {
            head + SLOTS_PER_BUCKET - len
        }) % WORDS_PER_BUCKET
    }

    #[inline(always)]
    fn insert(&mut self, fp: u32) {
        debug_assert_eq!(fp & 1, 1);
        let head = self.head();
        let len = self.len();
        self.words[head] = fp;
        let next_head = (head + 1) % SLOTS_PER_BUCKET;
        let next_len = (len + 1).min(SLOTS_PER_BUCKET);
        self.set_meta(next_head, next_len);
    }

    /// Removes one matching fingerprint using O(1) swap-with-tail compaction
    /// so the circular buffer stays contiguous without empty holes.
    #[inline(always)]
    fn take(&mut self, fp: u32) -> bool {
        debug_assert_eq!(fp & 1, 1);
        let mut mask = 0u32;
        for (i, &word) in self.words.iter().enumerate() {
            mask |= u32::from(word == fp) << i;
        }
        if mask == 0 {
            return false;
        }
        let idx = (mask.trailing_zeros() as usize) % WORDS_PER_BUCKET;
        let head = self.head();
        let len = self.len();
        let tail = Self::tail(head, len);
        debug_assert!(idx < SLOTS_PER_BUCKET && tail < SLOTS_PER_BUCKET && len > 0);
        self.words[idx] = self.words[tail];
        self.words[tail] = 0;
        self.set_meta(head, len - 1);
        true
    }

    /// Returns the `offset`-th newest live fingerprint (`0` is most recent).
    #[inline]
    fn nth_from_newest(&self, offset: usize) -> u32 {
        let head = self.head();
        debug_assert!(offset < self.len());
        let idx = if head > offset {
            head - 1 - offset
        } else {
            head + SLOTS_PER_BUCKET - 1 - offset
        };
        self.words[idx]
    }

    /// Merges two sibling buckets during a 2x shrink, retaining up to 15 of the
    /// newest distinct entries interleaved from oldest to newest.
    fn merge(a: &Self, b: &Self) -> Self {
        let mut kept = [0u32; SLOTS_PER_BUCKET];
        let mut count = 0usize;
        // Walk newest-to-oldest, alternating between siblings so neither half
        // starves the other, and skip duplicate fingerprints left over from a
        // prior grow -> shrink before sibling copies aged out.
        'outer: for offset in 0..a.len().max(b.len()) {
            for bucket in [a, b] {
                if offset < bucket.len() {
                    let fp = bucket.nth_from_newest(offset);
                    if !kept[..count].contains(&fp) {
                        kept[count] = fp;
                        count += 1;
                        if count == SLOTS_PER_BUCKET {
                            break 'outer;
                        }
                    }
                }
            }
        }

        let mut out = Self::ZERO;
        for &fp in kept[..count].iter().rev() {
            out.insert(fp);
        }
        out
    }

    #[cfg(any(fuzzing, test))]
    fn validate(&self) {
        let meta = self.words[SLOTS_PER_BUCKET];
        let head = self.head();
        let len = self.len();
        assert_eq!(
            meta,
            ((head as u32) << 1) | ((len as u32) << 8),
            "bucket metadata {meta:#x} has invalid unused bits"
        );
        assert!(head < SLOTS_PER_BUCKET, "bucket head {head} out of range");
        assert!(len <= SLOTS_PER_BUCKET, "bucket len {len} out of range");
        let tail = Self::tail(head, len);
        for offset in 0..SLOTS_PER_BUCKET {
            let idx = (tail + offset) % SLOTS_PER_BUCKET;
            let word = self.words[idx];
            if offset < len {
                assert_eq!(
                    word & 1,
                    1,
                    "live slot {idx} (offset {offset}, len {len}) must hold odd fingerprint, got {word:#x}"
                );
            } else {
                assert_eq!(
                    word, 0,
                    "empty slot {idx} (offset {offset}, len {len}) must be 0, got {word:#x}"
                );
            }
        }
    }
}

/// Compact set-associative ghost history storing 31-bit fingerprints in
/// power-of-two aligned 64-byte buckets (~4.27 bytes per ghost slot).
///
/// Power-of-two bucket counts allow `& mask` indexing and history-preserving
/// resizes without storing full 64-bit hashes: growing replicates each bucket
/// into its two child buckets (zero false negatives; the duplicate half ages
/// out by FIFO), and shrinking merges sibling buckets keeping the newest
/// distinct entries. If a ghost is taken after a grow and a shrink occurs
/// before its sibling copy ages out, the stale copy can reappear as a
/// probabilistic admission hint.
#[derive(Clone)]
pub struct GhostFilter {
    buckets: Box<[Bucket]>,
}

impl GhostFilter {
    pub fn new() -> Self {
        Self {
            buckets: Box::new([]),
        }
    }

    /// Returns true once ghost buckets have been allocated.
    #[inline]
    pub fn is_active(&self) -> bool {
        !self.buckets.is_empty()
    }

    #[inline]
    pub fn clear(&mut self) {
        self.buckets = Box::new([]);
    }

    #[inline]
    pub fn memory_used(&self) -> usize {
        self.buckets.len() * mem::size_of::<Bucket>()
    }

    #[cfg(test)]
    pub fn slot_capacity(&self) -> usize {
        self.buckets.len() * SLOTS_PER_BUCKET
    }

    #[cfg(test)]
    pub fn entry_count(&self) -> usize {
        self.buckets.iter().map(Bucket::len).sum()
    }

    /// Resizes the filter toward `target` ghost slots using a power-of-two
    /// bucket count with hysteresis so small resident-count fluctuations do not
    /// reallocate. Preserves recent ghost entries across grows and shrinks.
    pub fn resize(&mut self, target: usize) {
        if target == 0 {
            self.clear();
            return;
        }
        let current = self.buckets.len();
        if current == 0 {
            let desired = nearest_buckets(target);
            self.buckets = vec![Bucket::ZERO; desired].into_boxed_slice();
            return;
        }

        let current_cap = current.saturating_mul(SLOTS_PER_BUCKET);
        let should_grow = target > current_cap.saturating_add(current_cap >> 1);
        let should_shrink = current > 1 && target < current_cap.saturating_mul(5) / 8;
        if !should_grow && !should_shrink {
            return;
        }

        let desired = nearest_buckets(target);
        if desired == current {
            return;
        }

        if desired > current {
            self.buckets = self.buckets.repeat(desired / current).into_boxed_slice();
        } else {
            // Merge sibling halves in place so multi-step shrinks allocate once.
            let mut cur_len = current;
            while cur_len > desired {
                cur_len >>= 1;
                for i in 0..cur_len {
                    self.buckets[i] = Bucket::merge(&self.buckets[i], &self.buckets[i + cur_len]);
                }
            }
            self.buckets = self.buckets[..desired].into();
        }
    }

    #[inline]
    pub fn insert(&mut self, hash: u64) {
        let len = self.buckets.len();
        if len == 0 {
            return;
        }
        let idx = (hash as usize) & (len - 1);
        self.buckets[idx].insert(fingerprint(hash));
    }

    #[inline]
    pub fn take(&mut self, hash: u64) -> bool {
        let len = self.buckets.len();
        if len == 0 {
            return false;
        }
        let idx = (hash as usize) & (len - 1);
        self.buckets[idx].take(fingerprint(hash))
    }

    #[cfg(any(fuzzing, test))]
    pub fn validate(&self) {
        assert!(
            self.buckets.is_empty() || self.buckets.len().is_power_of_two(),
            "ghost bucket count {} must be 0 or power of two",
            self.buckets.len()
        );
        for bucket in &self.buckets {
            bucket.validate();
        }
    }
}

fn nearest_buckets(target: usize) -> usize {
    let ceil_buckets = target.div_ceil(SLOTS_PER_BUCKET).max(1);
    let upper = ceil_buckets.next_power_of_two();
    let lower = upper >> 1;
    if lower > 0
        && target.saturating_mul(5) < lower.saturating_mul(SLOTS_PER_BUCKET).saturating_mul(7)
    {
        lower
    } else {
        upper
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash_key(k: u64) -> u64 {
        // SplitMix64 mixer for deterministic test hashes.
        let mut z = k.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[test]
    fn bucket_fifo_and_swap_with_tail() {
        let mut b = Bucket::ZERO;
        b.validate();

        // Fill bucket completely (15 entries).
        for i in 0..15u64 {
            b.insert(fingerprint(hash_key(i)));
            b.validate();
        }
        assert_eq!(b.len(), 15);

        // Inserting a 16th entry evicts the oldest (0).
        b.insert(fingerprint(hash_key(15)));
        b.validate();
        assert!(!b.take(fingerprint(hash_key(0))));
        assert!(b.take(fingerprint(hash_key(15))));
        b.validate();
        assert_eq!(b.len(), 14);
        assert!(!b.take(fingerprint(hash_key(15))));

        // Remove middle and tail entries, verifying compaction keeps all others intact.
        assert!(b.take(fingerprint(hash_key(7))));
        assert!(b.take(fingerprint(hash_key(1))));
        b.validate();
        assert_eq!(b.len(), 12);

        for i in 2..15u64 {
            if i == 7 {
                assert!(!b.take(fingerprint(hash_key(i))));
            } else {
                assert!(b.take(fingerprint(hash_key(i))), "missing key {i}");
            }
            b.validate();
        }
        assert_eq!(b.len(), 0);
    }

    #[test]
    fn grow_preserves_all_entries() {
        let mut filter = GhostFilter::new();
        filter.resize(60); // 4 buckets = 60 slots
        assert_eq!(filter.buckets.len(), 4);

        let mut inserted = Vec::new();
        for k in 0..40u64 {
            let h = hash_key(k);
            // Only track keys whose bucket didn't overflow yet.
            let b = (h as usize) & 3;
            if filter.buckets[b].len() < SLOTS_PER_BUCKET {
                filter.insert(h);
                inserted.push(h);
            }
        }
        filter.validate();

        // Grow 4 -> 8 -> 32 buckets.
        filter.resize(120);
        assert_eq!(filter.buckets.len(), 8);
        filter.validate();

        filter.resize(480);
        assert_eq!(filter.buckets.len(), 32);
        filter.validate();

        for &h in &inserted {
            assert!(filter.take(h), "lost ghost entry after grow");
            // Second take must miss even though sibling buckets hold stale copies.
            assert!(!filter.take(h), "double-matched ghost entry after grow");
        }
        filter.validate();
    }

    #[test]
    fn shrink_preserves_newest_entries() {
        let mut filter = GhostFilter::new();
        filter.resize(120); // 8 buckets
        assert_eq!(filter.buckets.len(), 8);

        // Insert 200 distinct hashes; the most recent ones should survive shrinking 8 -> 2.
        let mut hashes = Vec::new();
        for k in 0..200u64 {
            let h = hash_key(k);
            filter.insert(h);
            hashes.push(h);
        }
        filter.validate();

        filter.resize(30); // 2 buckets
        assert_eq!(filter.buckets.len(), 2);
        filter.validate();
        assert_eq!(filter.entry_count(), 30);

        // Most of the last 10 inserted entries should survive a 4x shrink.
        let recent_hits = hashes[190..].iter().filter(|&&h| filter.take(h)).count();
        assert!(
            recent_hits >= 8,
            "expected most recent ghosts to survive shrink, got {recent_hits}/10"
        );
        filter.validate();
    }

    #[test]
    fn bucket_merge_dedup_and_asymmetric() {
        let bucket_from = |keys: std::ops::Range<u64>| {
            let mut b = Bucket::ZERO;
            for k in keys {
                b.insert(fingerprint(hash_key(k)));
            }
            b
        };
        let assert_takes_exact = |mut b: Bucket, expected: &[u64]| {
            b.validate();
            assert_eq!(b.len(), expected.len());
            for &k in expected {
                let fp = fingerprint(hash_key(k));
                assert!(b.take(fp), "missing expected key {k}");
                assert!(!b.take(fp), "duplicate key {k} survived merge");
            }
            assert_eq!(b.len(), 0);
        };

        // Wrapped full bucket (0..20 leaves 5..20 with head = 5) deduplicates cleanly on grow -> shrink.
        let full = bucket_from(0..20);
        assert_takes_exact(Bucket::merge(&full, &full), &(5..20).collect::<Vec<_>>());

        // Non-overflow merge retains all entries from both siblings.
        let a = bucket_from(100..106);
        let b = bucket_from(200..205);
        let mut both_expected: Vec<u64> = (100..106).collect();
        both_expected.extend(200..205);
        assert_takes_exact(Bucket::merge(&a, &b), &both_expected);

        // Asymmetric overflow (15 + 2) keeps both small-half entries + 13 newest from full half.
        let small = bucket_from(300..302);
        let mut asym_expected: Vec<u64> = (7..20).collect();
        asym_expected.extend(300..302);
        assert_takes_exact(Bucket::merge(&full, &small), &asym_expected);
        assert_takes_exact(Bucket::merge(&small, &full), &asym_expected);
    }

    #[test]
    fn hysteresis_prevents_oscillation() {
        let mut filter = GhostFilter::new();
        // (target, expected_buckets): deadbands are 150..=360 (16) and 300..=720 (32).
        for (target, expected_buckets) in [
            (240, 16),
            (350, 16),
            (160, 16),
            (361, 32),
            (350, 32),
            (300, 32),
            (299, 16),
            (1, 1),
            (1, 1),
            (0, 0),
        ] {
            filter.resize(target);
            assert_eq!(filter.buckets.len(), expected_buckets, "target={target}");
            filter.validate();
        }
        assert!(!filter.is_active());
        assert_eq!(filter.memory_used(), 0);
    }
}
