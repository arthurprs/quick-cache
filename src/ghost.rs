use std::mem;

const SLOTS_PER_BUCKET: usize = 15;

/// Derives an odd 31-bit fingerprint from a 64-bit key hash.
///
/// Mixing the upper and rotated lower halves preserves entropy inside a single
/// sync shard (whose shard index consumes bits `32..` on 64-bit targets) and
/// inside a bucket (whose index consumes the low `k` bits). Setting bit 0
/// ensures a valid fingerprint is never `0` (empty slot) and never equals the
/// bucket metadata word (whose bit 0 is always `0`).
#[inline(always)]
fn fingerprint(hash: u64) -> u32 {
    (((hash >> 32) as u32) ^ (hash as u32).rotate_right(13)) | 1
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
    words: [u32; 16],
}

const _: () = assert!(mem::size_of::<Bucket>() == 64);
const _: () = assert!(mem::align_of::<Bucket>() == 64);

impl Bucket {
    const ZERO: Self = Self { words: [0; 16] };

    #[inline(always)]
    fn head(&self) -> usize {
        ((self.words[15] & 0xff) >> 1) as usize
    }

    #[inline(always)]
    fn len(&self) -> usize {
        ((self.words[15] >> 8) & 0xff) as usize
    }

    #[inline(always)]
    fn set_meta(&mut self, head: usize, len: usize) {
        debug_assert!(head < SLOTS_PER_BUCKET && len <= SLOTS_PER_BUCKET);
        self.words[15] = ((head as u32) << 1) | ((len as u32) << 8);
    }

    #[inline(always)]
    fn insert(&mut self, fp: u32) {
        debug_assert_eq!(fp & 1, 1);
        let head = self.head();
        let len = self.len();
        self.words[head] = fp;
        let next_head = if head + 1 == SLOTS_PER_BUCKET {
            0
        } else {
            head + 1
        };
        let next_len = if len < SLOTS_PER_BUCKET {
            len + 1
        } else {
            SLOTS_PER_BUCKET
        };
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
        let idx = mask.trailing_zeros() as usize;
        let head = self.head();
        let len = self.len();
        let tail = if head >= len {
            head - len
        } else {
            head + SLOTS_PER_BUCKET - len
        };
        debug_assert!(idx < SLOTS_PER_BUCKET && len > 0);
        if idx < SLOTS_PER_BUCKET && tail < SLOTS_PER_BUCKET {
            self.words[idx] = self.words[tail];
            self.words[tail] = 0;
            self.set_meta(head, len - 1);
        }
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
    /// newest entries interleaved from oldest to newest.
    fn merge(a: &Self, b: &Self) -> Self {
        let len_a = a.len();
        let len_b = b.len();
        let (keep_a, keep_b) = if len_a + len_b <= SLOTS_PER_BUCKET {
            (len_a, len_b)
        } else {
            let half = SLOTS_PER_BUCKET.div_ceil(2);
            let ka = len_a.min(half);
            let kb = len_b.min(SLOTS_PER_BUCKET - ka);
            (SLOTS_PER_BUCKET - kb, kb)
        };

        let mut out = Self::ZERO;
        let mut ia = 0;
        let mut ib = 0;
        while ia < keep_a || ib < keep_b {
            if keep_a - ia >= keep_b - ib {
                out.insert(a.nth_from_newest(keep_a - 1 - ia));
                ia += 1;
            } else {
                out.insert(b.nth_from_newest(keep_b - 1 - ib));
                ib += 1;
            }
        }
        out
    }

    #[cfg(any(fuzzing, test))]
    fn validate(&self) {
        let meta = self.words[15];
        assert_eq!(meta & 1, 0, "bucket metadata bit 0 must stay 0");
        assert_eq!(meta >> 16, 0, "bucket metadata upper bits must stay 0");
        let head = self.head();
        let len = self.len();
        assert!(head < SLOTS_PER_BUCKET, "bucket head {head} out of range");
        assert!(len <= SLOTS_PER_BUCKET, "bucket len {len} out of range");
        let tail = if head >= len {
            head - len
        } else {
            head + SLOTS_PER_BUCKET - len
        };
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
/// out by FIFO), and shrinking merges sibling buckets keeping the newest entries.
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

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty()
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
    pub fn len(&self) -> usize {
        self.buckets.iter().map(Bucket::len).sum()
    }

    /// Resizes the filter toward `target` ghost slots using a power-of-two
    /// bucket count with hysteresis so small resident-count fluctuations do not
    /// reallocate. Preserves recent ghost entries across grows and shrinks.
    pub fn resize(&mut self, target: usize) {
        if target == 0 {
            self.buckets = Box::new([]);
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
            let mut next = vec![Bucket::ZERO; desired].into_boxed_slice();
            for chunk in next.chunks_exact_mut(current) {
                chunk.copy_from_slice(&self.buckets);
            }
            self.buckets = next;
        } else {
            let mut cur = mem::take(&mut self.buckets);
            while cur.len() > desired {
                let half = cur.len() >> 1;
                let mut next = vec![Bucket::ZERO; half].into_boxed_slice();
                for i in 0..half {
                    next[i] = Bucket::merge(&cur[i], &cur[i + half]);
                }
                cur = next;
            }
            self.buckets = cur;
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
    let upper = ceil_buckets
        .checked_next_power_of_two()
        .unwrap_or(1usize << (usize::BITS - 1));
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
        assert_eq!(filter.len(), 30);

        // Every one of the last 10 inserted entries should survive a 4x shrink.
        let recent_hits = hashes[190..].iter().filter(|&&h| filter.take(h)).count();
        assert!(
            recent_hits >= 8,
            "expected most recent ghosts to survive shrink, got {recent_hits}/10"
        );
        filter.validate();
    }

    #[test]
    fn hysteresis_prevents_oscillation() {
        let mut filter = GhostFilter::new();
        filter.resize(240); // 16 buckets (cap 240)
        assert_eq!(filter.buckets.len(), 16);

        // Inside deadband (150..=360) must not resize.
        filter.resize(350);
        assert_eq!(filter.buckets.len(), 16);
        filter.resize(160);
        assert_eq!(filter.buckets.len(), 16);

        // Above 360 grows to 32 buckets (cap 480).
        filter.resize(361);
        assert_eq!(filter.buckets.len(), 32);

        // Immediately dropping back to 350 stays at 32 (deadband 300..=720).
        filter.resize(350);
        assert_eq!(filter.buckets.len(), 32);
        filter.resize(300);
        assert_eq!(filter.buckets.len(), 32);

        // Below 300 shrinks back to 16.
        filter.resize(299);
        assert_eq!(filter.buckets.len(), 16);

        // Target 0 frees all buckets.
        filter.resize(0);
        assert!(filter.is_empty());
        assert_eq!(filter.memory_used(), 0);
    }
}
