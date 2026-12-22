pub type Token = std::num::NonZeroU32;

#[derive(Debug, Clone)]
struct Entry<T> {
    item: Option<T>,
    /// The next item in the list (possibly itself).
    /// When `item` is None, `next` points ot the next free token in the slab.
    next: Token,
    /// The previous item in the list (possibly itself).
    /// Unused if `item` is None.
    prev: Token,
}

/// A slab like structure that also maintains circular lists with its items.
#[derive(Debug, Clone)]
pub struct LinkedSlab<T> {
    entries: Vec<Entry<T>>,
    next_free: Token,
}

impl<T> LinkedSlab<T> {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Vec::with_capacity(capacity),
            next_free: Token::new(1).unwrap(),
        }
    }

    /// Reserves capacity for at least `additional` more entries to be inserted.
    ///
    /// This pre-allocates the backing storage so that subsequent `insert`s don't
    /// trigger a reallocation (and the associated copy) of the whole slab.
    /// Growth follows the same power-of-two subdivision curve as [`Self::insert`],
    /// keeping repeated small `reserve` calls amortized O(n) while avoiding 2x
    /// overshoot on large slabs.
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        if additional > self.entries.capacity() - self.entries.len() {
            self.reserve_slow(additional);
        }
    }

    const MIN_CAP: usize = if std::mem::size_of::<Entry<T>>() > 1024 {
        1
    } else {
        4
    };

    /// Computes the next capacity using power-of-two subdivision steps:
    /// - `< 64`: 2x (starting at 4, or 1 when `size_of::<Entry<T>>() > 1024`, capped at 96)
    /// - `64..1024`: 2 subdivisions per octave (`64, 96, 128, 192, 256, ...`)
    /// - `>= 1024`: 4 subdivisions per octave (`1024, 1280, 1536, 1792, 2048, ...`)
    ///
    /// Subdivision steps hit every `2^k` and `1.5 * 2^k` exactly, align with
    /// size-class allocators and OS pages, and bound on-grid slab over-allocation
    /// to <= 25% for large shards instead of 100%.
    fn next_capacity(cap: usize) -> usize {
        if cap < 64 {
            return (cap * 2).max(Self::MIN_CAP).min(96);
        }
        let shift = if cap < 1024 { 1 } else { 2 };
        let step = 1usize << (cap.ilog2() - shift);
        let base = cap.saturating_add(step >> 1) & !(step - 1);
        let next_step = 1usize << (base.ilog2() - if base < 1024 { 1 } else { 2 });
        base.saturating_add(next_step)
    }

    #[cold]
    #[inline(never)]
    fn reserve_slow(&mut self, additional: usize) {
        let cap = self.entries.capacity();
        let Some(required) = self.entries.len().checked_add(additional) else {
            self.entries.reserve_exact(additional);
            return;
        };
        let target = required.max(Self::next_capacity(cap));
        self.entries.reserve_exact(target - self.entries.len());
    }

    /// The number of entries the slab can hold without reallocating.
    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.entries.capacity()
    }

    #[cfg(fuzzing)]
    pub fn len(&self) -> usize {
        self.entries.iter().filter(|e| e.item.is_some()).count()
    }

    #[cfg(any(fuzzing, test))]
    pub fn validate(&self) {
        let mut in_freelist = vec![false; self.entries.len()];
        let mut next_free = self.next_free;
        while next_free.get() as usize - 1 != self.entries.len() {
            let idx = next_free.get() as usize;
            assert!(
                idx <= self.entries.len(),
                "freelist token {idx} out of bounds (len={})",
                self.entries.len()
            );
            assert!(!in_freelist[idx - 1], "cycle in freelist at {idx}");
            in_freelist[idx - 1] = true;
            let e = &self.entries[idx - 1];
            assert!(e.item.is_none(), "{next_free} is in freelist but has item");
            next_free = e.next;
        }
        for (i, e) in self.entries.iter().enumerate() {
            let slot = i + 1;
            if e.item.is_some() {
                let prev = e.prev.get() as usize;
                let next = e.next.get() as usize;
                assert!(prev <= self.entries.len(), "prev {prev} out of bounds");
                assert!(next <= self.entries.len(), "next {next} out of bounds");
                assert!(!in_freelist[prev - 1]);
                assert!(!in_freelist[next - 1]);
                assert_eq!(
                    self.entries[prev - 1].next.get() as usize,
                    slot,
                    "broken prev->next link at {slot}"
                );
                assert_eq!(
                    self.entries[next - 1].prev.get() as usize,
                    slot,
                    "broken next->prev link at {slot}"
                );
            } else {
                assert!(in_freelist[i], "leaked free slot {slot}");
            }
        }
    }

    /// Inserts a new entry in the list.
    /// Initially, the item will belong to a list only containing itself.
    ///
    /// # Panics
    /// Panics if number of items exceed `u32::MAX - 1`.
    pub fn insert(&mut self, item: T) -> Token {
        let token = self.next_free;
        // eprintln!("linkedslab::insert token {token} head {head:?}");
        let idx = (token.get() - 1) as usize;
        if idx < self.entries.len() {
            let entry = &mut self.entries[idx];
            self.next_free = entry.next;
            (entry.prev, entry.next) = (token, token);
            debug_assert!(entry.item.is_none());
            entry.item = Some(item);
        } else {
            debug_assert_eq!(idx, self.entries.len());
            self.next_free = Token::new(token.get().wrapping_add(1)).expect("Capacity overflow");
            self.reserve(1);
            self.entries.push(Entry {
                next: token,
                prev: token,
                item: Some(item),
            });
        }
        token
    }

    /// Gets an entry and a token to the next entry.
    #[inline]
    pub fn get(&self, index: Token) -> Option<(&T, Token)> {
        if let Some(entry) = self.entries.get((index.get() - 1) as usize) {
            if let Some(v) = &entry.item {
                return Some((v, entry.next));
            }
        }
        None
    }

    /// Gets an entry and a token to the next entry.
    #[inline]
    pub fn get_mut(&mut self, index: Token) -> Option<(&mut T, Token)> {
        if let Some(entry) = self.entries.get_mut((index.get() - 1) as usize) {
            if let Some(v) = &mut entry.item {
                return Some((v, entry.next));
            }
        }
        None
    }

    /// Gets an entry and a token to the next entry w/o checking, thus unsafe.
    #[inline]
    pub unsafe fn get_unchecked(&self, index: Token) -> (&T, Token) {
        unsafe {
            let entry = self.entries.get_unchecked((index.get() - 1) as usize);
            let v = entry.item.as_ref().unwrap_unchecked();
            (v, entry.next)
        }
    }

    /// Gets an entry and a token to the next entry w/o checking, thus unsafe.
    #[inline]
    pub unsafe fn get_mut_unchecked(&mut self, index: Token) -> (&mut T, Token) {
        unsafe {
            let entry = self.entries.get_unchecked_mut((index.get() - 1) as usize);
            let v = entry.item.as_mut().unwrap_unchecked();
            (v, entry.next)
        }
    }

    /// Links an entry before `target_head`. Returns the item next to the linked item,
    /// which is either the item itself or `target_head`.
    ///
    /// # Panics
    /// Panics on out of bounds access.
    /// Panics (in debug mode) if linking an absent entry.
    pub fn link(&mut self, idx: Token, target_head: Option<Token>) -> Token {
        // eprintln!("linkedslab::link {idx} head {target_head:?}");
        let (prev, next) = if let Some(target_head) = target_head {
            let head = &mut self.entries[(target_head.get() - 1) as usize];
            debug_assert!(head.item.is_some());
            let before_head_idx = head.prev;
            head.prev = idx;
            let before_head = &mut self.entries[(before_head_idx.get() - 1) as usize];
            debug_assert!(before_head.item.is_some());
            debug_assert_eq!(before_head.next, target_head);
            before_head.next = idx;
            (before_head_idx, target_head)
        } else {
            (idx, idx)
        };

        let entry = &mut self.entries[(idx.get() - 1) as usize];
        debug_assert!(entry.item.is_some());
        debug_assert_eq!(entry.next, idx);
        debug_assert_eq!(entry.prev, idx);
        (entry.prev, entry.next) = (prev, next);
        next
    }

    /// Unlinks an entry without removing it from the ring
    /// Returns next item in the list, if not self.
    ///
    /// # Panics
    /// Panics on out of bounds access.
    /// Panics (in debug mode) if unlinking an absent entry.
    pub fn unlink(&mut self, idx: Token) -> Option<Token> {
        // eprintln!("linkedslab::unlink {idx}");
        let entry = &mut self.entries[(idx.get() - 1) as usize];
        debug_assert!(entry.item.is_some());
        let (prev_idx, next_idx) = (entry.prev, entry.next);
        if next_idx == idx {
            debug_assert_eq!(prev_idx, idx);
            // single item list, nothing to do
            None
        } else {
            (entry.prev, entry.next) = (idx, idx);
            let next = &mut self.entries[(next_idx.get() - 1) as usize];
            debug_assert!(next.item.is_some());
            debug_assert_eq!(next.prev, idx);
            next.prev = prev_idx;
            let prev = &mut self.entries[(prev_idx.get() - 1) as usize];
            debug_assert!(prev.item.is_some());
            debug_assert_eq!(prev.next, idx);
            prev.next = next_idx;
            Some(next_idx)
        }
    }

    /// Unlinks and removes the entry from the ring.
    /// Returns next item in the list, if not self.
    ///
    /// # Panics
    /// Panics on out of bounds access.
    pub fn remove(&mut self, idx: Token) -> Option<(T, Option<Token>)> {
        // eprintln!("linkedslab::remove {idx}");
        let next = self.unlink(idx);
        let entry = &mut self.entries[(idx.get() - 1) as usize];
        let old_item = entry.item.take()?;
        entry.next = self.next_free;
        self.next_free = idx;
        Some((old_item, next))
    }

    /// The Token that will be returned by the next call to `insert()`
    pub fn next_free(&self) -> Token {
        self.next_free
    }

    /// Drains all items from the slab.
    ///
    /// The slab will be emptied even if the returned iterator isn't fully consumed.
    pub fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
        self.next_free = Token::new(1).unwrap();
        self.entries.drain(..).flat_map(|i| i.item)
    }

    /// Iterator for the items in the slab
    pub fn iter(&self) -> impl Iterator<Item = &'_ T> + '_ {
        self.entries.iter().flat_map(|i| i.item.as_ref())
    }

    /// Iterator for the items in the slab, starting after a given token.
    pub fn iter_from(
        &self,
        continuation: Option<Token>,
    ) -> impl Iterator<Item = (Token, &'_ T)> + '_ {
        let skip = continuation.map_or(0, |c| c.get() as usize);
        self.entries
            .iter()
            .skip(skip)
            .enumerate()
            .filter_map(move |(i, e)| {
                if let Some(item) = &e.item {
                    Some((Token::new((skip + i + 1) as u32)?, item))
                } else {
                    None
                }
            })
    }

    /// Get the memory used by LinkedSlab
    ///
    /// It should be noted that if cache key or value is some type like `Vec<T>`,
    /// the memory allocated in the heap will not be counted.
    pub fn memory_used(&self) -> usize {
        self.entries.len() * std::mem::size_of::<Entry<T>>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_avoids_realloc() {
        let mut slab: LinkedSlab<u64> = LinkedSlab::with_capacity(0);
        slab.reserve(1000);
        let cap = slab.entries.capacity();
        assert!(cap >= 1000);
        // Inserting up to the reserved capacity must not reallocate.
        for i in 0..cap as u64 {
            slab.insert(i);
        }
        assert_eq!(
            slab.entries.capacity(),
            cap,
            "slab reallocated despite reserve"
        );
    }

    #[test]
    fn tiered_growth_bounds_overshoot() {
        let expected = [
            4, 8, 16, 32, 64, 96, 128, 192, 256, 384, 512, 768, 1024, 1280, 1536, 1792, 2048, 2560,
            3072,
        ];
        for reserve_one in [false, true] {
            let mut slab: LinkedSlab<u64> = LinkedSlab::with_capacity(0);
            let mut caps = Vec::new();
            for i in 0..2_561u64 {
                if reserve_one {
                    slab.reserve(1);
                }
                slab.insert(i);
                let cap = slab.entries.capacity();
                if caps.last().copied() != Some(cap) {
                    caps.push(cap);
                }
            }
            assert_eq!(caps, expected, "reserve_one={reserve_one}");
        }
    }

    #[test]
    fn next_capacity_monotonic_and_on_grid() {
        let mut prev = 0;
        for cap in 0..=10_000usize {
            let next = LinkedSlab::<u64>::next_capacity(cap);
            assert!(next > cap, "next_capacity({cap}) = {next} did not grow");
            assert!(
                next >= prev,
                "next_capacity not monotonic: f({}) = {prev} > f({cap}) = {next}",
                cap - 1
            );
            if cap >= 64 {
                let step = 1usize << (next.ilog2() - if next < 1024 { 1 } else { 2 });
                assert_eq!(
                    next & (step - 1),
                    0,
                    "next_capacity({cap}) = {next} is off-grid (step {step})"
                );
            }
            prev = next;
        }
    }

    #[test]
    fn reserve_edge_cases_and_large_entries() {
        let mut slab: LinkedSlab<u64> = LinkedSlab::with_capacity(0);
        slab.reserve(0);
        assert_eq!(slab.entries.capacity(), 0);

        // Partial occupancy (0 < len < cap) with required < next_capacity(cap) grows to grid.
        slab.reserve(64);
        for i in 0..40u64 {
            slab.insert(i);
        }
        slab.reserve(30); // required = 70 < next_capacity(64) = 96
        assert_eq!(slab.entries.capacity(), 96);

        // Large explicit reserve beyond next_capacity allocates required without doubling.
        slab.reserve(1_484); // required = 1,524
        assert_eq!(slab.entries.capacity(), 1_524);

        // Large entries (> 1024 B) start at capacity 1 and double to 2, matching std::vec::Vec.
        let mut big: LinkedSlab<[u8; 2048]> = LinkedSlab::with_capacity(0);
        big.insert([0u8; 2048]);
        assert_eq!(big.entries.capacity(), 1);
        big.insert([0u8; 2048]);
        assert_eq!(big.entries.capacity(), 2);
    }

    #[test]
    #[should_panic(expected = "capacity overflow")]
    fn reserve_overflow_nonempty_panics() {
        let mut slab: LinkedSlab<u64> = LinkedSlab::with_capacity(0);
        slab.insert(1);
        slab.reserve(usize::MAX);
    }

    #[test]
    #[should_panic(expected = "capacity overflow")]
    fn reserve_overflow_empty_panics() {
        let mut slab: LinkedSlab<u64> = LinkedSlab::with_capacity(0);
        slab.reserve(usize::MAX);
    }
}
