#![no_main]
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use quick_cache::linked_slab::{LinkedSlab, Token};
use std::{collections::BTreeMap, ops::Bound};

#[derive(Debug, Arbitrary)]
enum Op {
    Add { list: u8, key: u8 },
    Remove { list: u8, key: u8 },
    RemoveUnlinked(u8),
    Unlink { list: u8, key: u8 },
    ReUnlink(u8),
    Link { list: u8, key: u8 },
    Mutate { list: u8, key: u8, delta: u8 },
    Reserve(u8),
    CheckIter { skip: u8 },
    Drain { take: Option<u8> },
}

#[derive(Debug, Arbitrary)]
struct Input {
    initial_capacity: u8,
    key_space: u8,
    ops: Vec<Op>,
}

fn next_in_ring(model: &BTreeMap<u8, (Token, u16)>, k: u8) -> Option<Token> {
    model
        .range((Bound::Excluded(k), Bound::Unbounded))
        .next()
        .or_else(|| model.iter().next())
        .map(|(_, &(t, _))| t)
}

fn live_by_token(
    models: &[BTreeMap<u8, (Token, u16)>; 3],
    unlinked: &BTreeMap<u8, (Token, u16)>,
) -> BTreeMap<Token, (u8, u16)> {
    models
        .iter()
        .flat_map(|m| m.iter())
        .chain(unlinked.iter())
        .map(|(&k, &(token, val))| (token, (k, val)))
        .collect()
}

fuzz_target!(|input: Input| {
    let key_mod = (input.key_space % 64) + 1;
    // Each BTreeMap holds key -> (token, value) for one independent circular list.
    // The key sort order is the circular list order in the slab.
    let mut slab = LinkedSlab::<(u8, u16)>::with_capacity(input.initial_capacity as usize);
    let mut models: [BTreeMap<u8, (Token, u16)>; 3] = Default::default();
    let mut unlinked: BTreeMap<u8, (Token, u16)> = BTreeMap::new();
    let mut removed_tokens: Vec<Token> = Vec::new();

    for op in input.ops {
        match op {
            Op::Add { list, key } => {
                let model = &mut models[(list % 3) as usize];
                let k = key % key_mod;
                if model.contains_key(&k) {
                    continue;
                }
                let expected_token = slab.next_free();
                let val = (k, k as u16);
                let new_token = slab.insert(val);
                assert_eq!(new_token, expected_token);
                removed_tokens.retain(|&t| t != new_token);

                let target_head = next_in_ring(model, k);
                let linked_next = slab.link(new_token, target_head);
                assert_eq!(linked_next, target_head.unwrap_or(new_token));
                model.insert(k, (new_token, val.1));
            }
            Op::Remove { list, key } => {
                let model = &mut models[(list % 3) as usize];
                let k = key % key_mod;
                let Some((token, expected_val)) = model.remove(&k) else {
                    continue;
                };
                let ((rk, rv), next_token) = slab.remove(token).unwrap();
                assert_eq!((rk, rv), (k, expected_val));
                assert!(slab.get(token).is_none());
                assert!(slab.get_mut(token).is_none());
                assert_eq!(next_token, next_in_ring(model, k));
                removed_tokens.push(token);
            }
            Op::RemoveUnlinked(key) => {
                let k = key % key_mod;
                let Some((token, expected_val)) = unlinked.remove(&k) else {
                    continue;
                };
                let ((rk, rv), next_token) = slab.remove(token).unwrap();
                assert_eq!((rk, rv), (k, expected_val));
                assert_eq!(next_token, None);
                assert!(slab.get(token).is_none());
                assert!(slab.get_mut(token).is_none());
                removed_tokens.push(token);
            }
            Op::Unlink { list, key } => {
                let k = key % key_mod;
                if unlinked.contains_key(&k) {
                    continue;
                }
                let model = &mut models[(list % 3) as usize];
                let Some((token, val)) = model.remove(&k) else {
                    continue;
                };
                let next_token = slab.unlink(token);
                assert_eq!(next_token, next_in_ring(model, k));
                unlinked.insert(k, (token, val));
            }
            Op::ReUnlink(key) => {
                let k = key % key_mod;
                if let Some(&(token, _)) = unlinked.get(&k) {
                    assert_eq!(slab.unlink(token), None);
                }
            }
            Op::Link { list, key } => {
                let k = key % key_mod;
                let model = &mut models[(list % 3) as usize];
                if model.contains_key(&k) {
                    continue;
                }
                let Some((token, val)) = unlinked.remove(&k) else {
                    continue;
                };
                let target_head = next_in_ring(model, k);
                let linked_next = slab.link(token, target_head);
                assert_eq!(linked_next, target_head.unwrap_or(token));
                model.insert(k, (token, val));
            }
            Op::Mutate { list, key, delta } => {
                let model = &mut models[(list % 3) as usize];
                let k = key % key_mod;
                let Some(&(token, old_val)) = model.get(&k) else {
                    continue;
                };
                let expected_next = next_in_ring(model, k).unwrap_or(token);
                let v1 = old_val.wrapping_add(delta as u16);
                let (entry, next) = slab.get_mut(token).unwrap();
                assert_eq!((*entry, next), ((k, old_val), expected_next));
                entry.1 = v1;

                let (checked, next) = unsafe { slab.get_unchecked(token) };
                assert_eq!((*checked, next), ((k, v1), expected_next));

                let v2 = v1.wrapping_add(1);
                let (checked_mut, next) = unsafe { slab.get_mut_unchecked(token) };
                assert_eq!((*checked_mut, next), ((k, v1), expected_next));
                checked_mut.1 = v2;

                assert_eq!(slab.get(token), Some((&(k, v2), expected_next)));
                model.get_mut(&k).unwrap().1 = v2;
            }
            Op::Reserve(additional) => {
                slab.reserve(additional as usize);
            }
            Op::CheckIter { skip } => {
                slab.validate();
                let all_live = live_by_token(&models, &unlinked);
                assert_eq!(slab.len(), all_live.len());
                assert!(slab.iter().eq(all_live.values()));
                assert!(slab
                    .iter_from(None)
                    .eq(all_live.iter().map(|(&t, v)| (t, v))));

                let cont = Token::new((skip as u32).saturating_add(1)).unwrap();
                assert!(slab.iter_from(Some(cont)).eq(all_live
                    .range((Bound::Excluded(cont), Bound::Unbounded))
                    .map(|(&t, v)| (t, v))));
            }
            Op::Drain { take } => {
                slab.validate();
                let all_live = live_by_token(&models, &unlinked);
                let limit = take.map_or(usize::MAX, usize::from);
                assert!(slab
                    .drain()
                    .take(limit)
                    .eq(all_live.values().copied().take(limit)));
                for m in &mut models {
                    m.clear();
                }
                unlinked.clear();
                removed_tokens.clear();
                assert_eq!(slab.len(), 0);
                assert_eq!(slab.memory_used(), 0);
                assert_eq!(slab.next_free(), Token::new(1).unwrap());
                slab.validate();
            }
        }
    }

    slab.validate();
    assert!(slab.get(Token::MAX).is_none());
    assert!(slab.get_mut(Token::MAX).is_none());
    for &t in &removed_tokens {
        assert!(slab.get(t).is_none());
        assert!(slab.get_mut(t).is_none());
    }
    for model in &models {
        if model.is_empty() {
            continue;
        }
        let first_token = model.values().next().unwrap().0;
        let mut token = first_token;
        for (&k, &(expected_token, expected_val)) in model {
            assert_eq!(token, expected_token);
            let (&(rk, rv), next) = slab.get(token).unwrap();
            assert_eq!((rk, rv), (k, expected_val));
            token = next;
        }
        assert_eq!(token, first_token);
    }
    for (&k, &(token, expected_val)) in &unlinked {
        let (&(rk, rv), next) = slab.get(token).unwrap();
        assert_eq!((rk, rv), (k, expected_val));
        assert_eq!(next, token);
    }
    let total_live = unlinked.len() + models.iter().map(|m| m.len()).sum::<usize>();
    assert_eq!(slab.len(), total_live);
    if total_live > 0 {
        assert!(slab.memory_used() > 0);
    }
});
