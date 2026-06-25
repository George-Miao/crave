//! Arena-based probabilistic skip list.
//!
//! Provides O(log n) insert, lookup, and ordered iteration over key-value
//! pairs. Uses interior mutability (`RefCell` / `Cell`) so that insertions can
//! be performed through a shared reference, which is convenient for the
//! MemTable use-case.

use std::{
    borrow::Borrow,
    cell::{Cell, Ref, RefCell},
};

/// Maximum height of the skip list.
const MAX_HEIGHT: usize = 12;

/// Sentinel value representing "no next node" in the arena.
const NONE: usize = usize::MAX;

/// A probabilistic skip list backed by an arena (`Vec<Node>`).
///
/// Provides O(log n) insert, lookup, and ordered iteration.
/// Uses interior mutability (`RefCell`) for the arena to allow `insert(&self)`.
///
/// The skip list is generic over key and value types. Keys must implement
/// `Ord`.
pub(crate) struct SkipList<K: Ord, V> {
    /// Arena owning all nodes. Index 0 is the head sentinel.
    arena: RefCell<Vec<Node<K, V>>>,
    /// Number of entries (excludes the head sentinel).
    len: Cell<usize>,
    /// Current maximum height of any node in the list.
    current_height: Cell<usize>,
    /// Xorshift64 PRNG state for random height generation.
    rng: Cell<u64>,
}

/// A node in the skip list arena.
struct Node<K, V> {
    /// The key stored in this node. `None` for the head sentinel.
    key: Option<K>,
    /// The value stored in this node. `None` for the head sentinel.
    value: Option<V>,
    /// Forward pointers per level — indices into the arena.
    /// `next[i]` is the next node at level `i`. `NONE` means end of list.
    next: Vec<usize>,
}

/// An iterator over skip list entries in sorted order.
///
/// Holds a `Ref` guard on the arena so that references into it remain valid.
/// Because of lifetime constraints with `RefCell`, this does **not** implement
/// the standard `Iterator` trait. Use [`SkipListIter::next_entry`] instead.
pub(crate) struct SkipListIter<'a, K, V> {
    /// Borrow guard keeping the arena immutably borrowed.
    guard: Ref<'a, Vec<Node<K, V>>>,
    /// Index of the current node (at level 0).
    current: usize,
}

impl<K: Ord, V> SkipList<K, V> {
    /// Creates a new, empty skip list.
    pub(crate) fn new() -> Self {
        let head = Node {
            key: None,
            value: None,
            next: vec![NONE; MAX_HEIGHT],
        };
        Self {
            arena: RefCell::new(vec![head]),
            len: Cell::new(0),
            current_height: Cell::new(1),
            rng: Cell::new(0xDEAD_BEEF_CAFE_BABE),
        }
    }

    /// Returns the number of entries in the skip list.
    pub(crate) fn len(&self) -> usize {
        self.len.get()
    }

    /// Returns `true` if the skip list contains no entries.
    pub(crate) fn is_empty(&self) -> bool {
        self.len.get() == 0
    }

    /// Inserts a key-value pair into the skip list.
    ///
    /// If a node with the same key already exists, its value is overwritten.
    pub(crate) fn insert(&self, key: K, value: V) {
        let mut arena = self.arena.borrow_mut();
        let mut predecessors = [0usize; MAX_HEIGHT];

        // Find predecessors at each level.
        let mut current = 0; // start at head
        for level in (0..self.current_height.get()).rev() {
            loop {
                let next = arena[current].next[level];
                if next == NONE {
                    break;
                }
                // Safety of indexing: next came from a valid arena push.
                if let Some(ref next_key) = arena[next].key {
                    if *next_key < key {
                        current = next;
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
            predecessors[level] = current;
        }

        // Check if the next node at level 0 has the same key (duplicate).
        let next_at_zero = arena[predecessors[0]].next[0];
        if next_at_zero != NONE
            && let Some(ref existing_key) = arena[next_at_zero].key
            && *existing_key == key
        {
            // Overwrite value.
            arena[next_at_zero].value = Some(value);
            return;
        }

        // Generate random height for the new node.
        let height = self.random_height();

        // If the new node is taller than the current height, update predecessors
        // for the new levels (they point to head).
        if height > self.current_height.get() {
            for pred in predecessors
                .iter_mut()
                .take(height)
                .skip(self.current_height.get())
            {
                *pred = 0; // head
            }
            self.current_height.set(height);
        }

        // Allocate the new node in the arena.
        let new_index = arena.len();
        let mut new_next = Vec::with_capacity(height);
        for level in 0..height {
            new_next.push(arena[predecessors[level]].next[level]);
        }
        arena.push(Node {
            key: Some(key),
            value: Some(value),
            next: new_next,
        });

        // Update predecessors to point to the new node.
        for level in 0..height {
            arena[predecessors[level]].next[level] = new_index;
        }

        self.len.set(self.len.get() + 1);
    }

    /// Finds the first entry with a key greater than or equal to the given key.
    ///
    /// Returns cloned key-value pair, or `None` if no such entry exists.
    pub(crate) fn find_ge<Q>(&self, key: &Q) -> Option<(K, V)>
    where
        K: Borrow<Q> + Clone,
        Q: Ord + ?Sized,
        V: Clone,
    {
        let arena = self.arena.borrow();
        let mut current = 0;

        for level in (0..self.current_height.get()).rev() {
            loop {
                let next = arena[current].next[level];
                if next == NONE {
                    break;
                }
                if let Some(ref next_key) = arena[next].key {
                    if next_key.borrow() < key {
                        current = next;
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
        }

        // The node at level 0 after `current` is the first node >= key.
        let candidate = arena[current].next[0];
        if candidate == NONE {
            return None;
        }
        let node = &arena[candidate];
        Some((node.key.clone()?, node.value.clone()?))
    }

    /// Looks up the value associated with the given key.
    ///
    /// Returns a cloned value if the key exists, or `None` otherwise.
    #[allow(dead_code)]
    pub(crate) fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
        V: Clone,
    {
        let arena = self.arena.borrow();
        let mut current = 0;

        for level in (0..self.current_height.get()).rev() {
            loop {
                let next = arena[current].next[level];
                if next == NONE {
                    break;
                }
                if let Some(ref next_key) = arena[next].key {
                    match next_key.borrow().cmp(key) {
                        std::cmp::Ordering::Less => current = next,
                        std::cmp::Ordering::Equal => {
                            return arena[next].value.clone();
                        }
                        std::cmp::Ordering::Greater => break,
                    }
                } else {
                    break;
                }
            }
        }

        None
    }

    /// Collects all entries in sorted order into a `Vec`.
    ///
    /// Useful for flushing the skip list contents to an SSTable.
    #[allow(dead_code)]
    pub(crate) fn collect_entries(&self) -> Vec<(K, V)>
    where
        K: Clone,
        V: Clone,
    {
        let arena = self.arena.borrow();
        let mut entries = Vec::with_capacity(self.len.get());
        let mut current = arena[0].next[0];
        while current != NONE {
            let node = &arena[current];
            if let (Some(k), Some(v)) = (&node.key, &node.value) {
                entries.push((k.clone(), v.clone()));
            }
            current = node.next[0];
        }
        entries
    }

    /// Returns an iterator over the skip list entries in sorted order.
    ///
    /// The iterator holds a borrow on the internal arena. Use
    /// [`SkipListIter::next_entry`] to advance.
    pub(crate) fn iter(&self) -> SkipListIter<'_, K, V> {
        let guard = self.arena.borrow();
        let current = guard[0].next[0];
        SkipListIter { guard, current }
    }

    /// Generates a random height using geometric distribution (p=0.5).
    fn random_height(&self) -> usize {
        let mut rng = self.rng.get();
        let mut height = 1;
        while height < MAX_HEIGHT {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            if rng & 1 == 0 {
                height += 1;
            } else {
                break;
            }
        }
        self.rng.set(rng);
        height
    }
}

impl<'a, K: Ord, V> SkipListIter<'a, K, V> {
    /// Advances the iterator and returns a reference to the next key-value
    /// pair.
    ///
    /// Returns `None` when the iteration is complete.
    pub(crate) fn next_entry(&mut self) -> Option<(&K, &V)> {
        if self.current == NONE {
            return None;
        }
        let node = &self.guard[self.current];
        let result = match (&node.key, &node.value) {
            (Some(k), Some(v)) => Some((k, v)),
            _ => None,
        };
        self.current = node.next[0];
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_get_single_entry() {
        let sl = SkipList::new();
        sl.insert(42, "hello");
        assert_eq!(sl.get(&42), Some("hello"));
    }

    #[test]
    fn insert_multiple_entries_verify_ordering() {
        let sl = SkipList::new();
        sl.insert(5, "five");
        sl.insert(1, "one");
        sl.insert(3, "three");
        sl.insert(9, "nine");
        sl.insert(7, "seven");

        let entries = sl.collect_entries();
        let keys: Vec<_> = entries.iter().map(|(k, _)| *k).collect();
        assert_eq!(keys, vec![1, 3, 5, 7, 9]);
    }

    #[test]
    fn insert_duplicate_key_overwrites_value() {
        let sl = SkipList::new();
        sl.insert(1, "first");
        sl.insert(1, "second");
        assert_eq!(sl.get(&1), Some("second"));
        assert_eq!(sl.len(), 1);
    }

    #[test]
    fn get_nonexistent_key_returns_none() {
        let sl = SkipList::<i32, &str>::new();
        sl.insert(1, "one");
        assert_eq!(sl.get(&99), None);
    }

    #[test]
    fn iterator_yields_entries_in_sorted_order() {
        let sl = SkipList::new();
        sl.insert(10, "ten");
        sl.insert(2, "two");
        sl.insert(7, "seven");
        sl.insert(4, "four");

        let mut iter = sl.iter();
        assert_eq!(iter.next_entry(), Some((&2, &"two")));
        assert_eq!(iter.next_entry(), Some((&4, &"four")));
        assert_eq!(iter.next_entry(), Some((&7, &"seven")));
        assert_eq!(iter.next_entry(), Some((&10, &"ten")));
        assert_eq!(iter.next_entry(), None);
    }

    #[test]
    fn random_height_distribution_is_reasonable() {
        let sl = SkipList::new();
        for i in 0..1000 {
            sl.insert(i, i);
        }
        // With p=0.5, approximately half the nodes should have height > 1.
        // Check that not all nodes ended up at height 1 by verifying current_height >
        // 1.
        assert!(
            sl.current_height.get() > 1,
            "Expected current_height > 1 for 1000 inserts, got {}",
            sl.current_height.get()
        );
    }

    #[test]
    fn empty_skiplist() {
        let sl = SkipList::<i32, i32>::new();
        assert_eq!(sl.len(), 0);
        assert!(sl.is_empty());
        let entries = sl.collect_entries();
        assert!(entries.is_empty());
        let mut iter = sl.iter();
        assert_eq!(iter.next_entry(), None);
    }

    #[test]
    fn find_ge_exact_match() {
        let sl = SkipList::new();
        sl.insert(1, "one");
        sl.insert(3, "three");
        sl.insert(5, "five");

        assert_eq!(sl.find_ge(&3), Some((3, "three")));
    }

    #[test]
    fn find_ge_returns_next_larger() {
        let sl = SkipList::new();
        sl.insert(1, "one");
        sl.insert(3, "three");
        sl.insert(5, "five");

        assert_eq!(sl.find_ge(&2), Some((3, "three")));
    }

    #[test]
    fn find_ge_past_end_returns_none() {
        let sl = SkipList::new();
        sl.insert(1, "one");
        sl.insert(3, "three");

        assert_eq!(sl.find_ge(&10), None);
    }

    #[test]
    fn string_keys() {
        let sl = SkipList::new();
        sl.insert("banana".to_string(), 2);
        sl.insert("apple".to_string(), 1);
        sl.insert("cherry".to_string(), 3);

        assert_eq!(sl.get(&"apple".to_string()), Some(1));
        let entries = sl.collect_entries();
        let keys: Vec<_> = entries.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, vec!["apple", "banana", "cherry"]);
    }
}
