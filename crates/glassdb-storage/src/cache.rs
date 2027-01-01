//! A thread-safe, byte-weighted cache that evicts entries in an order near
//! least-recently-used. Ported from the Go `internal/cache` package.
//!
//! The cache is partitioned into independent shards, each with its own lock and
//! byte budget, to reduce lock contention on this hot DB-level structure.
//!
//! A hit changes no order: it takes the shared lock of its shard and sets the
//! access bit of its entry. So the readers of a hot path, such as the root of a
//! tree, do not wait for each other. The entries are in insertion order, and
//! eviction gives a second chance to each entry with its access bit set: it
//! clears the bit and moves the entry to the back (the CLOCK algorithm).
//!
//! A path has its latest state and any number of earlier versions. Each is an
//! entry of its own in one eviction order. A replaced state that nothing read
//! after its replacement gets no second chance.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::ControlFlow;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use foldhash::fast::FixedState;
use glassdb_concurr::shard::{self, Sharded};
use hashlink::LinkedHashMap;
use hashlink::linked_hash_map::RawEntryMut;

/// Implemented by cached values to report their size in bytes.
pub trait Weighable {
    fn size(&self) -> usize;
}

/// The entry of a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Slot {
    /// The latest known state of the path.
    Latest,
    /// An earlier version, with a number that is unique in its shard.
    Earlier(u64),
}

/// How a version of a path left the cache for capacity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictedVersion {
    Latest,
    /// An earlier version, and whether it was read after its replacement.
    Earlier {
        was_read: bool,
    },
}

/// Hashes the paths to their shards. The seed is fixed, so that the shard of
/// a path, and so the entries that a shard evicts, do not change between
/// runs. It differs from the seed of the entry maps, which hash the same paths.
const SHARD_HASHER: FixedState = FixedState::with_seed(0x5eed_5ba2_d000_0001);

/// Hashes the keys of the entry map of each shard. The eviction order does not
/// depend on it.
const MAP_HASHER: FixedState = FixedState::with_seed(0x5eed_5ba2_d000_0002);

/// Returns the hash that selects the shard of `path`.
fn shard_hash<Q: Hash + ?Sized>(path: &Q) -> u64 {
    SHARD_HASHER.hash_one(path)
}

/// Returns the index of the shard of `path` in a cache of `shards` shards, for
/// tests and benchmarks that put their paths in one shard.
pub fn shard_index<Q: Hash + ?Sized>(path: &Q, shards: usize) -> usize {
    shard::index_for_hash(shard_hash(path), shards)
}

/// The key of one entry. A lookup can hash a
/// borrowed path and compare it without an allocation.
#[derive(PartialEq, Eq)]
struct Key<K> {
    slot: Slot,
    path: K,
}

impl<K: Hash> Hash for Key<K> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_key(self.slot, &self.path, state);
    }
}

/// Hashes the key of an entry. The number of an earlier version is enough to find
/// it, and a search over the versions of a path then does not hash the path for
/// each one.
fn hash_key<Q: Hash + ?Sized, H: Hasher>(slot: Slot, path: &Q, state: &mut H) {
    match slot {
        Slot::Latest => path.hash(state),
        Slot::Earlier(version) => version.hash(state),
    }
}

impl<K> Key<K> {
    fn is<Q>(&self, slot: Slot, path: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.slot == slot && self.path.borrow() == path
    }
}

/// An entry that the cache evicted for capacity.
type Evicted<K, V> = (EvictedVersion, K, V);

/// A value and whether it was used after the eviction last passed it.
struct Entry<V> {
    value: V,
    accessed: AtomicBool,
    /// Whether the eviction ever found the access bit set.
    was_read: bool,
}

impl<V> Entry<V> {
    /// A new value counts as used, as in least-recently-used order, so that
    /// the eviction that makes room for it does not remove it first.
    fn new(value: V) -> Self {
        Self {
            value,
            accessed: AtomicBool::new(true),
            was_read: false,
        }
    }

    /// An earlier version, which counts as used only after a read.
    fn earlier(value: V) -> Self {
        Self {
            value,
            accessed: AtomicBool::new(false),
            was_read: false,
        }
    }

    /// Sets the access bit. It writes only a clear bit, so that the hits of a
    /// hot entry do not write to its memory.
    fn mark(&self) {
        if !self.accessed.load(Relaxed) {
            self.accessed.store(true, Relaxed);
        }
    }
}

struct Inner<K, V> {
    max_size: usize,
    curr_size: usize,
    /// Entries in eviction order: the front is the next to evict unless its
    /// access bit is set, and the back is the newest. The linked list gives
    /// O(1) second chances and evictions, and eviction follows that list order
    /// (not the hash buckets), so behavior is independent of the hasher.
    map: LinkedHashMap<Key<K>, Entry<V>, FixedState>,
    /// The numbers of the earlier versions of each path, the newest first.
    earlier: HashMap<K, VecDeque<u64>, FixedState>,
    next_version: u64,
}

struct WeightReplacement {
    size: usize,
    overflowed: bool,
}

fn replace_weight(curr_size: usize, old_size: usize, new_size: usize) -> WeightReplacement {
    let remaining = curr_size
        .checked_sub(old_size)
        .expect("cache weight removal exceeds the accounted size");
    match remaining.checked_add(new_size) {
        Some(size) => WeightReplacement {
            size,
            overflowed: false,
        },
        None => WeightReplacement {
            size: usize::MAX,
            overflowed: true,
        },
    }
}

impl<K: Hash + Eq + Clone, V: Weighable + Clone> Inner<K, V> {
    fn hash<Q>(&self, slot: Slot, path: &Q) -> u64
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let mut state = self.map.hasher().build_hasher();
        hash_key(slot, path, &mut state);
        state.finish()
    }

    fn peek<Q>(&self, slot: Slot, path: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(slot, path);
        self.map
            .raw_entry()
            .from_hash(hash, |key| key.is(slot, path))
            .map(|(_, entry)| &entry.value)
    }

    /// Returns the value of a slot, and sets its access bit.
    fn hit<Q>(&self, slot: Slot, path: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(slot, path);
        let (_, entry) = self
            .map
            .raw_entry()
            .from_hash(hash, |key| key.is(slot, path))?;
        entry.mark();
        Some(&entry.value)
    }

    fn delete_entry<Q>(&mut self, slot: Slot, path: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(slot, path);
        if let RawEntryMut::Occupied(entry) = self
            .map
            .raw_entry_mut()
            .from_hash(hash, |key| key.is(slot, path))
        {
            let old = entry.remove();
            self.curr_size = replace_weight(self.curr_size, old.value.size(), 0).size;
        }
    }

    /// Stores `new` in a slot, or removes the slot when `new` is `None` or
    /// does not fit the budget. Returns whether the total weight overflowed.
    /// The caller evicts for capacity after it stores every slot.
    fn put<Q>(
        &mut self,
        slot: Slot,
        path: &Q,
        old_size: usize,
        new: Option<V>,
        evicted: &mut Vec<Evicted<K, V>>,
    ) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
    {
        let Some(new) = new else {
            // Remove an existing entry, or leave an absent one absent.
            self.delete_entry(slot, path);
            return false;
        };
        let new_size = new.size();
        if self.max_size == 0 || new_size > self.max_size {
            // Keeping an old value here could hide a completed mutation.
            self.delete_entry(slot, path);
            evicted.push((EvictedVersion::Latest, path.to_owned(), new));
            return false;
        }
        let replacement = replace_weight(self.curr_size, old_size, new_size);
        self.curr_size = replacement.size;
        // `insert` appends at the back (the newest) and, for an existing key,
        // moves it there while replacing the value.
        self.map.insert(
            Key {
                slot,
                path: path.to_owned(),
            },
            Entry::new(new),
        );
        replacement.overflowed
    }

    /// Adds `value` as an earlier version of `path`. `compare` orders another
    /// version against it, and an equal one means that the cache has it already.
    /// Returns whether the total weight overflowed.
    fn add_earlier(&mut self, path: K, value: V, compare: impl Fn(&V) -> Ordering) -> bool {
        if value.size() > self.max_size {
            return false;
        }
        let mut index = 0;
        for version in self.earlier.get(&path).into_iter().flatten() {
            match self.peek(Slot::Earlier(*version), &path).map(&compare) {
                Some(Ordering::Greater) => index += 1,
                Some(Ordering::Equal) => return false,
                Some(Ordering::Less) | None => break,
            }
        }
        self.insert_earlier(path, value, index)
    }

    /// Adds `value`, which was the latest state of `path` until now, to its
    /// earlier versions. Returns whether the total weight overflowed.
    fn supersede(&mut self, path: K, value: V) -> bool {
        self.insert_earlier(path, value, 0)
    }

    fn insert_earlier(&mut self, path: K, value: V, index: usize) -> bool {
        let version = self.next_version;
        self.next_version += 1;
        self.earlier
            .entry(path.clone())
            .or_default()
            .insert(index, version);
        let replacement = replace_weight(self.curr_size, 0, value.size());
        self.curr_size = replacement.size;
        let key = Key {
            slot: Slot::Earlier(version),
            path,
        };
        self.map.insert(key, Entry::earlier(value));
        replacement.overflowed
    }

    fn forget_version(&mut self, path: &K, version: u64) {
        let Some(versions) = self.earlier.get_mut(path) else {
            return;
        };
        // The oldest version usually goes first.
        if let Some(index) = versions.iter().rposition(|other| *other == version) {
            versions.remove(index);
        }
        if versions.is_empty() {
            self.earlier.remove(path);
        }
    }

    fn recompute_weight(&mut self) -> bool {
        let mut curr_size = 0;
        let mut overflowed = false;
        for entry in self.map.values() {
            let replacement = replace_weight(curr_size, 0, entry.value.size());
            curr_size = replacement.size;
            overflowed = replacement.overflowed;
            if overflowed {
                break;
            }
        }
        self.curr_size = curr_size;
        overflowed
    }

    fn remove_oldest(&mut self, mut overflowed: bool, evicted: &mut Vec<Evicted<K, V>>) {
        while overflowed || self.curr_size > self.max_size {
            let Some((key, mut entry)) = self.map.pop_front() else {
                return;
            };
            if *entry.accessed.get_mut() {
                // A second chance. The bit is clear when the eviction comes
                // back to the entry, so the loop ends.
                *entry.accessed.get_mut() = false;
                entry.was_read = true;
                self.map.insert(key, entry);
                continue;
            }
            let v = entry.value;
            if overflowed {
                // A saturated total is not exact, so subtracting an eviction
                // could make the cache appear smaller than its survivors.
                overflowed = self.recompute_weight();
            } else {
                let replacement = replace_weight(self.curr_size, v.size(), 0);
                self.curr_size = replacement.size;
                overflowed = replacement.overflowed;
            }
            let version = match key.slot {
                Slot::Latest => EvictedVersion::Latest,
                Slot::Earlier(version) => {
                    self.forget_version(&key.path, version);
                    EvictedVersion::Earlier {
                        was_read: entry.was_read,
                    }
                }
            };
            evicted.push((version, key.path, v));
        }
    }
}

/// One independent partition of the cache, holding its own lock, entries map,
/// eviction order, and byte budget. A hit takes the lock shared, and a change
/// takes it exclusive.
pub struct CacheShard<K, V> {
    inner: RwLock<Inner<K, V>>,
}

impl<K: Hash + Eq + Clone, V: Weighable + Clone> CacheShard<K, V> {
    /// Creates a cache shard with the given maximum size in bytes.
    pub fn new(max_size: usize) -> Self {
        CacheShard {
            inner: RwLock::new(Inner {
                max_size,
                curr_size: 0,
                map: LinkedHashMap::with_hasher(MAP_HASHER),
                earlier: HashMap::with_hasher(MAP_HASHER),
                next_version: 0,
            }),
        }
    }

    fn get<Q>(&self, path: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.read().unwrap().hit(Slot::Latest, path).cloned()
    }

    fn find_earlier<Q, R>(
        &self,
        path: &Q,
        mut f: impl FnMut(&V) -> ControlFlow<Option<R>>,
    ) -> Option<R>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let inner = self.inner.read().unwrap();
        for version in inner.earlier.get(path)? {
            let slot = Slot::Earlier(*version);
            if let ControlFlow::Break(found) = f(inner.peek(slot, path)?) {
                if found.is_some() {
                    inner.hit(slot, path);
                }
                return found;
            }
        }
        None
    }

    /// Updates the latest state of `path` and returns the entries that the
    /// update evicted for capacity, including a new value that does not fit.
    fn update_evicting<Q, F, R>(&self, path: &Q, f: F) -> (R, Vec<Evicted<K, V>>)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        F: FnOnce(Option<V>) -> (Option<V>, Option<V>, R),
    {
        let mut inner = self.inner.write().unwrap();
        let mut evicted = Vec::new();
        let old = inner.peek(Slot::Latest, path).cloned();
        let old_size = old.as_ref().map_or(0, Weighable::size);
        let (new, superseded, result) = f(old);
        let mut overflowed = inner.put(Slot::Latest, path, old_size, new, &mut evicted);
        if let Some(superseded) = superseded {
            overflowed |= inner.supersede(path.to_owned(), superseded);
        }
        if overflowed {
            overflowed = inner.recompute_weight();
        }
        inner.remove_oldest(overflowed, &mut evicted);
        (result, evicted)
    }

    fn add_earlier(
        &self,
        path: K,
        value: V,
        compare: impl Fn(&V) -> Ordering,
    ) -> Vec<Evicted<K, V>> {
        let mut inner = self.inner.write().unwrap();
        let mut evicted = Vec::new();
        let overflowed = inner.add_earlier(path, value, compare);
        inner.remove_oldest(overflowed, &mut evicted);
        evicted
    }

    fn delete<Q>(&self, path: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.write().unwrap().delete_entry(Slot::Latest, path);
    }

    fn size(&self) -> usize {
        self.inner.read().unwrap().curr_size
    }

    fn entries(&self) -> Vec<(K, V)> {
        let inner = self.inner.read().unwrap();
        inner
            .map
            .iter()
            .filter(|(key, _)| key.slot == Slot::Latest)
            .map(|(key, entry)| (key.path.clone(), entry.value.clone()))
            .collect()
    }
}

/// Receives each entry that the cache evicts for capacity. The cache calls it
/// after it releases the shard lock.
pub type EvictionHook<K, V> = Box<dyn Fn(EvictedVersion, &K, V) + Send + Sync>;

/// A thread-safe cache that evicts entries in an order near least-recently-used
/// (see the module) once the total size exceeds the configured maximum. It is partitioned into
/// independent shards, each with its own lock and byte budget. The entries are
/// keyed by paths of type `K`, and a lookup can use any borrowed form of `K`.
pub struct Cache<K, V> {
    sh: Sharded<CacheShard<K, V>>,
    on_evict: Option<EvictionHook<K, V>>,
}

impl<K: Hash + Eq + Clone, V: Weighable + Clone> Cache<K, V> {
    /// Creates a cache with the given maximum size in bytes. The budget is split
    /// evenly across shards to reduce lock contention. Zero disables retention.
    pub fn new(max_size: usize) -> Self {
        Self::build(max_size, None)
    }

    /// Creates a cache like [`Self::new`] that passes each entry it evicts for
    /// capacity to `on_evict`. A new value that does not fit its shard's
    /// budget counts as evicted. Explicit removals and replacements do not.
    pub fn with_eviction(max_size: usize, on_evict: EvictionHook<K, V>) -> Self {
        Self::build(max_size, Some(on_evict))
    }

    fn build(max_size: usize, on_evict: Option<EvictionHook<K, V>>) -> Self {
        let per = max_size / shard::count();
        Cache {
            sh: Sharded::new(move |_| CacheShard::new(per)),
            on_evict,
        }
    }

    /// The shard of all versions of `path`.
    fn shard<Q>(&self, path: &Q) -> &CacheShard<K, V>
    where
        K: Borrow<Q>,
        Q: Hash + ?Sized,
    {
        self.sh.for_hash(shard_hash(path))
    }

    /// Returns the latest state of `path`, and marks it as used.
    pub fn get<Q>(&self, path: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.shard(path).get(path)
    }

    /// Calls `f` for each earlier version of `path`, the newest first, until it
    /// breaks. Marks the version as used if `f` breaks with a result.
    pub(crate) fn find_earlier<Q, R>(
        &self,
        path: &Q,
        f: impl FnMut(&V) -> ControlFlow<Option<R>>,
    ) -> Option<R>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.shard(path).find_earlier(path, f)
    }

    /// Adds an earlier version of `path`. `compare` orders another version
    /// against it, and an equal one means that the cache has it already.
    pub(crate) fn add_earlier(&self, path: K, value: V, compare: impl Fn(&V) -> Ordering) {
        let evicted = self.shard(&path).add_earlier(path, value, compare);
        self.evicted(evicted);
    }

    /// Updates the latest state of `path` while holding the lock. The closure
    /// receives the old value (or `None`) and returns the new value, or `None`
    /// to remove the entry. A new value that exceeds its shard's budget also
    /// removes the entry.
    pub fn update<Q, F>(&self, path: &Q, f: F)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        F: FnOnce(Option<V>) -> Option<V>,
    {
        self.update_with_result(path, |old| (f(old), None, ()));
    }

    /// Removes the latest state of `path`.
    pub fn delete<Q>(&self, path: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.shard(path).delete(path);
    }

    /// Returns the current total size of the cache in bytes across all shards.
    pub fn size(&self) -> usize {
        let mut total = 0;
        self.sh.each(|s| total += s.size());
        total
    }

    /// Returns a copy of every latest state. Each shard is copied under its own lock,
    /// so the result is not one atomic snapshot of the whole cache.
    pub fn entries(&self) -> Vec<(K, V)> {
        let mut entries = Vec::new();
        self.sh.each(|s| entries.extend(s.entries()));
        entries
    }

    /// Atomically updates the latest state of `path`. The closure receives the
    /// old value. It returns the new one, the old one if it becomes an earlier
    /// version, and an auxiliary result.
    pub(crate) fn update_with_result<Q, F, R>(&self, path: &Q, f: F) -> R
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        F: FnOnce(Option<V>) -> (Option<V>, Option<V>, R),
    {
        let (result, evicted) = self.shard(path).update_evicting(path, f);
        self.evicted(evicted);
        result
    }

    fn evicted(&self, evicted: Vec<Evicted<K, V>>) {
        if let Some(on_evict) = &self.on_evict {
            for (version, path, value) in evicted {
                on_evict(version, &path, value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shorthands for one-slot updates in the tests.
    trait TestUpdates<V> {
        fn update_with_result<R>(
            &self,
            path: &str,
            f: impl FnOnce(Option<V>) -> (Option<V>, R),
        ) -> R;

        fn update(&self, path: &str, f: impl FnOnce(Option<V>) -> Option<V>) {
            self.update_with_result(path, |old| (f(old), ()));
        }

        fn set(&self, path: &str, val: V) {
            self.update(path, |_| Some(val));
        }
    }

    impl<V: Weighable + Clone> TestUpdates<V> for CacheShard<String, V> {
        fn update_with_result<R>(
            &self,
            path: &str,
            f: impl FnOnce(Option<V>) -> (Option<V>, R),
        ) -> R {
            self.update_evicting(path, |old| {
                let (new, r) = f(old);
                (new, None, r)
            })
            .0
        }
    }

    impl<V: Weighable + Clone> TestUpdates<V> for Cache<String, V> {
        fn update_with_result<R>(
            &self,
            path: &str,
            f: impl FnOnce(Option<V>) -> (Option<V>, R),
        ) -> R {
            Cache::update_with_result(self, path, |old| {
                let (new, r) = f(old);
                (new, None, r)
            })
        }
    }

    #[derive(Clone, PartialEq, Debug)]
    struct TestEntry(String);

    impl Weighable for TestEntry {
        fn size(&self) -> usize {
            self.0.len()
        }
    }

    #[derive(Clone, Copy, PartialEq, Debug)]
    struct WeightedEntry(usize);

    impl Weighable for WeightedEntry {
        fn size(&self) -> usize {
            self.0
        }
    }

    fn e(s: &str) -> TestEntry {
        TestEntry(s.to_string())
    }

    /// Returns a cache whose shard 0 has a budget of `per_shard` bytes. The
    /// behavior tests use only keys from [`k`], so that each one sees a single
    /// eviction order on any host.
    fn one_shard<V: Weighable + Clone>(per_shard: usize) -> Cache<String, V> {
        Cache::new(per_shard * shard::count())
    }

    /// Returns a key in shard 0 that starts with `name`.
    fn k(name: &str) -> String {
        (0..)
            .map(|i| format!("{name}{i}"))
            .find(|key| shard_index(key.as_str(), shard::count()) == 0)
            .unwrap()
    }

    #[test]
    fn get_set() {
        let c = one_shard(100);
        let a = k("a");
        assert_eq!(c.size(), 0);
        c.set(&a, e("foo"));
        assert_eq!(c.get(&a), Some(e("foo")));
        assert_eq!(c.size(), 3);
        c.set(&a, e("barbaz"));
        assert_eq!(c.get(&a), Some(e("barbaz")));
        assert_eq!(c.size(), 6);
    }

    #[test]
    fn delete() {
        let c = one_shard(100);
        let (k1, k2) = (k("k1_"), k("k2_"));
        c.set(&k1, e("k1"));
        c.set(&k2, e("k2"));
        assert_eq!(c.size(), 4);
        c.delete(&k1);
        assert_eq!(c.get(&k1), None);
        assert!(c.get(&k2).is_some());
        assert_eq!(c.size(), 2);
    }

    #[test]
    fn update_existing() {
        let c = one_shard(100);
        let a = k("a");
        c.set(&a, e("foo"));
        assert_eq!(c.size(), 3);
        c.update(&a, |_| Some(e("barbaz")));
        assert_eq!(c.get(&a), Some(e("barbaz")));
        assert_eq!(c.size(), 6);
        c.update(&a, |_| Some(e("x")));
        assert_eq!(c.get(&a), Some(e("x")));
        assert_eq!(c.size(), 1);
    }

    #[test]
    fn update_new() {
        let c = one_shard(100);
        let a = k("a");
        c.update(&a, |old| {
            assert!(old.is_none());
            Some(e("bar"))
        });
        assert_eq!(c.get(&a), Some(e("bar")));
        assert_eq!(c.size(), 3);
    }

    #[test]
    fn update_delete() {
        let c = one_shard(100);
        let a = k("a");
        c.set(&a, e("foo"));
        c.update(&a, |_| None);
        assert_eq!(c.get(&a), None);
        assert_eq!(c.size(), 0);
    }

    #[test]
    fn update_nope() {
        let c: Cache<String, TestEntry> = one_shard(100);
        let a = k("a");
        c.update(&a, |old| {
            assert!(old.is_none());
            None
        });
        assert_eq!(c.get(&a), None);
        assert_eq!(c.size(), 0);
    }

    #[test]
    fn update_with_result_updates_and_returns() {
        let c = one_shard(100);
        let a = k("a");
        c.set(&a, e("before"));

        let previous = c.update_with_result(&a, |old| (Some(e("after")), None, old));

        assert_eq!(previous, Some(e("before")));
        assert_eq!(c.get(&a), Some(e("after")));
    }

    #[test]
    fn evicts_the_oldest_when_no_entry_was_hit() {
        // Budget for two 3-byte entries.
        let c = one_shard(6);
        let (a, b, cc) = (k("a"), k("b"), k("c"));
        c.set(&a, e("aaa"));
        c.set(&b, e("bbb"));
        assert_eq!(c.size(), 6);
        // A new entry counts as used, so the eviction for "c" clears every
        // bit, and then removes the oldest ("a").
        c.set(&cc, e("ccc"));
        assert_eq!(c.get(&a), None);
        assert!(c.get(&b).is_some());
        assert!(c.get(&cc).is_some());
        assert_eq!(c.size(), 6);
    }

    #[test]
    fn a_hit_gives_the_oldest_entry_a_second_chance() {
        // Budget for two 3-byte entries.
        let c = one_shard(6);
        let (a, b, cc, d) = (k("a"), k("b"), k("c"), k("d"));
        c.set(&a, e("aaa"));
        c.set(&b, e("bbb"));
        // The eviction for "c" clears the bits of "b" and "c", and removes
        // "a", the oldest.
        c.set(&cc, e("ccc"));
        assert_eq!(c.size(), 6);
        c.get(&b);
        // "b" is now the oldest, but a hit read it, so "c" goes first.
        c.set(&d, e("ddd"));
        assert_eq!(c.get(&cc), None);
        assert_eq!(c.get(&b), Some(e("bbb")));
        assert_eq!(c.get(&d), Some(e("ddd")));
        assert_eq!(c.size(), 6);
    }

    /// Replaces the latest state of `path`, which becomes an earlier version.
    fn supersede(c: &Cache<String, TestEntry>, path: &str, new: &str) {
        Cache::update_with_result(c, path, |old| (Some(e(new)), old, ()));
    }

    fn earlier(c: &Cache<String, TestEntry>, path: &str) -> Vec<TestEntry> {
        let mut versions = Vec::new();
        c.find_earlier::<_, ()>(path, |v| {
            versions.push(v.clone());
            ControlFlow::Continue(())
        });
        versions
    }

    #[test]
    fn a_replaced_state_stays_as_an_earlier_version() {
        let c = one_shard(100);
        let p = k("p");
        c.set(&p, e("aaa"));
        supersede(&c, &p, "bbbb");
        supersede(&c, &p, "ccccc");
        assert_eq!(earlier(&c, &p), [e("bbbb"), e("aaa")]);
        assert_eq!(c.size(), 12);
        c.delete(&p);
        assert_eq!(earlier(&c, &p), [e("bbbb"), e("aaa")]);
        let compare = |other: &TestEntry| match other.0.as_str() {
            "new" => Ordering::Equal,
            "aaa" => Ordering::Less,
            _ => Ordering::Greater,
        };
        c.add_earlier(p.clone(), e("new"), compare);
        c.add_earlier(p.clone(), e("new"), compare);
        assert_eq!(earlier(&c, &p), [e("bbbb"), e("new"), e("aaa")]);
    }

    #[test]
    fn an_earlier_version_leaves_before_older_entries_unless_it_is_read() {
        for is_read in [false, true] {
            let c = one_shard(9);
            let (p, q, r) = (k("p"), k("q"), k("r"));
            c.set(&p, e("aaa"));
            c.set(&q, e("qqq"));
            supersede(&c, &p, "bbb");
            if is_read {
                c.find_earlier(p.as_str(), |_| ControlFlow::Break(Some(())));
            }
            c.set(&r, e("rrr"));
            assert_eq!(earlier(&c, &p).is_empty(), !is_read);
            assert_eq!(c.get(&q).is_none(), is_read);
        }
    }

    #[test]
    fn rejects_an_entry_larger_than_the_budget() {
        let c = one_shard(2);
        let a = k("a");
        c.set(&a, e("aaaa"));
        assert_eq!(c.get(&a), None);
        assert_eq!(c.size(), 0);
    }

    #[test]
    fn oversized_entry_does_not_evict_other_keys() {
        let c = one_shard(3);
        let (kept, large) = (k("kept"), k("large"));
        c.set(&kept, e("fit"));
        c.set(&large, e("large"));
        assert_eq!(c.get(&kept), Some(e("fit")));
        assert_eq!(c.get(&large), None);
        assert_eq!(c.size(), 3);
    }

    #[test]
    fn oversized_update_removes_old_value_and_returns_its_result() {
        let c = one_shard(3);
        let a = k("a");
        c.set(&a, e("old"));
        let result = c.update_with_result(&a, |_| (Some(e("large")), None, 42));
        assert_eq!(result, 42);
        assert_eq!(c.get(&a), None);
        assert_eq!(c.size(), 0);
        c.set(&a, e("new"));
        assert_eq!(c.get(&a), Some(e("new")));
        assert_eq!(c.size(), 3);
    }

    #[test]
    fn zero_budget_retains_no_entries_even_with_zero_weight() {
        let c = Cache::new(0);
        c.set("a", e(""));
        c.update("b", |_| Some(e("value")));
        assert_eq!(c.get("a"), None);
        assert_eq!(c.get("b"), None);
        assert_eq!(c.size(), 0);
    }

    // The overflow tests drive one shard, because a `Cache` splits its budget
    // across the shards, so a shard of a multi-shard cache cannot have a
    // budget near `usize::MAX`.
    #[test]
    fn accounts_for_usize_max_weight() {
        let c = CacheShard::new(usize::MAX);

        c.set("a", WeightedEntry(usize::MAX));
        assert_eq!(c.get("a"), Some(WeightedEntry(usize::MAX)));
        assert_eq!(c.size(), usize::MAX);

        c.set("a", WeightedEntry(1));
        assert_eq!(c.size(), 1);
        c.delete("a");
        assert_eq!(c.size(), 0);
    }

    #[test]
    fn multi_entry_overflow_recomputes_remaining_weight() {
        let c = CacheShard::new(usize::MAX);
        c.set("oldest", WeightedEntry(usize::MAX - 2));
        c.set("middle", WeightedEntry(1));

        c.set("newest", WeightedEntry(2));

        assert_eq!(c.get("oldest"), None);
        assert_eq!(c.get("middle"), Some(WeightedEntry(1)));
        assert_eq!(c.get("newest"), Some(WeightedEntry(2)));
        assert_eq!(c.size(), 3);
    }

    #[test]
    fn overflow_keeps_evicting_until_remaining_weight_fits() {
        let c = CacheShard::new(usize::MAX);
        c.set("oldest", WeightedEntry(1));
        c.set("middle", WeightedEntry(usize::MAX - 1));

        c.set("newest", WeightedEntry(2));

        assert_eq!(c.get("oldest"), None);
        assert_eq!(c.get("middle"), None);
        assert_eq!(c.get("newest"), Some(WeightedEntry(2)));
        assert_eq!(c.size(), 2);
    }

    // Returns `count` distinct keys that hash to the given shard.
    fn keys_for_shard(target: usize, n: usize, count: usize) -> Vec<String> {
        let mut res = Vec::new();
        let mut i = 0;
        while res.len() < count {
            let k = format!("k{i}");
            if shard_index(k.as_str(), n) == target {
                res.push(k);
            }
            i += 1;
        }
        res
    }

    // The shard count comes from the host parallelism, and no constructor sets
    // it. The simulation has one shard, so the test cannot run there. A native
    // host with one CPU also has one shard and skips the test.
    #[cfg(not(sim))]
    #[test]
    fn sharded() {
        let n = shard::count();
        if n < 2 {
            return;
        }
        // Per-shard budget of exactly 6 bytes.
        let c = Cache::new(6 * n);

        // Two distinct keys in shard 0 and one in shard 1.
        let s0 = keys_for_shard(0, n, 2);
        let s1 = keys_for_shard(1, n, 1);

        // Routing across shards and size summation.
        c.set(&s0[0], e("aaa")); // 3 bytes in shard 0
        c.set(&s1[0], e("bbb")); // 3 bytes in shard 1
        assert_eq!(c.size(), 6);

        // Overflowing shard 0 only evicts within shard 0; shard 1 is untouched.
        c.set(&s0[1], e("cccc")); // 4 bytes pushes shard 0 to 7 > 6
        assert_eq!(
            c.get(&s0[0]),
            None,
            "least recently used entry in shard 0 should be evicted"
        );
        assert!(c.get(&s0[1]).is_some());
        assert!(
            c.get(&s1[0]).is_some(),
            "entry in shard 1 must be unaffected by shard 0 eviction"
        );
    }

    #[test]
    fn eviction_hook_receives_capacity_evictions_only() {
        let n = shard::count();
        let evicted = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = evicted.clone();
        let c = Cache::with_eviction(
            6 * n,
            Box::new(move |_: EvictedVersion, key: &String, value: TestEntry| {
                sink.lock().unwrap().push((key.to_owned(), value));
            }),
        );
        let keys = keys_for_shard(0, n, 4);
        c.set(&keys[0], e("aaa"));
        c.set(&keys[1], e("bbb"));
        c.delete(&keys[1]);
        c.set(&keys[1], e("bbb"));
        c.update(&keys[1], |_| Some(e("ccc")));
        assert!(evicted.lock().unwrap().is_empty());

        c.set(&keys[2], e("ddd"));
        c.set(&keys[3], e("too large"));
        assert_eq!(
            *evicted.lock().unwrap(),
            vec![
                (keys[0].clone(), e("aaa")),
                (keys[3].clone(), e("too large"))
            ]
        );
        let mut entries = c.entries();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let mut expected = vec![(keys[1].clone(), e("ccc")), (keys[2].clone(), e("ddd"))];
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(entries, expected);
    }
}
