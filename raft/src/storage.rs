use std::collections::HashMap;

pub trait Storage {
    type K;
    type V;
    fn write(&mut self, key: Self::K, value: Self::V) -> bool;
    fn read(&self, key: Self::K) -> Option<&Self::V>;
}

#[derive(Debug)]
pub struct MemoryStorage<K, V> {
    map: HashMap<K, V>,
}

impl<K, V> MemoryStorage<K, V> {
    pub fn new() -> Self {
        MemoryStorage {
            map: HashMap::new(),
        }
    }
}

impl<K, V> Default for MemoryStorage<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: std::cmp::Eq + std::hash::Hash, V> Storage for MemoryStorage<K, V> {
    type K = K;
    type V = V;

    fn write(&mut self, key: K, value: V) -> bool {
        self.map.insert(key, value);
        true
    }

    fn read(&self, key: K) -> Option<&V> {
        self.map.get(&key)
    }
}
