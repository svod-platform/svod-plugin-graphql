use std::{
    collections::{BTreeMap, hash_map::RandomState},
    hash::{BuildHasher, Hash},
    sync::{Arc, Mutex, PoisonError, Weak},
    time::{Duration, Instant},
};

use async_graphql::dynamic::Schema;

use super::report::plan::Prepared;

const MAX_FLIGHTS: usize = 128;
type SchemaKey = (u64, Vec<(String, Vec<usize>, usize)>);
type MemoEntry<V> = (Instant, Arc<Mutex<Option<V>>>);

#[derive(Default)]
pub(super) struct Caches {
    pub schemas: Memo<SchemaKey, Schema, 32>,
    pub plans: Memo<String, Arc<Prepared>, 128>,
    flights: Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>,
    salt: RandomState,
}

impl Caches {
    pub fn ttl_salt(&self, key: impl Hash) -> u8 {
        self.salt.hash_one(key) as u8
    }

    pub async fn flight(&self, key: &str, wait: bool) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let flight = {
            let mut flights = self.flights.lock().unwrap_or_else(PoisonError::into_inner);
            match flights.get(key).and_then(Weak::upgrade) {
                Some(flight) => flight,
                None => {
                    if flights.len() == MAX_FLIGHTS {
                        flights.retain(|_, flight| flight.strong_count() > 0);
                    }
                    if flights.len() == MAX_FLIGHTS {
                        return None;
                    }
                    let flight = Arc::new(tokio::sync::Mutex::new(()));
                    flights.insert(key.to_owned(), Arc::downgrade(&flight));
                    flight
                }
            }
        };
        if wait {
            Some(flight.lock_owned().await)
        } else {
            flight.try_lock_owned().ok()
        }
    }
}

pub(super) struct Memo<K, V, const MAX: usize> {
    entries: Mutex<BTreeMap<K, MemoEntry<V>>>,
}

impl<K, V, const MAX: usize> Default for Memo<K, V, MAX> {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
        }
    }
}

impl<K: Ord, V: Clone, const MAX: usize> Memo<K, V, MAX> {
    pub fn get_or_build<E>(
        &self,
        key: K,
        salt: u8,
        build: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E> {
        let cell = {
            let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            if let Some((expires, cell)) = entries.get(&key)
                && *expires > now
            {
                cell.clone()
            } else {
                entries.remove(&key);
                if entries.len() == MAX
                    && let Some(oldest) = entries.values().map(|(expires, _)| *expires).min()
                {
                    entries.retain(|_, (expires, _)| *expires > oldest.max(now));
                }
                let ttl = Duration::from_secs(jitter(120, salt));
                let cell = Arc::new(Mutex::new(None));
                entries.insert(key, (now + ttl, cell.clone()));
                cell
            }
        };
        let mut value = cell.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(current) = &*value {
            return Ok(current.clone());
        }
        let built = build()?;
        *value = Some(built.clone());
        Ok(built)
    }
}

svod_kernel::port!(Caches, "GraphqlCaches");

pub(super) fn jitter(ttl: u32, salt: u8) -> u64 {
    u64::from(ttl - u32::from(salt) % (1 + ttl / 5))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_one_refresh_runs_for_a_stale_key() -> Result<(), ()> {
        let cache = Caches::default();
        let held = cache.flight("alice", false).await.ok_or(())?;
        assert!(cache.flight("alice", false).await.is_none());
        assert!(cache.flight("bob", false).await.is_some());
        drop(held);
        assert!(cache.flight("alice", false).await.is_some());
        Ok(())
    }

    #[test]
    fn a_full_memo_evicts_without_rebuilding_the_hot_entry() -> Result<(), ()> {
        let memo = Memo::<_, _, 2>::default();
        memo.get_or_build::<()>(1, 24, || Ok(10))?;
        memo.get_or_build::<()>(2, 0, || Ok(20))?;
        assert_eq!(memo.get_or_build(2, 0, || Err(())), Ok(20));
        memo.get_or_build::<()>(3, 0, || Ok(30))?;
        assert_eq!(memo.get_or_build::<()>(1, 0, || Ok(11))?, 11);
        Ok(())
    }
}
