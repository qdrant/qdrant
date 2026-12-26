use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rand::RngExt;

#[derive(Debug)]
struct ItemWithStats<T: Clone> {
    pub item: T,
    pub usage: AtomicUsize,
    /// Last successfully completed use, in milliseconds since the pool was created
    pub last_success: AtomicUsize,
    /// Last sign of life, in milliseconds since the pool was created
    pub last_activity: AtomicUsize,
}

impl<T: Clone> ItemWithStats<T> {
    fn new(item: T, last_used_since: usize) -> Self {
        Self {
            item,
            usage: AtomicUsize::new(0),
            last_success: AtomicUsize::new(last_used_since),
            last_activity: AtomicUsize::new(last_used_since),
        }
    }
}

pub struct DynamicPool<T: Clone> {
    items: HashMap<u64, Arc<ItemWithStats<T>>>,
    /// Place to store elements in a draining phase
    draining: Vec<Arc<ItemWithStats<T>>>,
    /// How many times one item can be used
    max_usage_per_item: usize,
    /// Minimal number of items in the pool
    min_items: usize,
    /// Instant when the pool was created
    init_at: Instant,
}

pub struct CountedItem<T: Clone> {
    item: Arc<ItemWithStats<T>>,
    item_id: u64,
    init_at: Instant,
}

/// Reports activity of an item, without counting as its user.
#[derive(Clone)]
pub struct ActivityReporter<T: Clone> {
    item: Arc<ItemWithStats<T>>,
    init_at: Instant,
}

impl<T: Clone> ActivityReporter<T> {
    pub fn report_activity(&self) {
        self.item
            .last_activity
            .store(millis_since(self.init_at), Ordering::Relaxed);
    }
}

fn millis_since(init_at: Instant) -> usize {
    init_at.elapsed().as_millis() as usize
}

/// Time since the `last_event`, which is in milliseconds since `init_at`.
fn event_age(init_at: Instant, last_event: &AtomicUsize) -> Duration {
    let time_since_init = millis_since(init_at);
    let last_event = last_event.load(Ordering::Relaxed);
    // Another user of the item may report an event after we took the current time
    Duration::from_millis(time_since_init.saturating_sub(last_event) as u64)
}

impl<T: Clone> CountedItem<T> {
    pub fn activity_reporter(&self) -> ActivityReporter<T> {
        ActivityReporter {
            item: self.item.clone(),
            init_at: self.init_at,
        }
    }

    fn new(item_id: u64, item: Arc<ItemWithStats<T>>, init_at: Instant) -> Self {
        item.usage.fetch_add(1, Ordering::Relaxed);
        Self {
            item,
            item_id,
            init_at,
        }
    }

    pub fn item(&self) -> &T {
        &self.item.item
    }

    /// Report a successfully completed use of the item. Also counts as activity.
    pub fn report_success(&self) {
        let now = millis_since(self.init_at);
        self.item.last_success.store(now, Ordering::Relaxed);
        self.item.last_activity.store(now, Ordering::Relaxed);
    }

    /// Time since the item was last used successfully.
    pub fn last_success_age(&self) -> Duration {
        event_age(self.init_at, &self.item.last_success)
    }

    /// Time since the item last showed any sign of life, even if no use of it has completed.
    pub fn last_activity_age(&self) -> Duration {
        event_age(self.init_at, &self.item.last_activity)
    }
}

impl<T: Clone> Drop for CountedItem<T> {
    fn drop(&mut self) {
        self.item.usage.fetch_sub(1, Ordering::Relaxed);
    }
}

impl<T: Clone> DynamicPool<T> {
    fn random_idx() -> u64 {
        rand::rng().random()
    }

    pub fn new(items: Vec<T>, max_usage_per_item: usize, min_items: usize) -> Self {
        debug_assert!(max_usage_per_item > 0);
        debug_assert!(items.len() >= min_items);
        let init_at = Instant::now();
        let last_success_since = Instant::now().duration_since(init_at).as_millis() as usize;
        let items = items
            .into_iter()
            .map(|item| {
                let item = Arc::new(ItemWithStats::new(item, last_success_since));
                (Self::random_idx(), item)
            })
            .collect();
        let draining = vec![];
        Self {
            items,
            draining,
            max_usage_per_item,
            min_items,
            init_at,
        }
    }

    pub fn drop_item(&mut self, item: CountedItem<T>) {
        let item_id = item.item_id;
        self.items.remove(&item_id);
    }

    pub fn add(&mut self, item: T) -> CountedItem<T> {
        let item_with_stats = Arc::new(ItemWithStats::new(
            item,
            Instant::now().duration_since(self.init_at).as_millis() as usize,
        ));
        let item_id = Self::random_idx();
        self.items.insert(item_id, item_with_stats.clone());
        CountedItem::new(item_id, item_with_stats, self.init_at)
    }

    // Returns None if current capacity is not enough
    pub fn choose(&mut self) -> Option<CountedItem<T>> {
        if self.items.len() < self.min_items {
            return None;
        }

        // Only retain still used draining items
        self.draining
            .retain(|item| item.usage.load(Ordering::Acquire) > 0);

        // If all items are used too much, we cannot use any of them so we return None
        let mut total_usage = 0;
        let min_usage_idx = *self
            .items
            .iter()
            .map(|(idx, item)| {
                let usage = item.usage.load(Ordering::Relaxed);
                total_usage += usage;
                (idx, usage)
            })
            .filter(|(_, min_usage)| *min_usage < self.max_usage_per_item)
            .min_by_key(|(_, usage)| *usage)?
            .0;

        let current_usage_capacity = self.items.len().saturating_mul(self.max_usage_per_item);

        if current_usage_capacity.saturating_sub(total_usage)
            > self.max_usage_per_item.saturating_mul(2)
            && self.items.len() > self.min_items
        {
            // We have too many items, and we have enough capacity to remove some of them
            let item = self
                .items
                .remove(&min_usage_idx)
                .expect("Item must exist, as we just found it");
            // Item enters a draining phase for a graceful shutdown
            self.draining.push(item.clone());
            return Some(CountedItem::new(min_usage_idx, item, self.init_at));
        }

        Some(CountedItem::new(
            min_usage_idx,
            self.items
                .get(&min_usage_idx)
                .expect("Item must exist, as we just found it")
                .clone(),
            self.init_at,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    async fn use_item(item: CountedItem<Arc<AtomicUsize>>) {
        item.item().fetch_add(1, Ordering::SeqCst);
        // Sleep for 1-100 ms
        tokio::time::sleep(std::time::Duration::from_millis(
            rand::random::<u64>() % 100 + 1,
        ))
        .await;
        item.item().fetch_sub(1, Ordering::SeqCst);
        item.report_success();
        drop(item);
    }

    #[test]
    fn test_activity_is_not_success() {
        const PAUSE: Duration = Duration::from_millis(50);

        let mut pool = DynamicPool::new(vec![()], 5, 1);
        let item = pool.choose().unwrap();

        // Activity must not hide that there was no success
        std::thread::sleep(PAUSE);
        item.activity_reporter().report_activity();
        assert!(item.last_success_age() >= PAUSE);
        assert!(item.last_activity_age() < item.last_success_age());

        // Success counts as both
        std::thread::sleep(PAUSE);
        let activity_age = item.last_activity_age();
        let success_age = item.last_success_age();
        item.report_success();
        assert!(item.last_activity_age() < activity_age);
        assert!(item.last_success_age() < success_age);
    }

    #[test]
    fn test_dynamic_pool() {
        let items = vec![Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];

        let mut pool = DynamicPool::new(items, 5, 2);

        let mut items = vec![];

        for _ in 0..17 {
            let item = match pool.choose() {
                None => pool.add(Arc::new(AtomicUsize::new(0))),
                Some(it) => it,
            };

            item.item().fetch_add(1, Ordering::SeqCst);
            items.push(item);
        }

        assert_eq!(pool.items.len(), 4);

        for _ in 0..10 {
            items.pop();
        }

        for (idx, item) in pool.items.iter() {
            println!("{idx} -> {item:?}");
        }

        assert!(pool.choose().is_some());

        assert_eq!(pool.items.len(), 3);
    }

    #[test]
    fn test_dynamic_pool_with_runtime() {
        let items = vec![Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];

        let runtime = tokio::runtime::Runtime::new().unwrap();

        let mut pool = DynamicPool::new(items, 5, 2);

        let mut handles = vec![];
        for _ in 0..1000 {
            let item = match pool.choose() {
                None => pool.add(Arc::new(AtomicUsize::new(0))),
                Some(it) => it,
            };

            let handle = runtime.spawn(async move { use_item(item).await });

            handles.push(handle);

            // Sleep for 3 ms with std
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        runtime.block_on(async move {
            for handle in handles {
                handle.await.unwrap();
            }
        });

        pool.items.iter().for_each(|(_, item)| {
            assert_eq!(item.item.load(Ordering::SeqCst), 0);
            assert_eq!(item.usage.load(Ordering::SeqCst), 0);
        });

        assert!(pool.items.len() < 50);
    }
}
