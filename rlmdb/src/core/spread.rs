//! Data that many threads use for every read transaction, spread out so that
//! they do not wait for each other.
//!
//! Two threads that write to the same cache line slow each other down a lot,
//! also if they only take a lock for reading or count a reference. C's read
//! transactions write to nothing that is shared. To come close to that, each
//! thread has a *place* here ([`my_place`]), and what it writes to is at that
//! place.
//!
//! * The reader slots that are kept for the next transaction are in
//!   `core::reader`.
//! * The data map of an environment is in [`MapCell`].
//! * The tables of database records of ended transactions are in [`Spares`].

use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, RwLockWriteGuard};

use crate::os::DataMap;

/// The number of places that the threads of a process are spread over.
pub(crate) const PLACES: usize = 32;

/// A value with cache lines of its own. Threads that use different values
/// then do not slow each other down.
#[derive(Debug, Default)]
#[repr(align(128))]
pub(crate) struct Padded<T>(pub(crate) T);

/// The place of the calling thread, below [`PLACES`]. Threads share a place
/// if there are more of them than places.
pub(crate) fn my_place() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static PLACE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % PLACES;
    }
    PLACE.with(|p| *p)
}

/// The places in the order that the calling thread looks at them. Its own
/// one comes first.
pub(crate) fn places() -> impl Iterator<Item = usize> {
    let mine = my_place();
    (0..PLACES).map(move |i| (mine + i) % PLACES)
}

/// Values that are kept for the next transaction, so that it need not
/// allocate them again. Each place keeps at most one.
#[derive(Debug)]
pub(crate) struct Spares<T>(Box<[Padded<RwLock<T>>]>);

impl<T: Default> Spares<T> {
    /// Keeps nothing yet.
    pub(crate) fn new() -> Spares<T> {
        Spares((0..PLACES).map(|_| Padded::default()).collect())
    }

    /// Takes the value that is kept for the calling thread. It is the default
    /// value if none is kept, or if another thread of the same place is here
    /// at this moment.
    pub(crate) fn take(&self) -> T {
        match self.0[my_place()].0.try_write() {
            Ok(mut kept) => std::mem::take(&mut *kept),
            Err(_) => T::default(),
        }
    }

    /// Keeps `value` for the calling thread, in place of the one that is
    /// there.
    pub(crate) fn put(&self, value: T) {
        if let Ok(mut kept) = self.0[my_place()].0.try_write() {
            *kept = value;
        }
    }
}

/// A share of a data map. The outer count belongs to one place, so taking a
/// share writes to nothing that the other places use.
pub(crate) type MapShare = Arc<Arc<DataMap>>;

/// The current data map of an environment (`me_map`).
///
/// Every place has a lock and a share of its own. They all hold the same map.
pub(crate) struct MapCell {
    places: Box<[Padded<RwLock<MapShare>>]>,
    /// `true` while a [`MapGuard`] lives.
    locked: AtomicBool,
}

impl MapCell {
    /// A cell with the map `map`.
    pub(crate) fn new(map: DataMap) -> MapCell {
        let map = Arc::new(map);
        MapCell {
            places: (0..PLACES)
                .map(|_| Padded(RwLock::new(Arc::new(Arc::clone(&map)))))
                .collect(),
            locked: AtomicBool::new(false),
        }
    }

    /// Takes a share of the current map.
    pub(crate) fn share(&self) -> MapShare {
        self.with(Arc::clone)
    }

    /// Runs `f` on the current map. A [`MapGuard`] waits for it.
    pub(crate) fn with<R>(&self, f: impl FnOnce(&MapShare) -> R) -> R {
        let place = &self.places[my_place()].0;
        f(&place.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Waits until no [`MapGuard`] lives.
    ///
    /// This is for a caller that has a share of the map, and reads something
    /// that the holder of the guard may write. The caller first stores that
    /// it is there, and then calls this. The holder first locks the map, and
    /// then looks who is there. All of these accesses are `SeqCst`. So the
    /// holder sees the caller, or the caller waits for the holder.
    #[inline]
    pub(crate) fn wait_unlocked(&self) {
        if self.locked.load(Ordering::SeqCst) {
            self.with(|_| ());
        }
    }

    /// Locks the map for the caller alone.
    pub(crate) fn lock(&self) -> MapGuard<'_> {
        // Everyone takes the places in this order, so two callers cannot
        // wait for each other.
        let places = self.places.iter();
        let places = places
            .map(|p| p.0.write().unwrap_or_else(|e| e.into_inner()))
            .collect();
        self.locked.store(true, Ordering::SeqCst);
        MapGuard {
            places,
            locked: &self.locked,
        }
    }
}

/// The map, locked for the holder alone ([`MapCell::lock`]). Nobody else can
/// take a share of it. Who has a share already can wait for the guard with
/// [`MapCell::wait_unlocked`].
pub(crate) struct MapGuard<'a> {
    places: Vec<RwLockWriteGuard<'a, MapShare>>,
    locked: &'a AtomicBool,
}

impl Drop for MapGuard<'_> {
    fn drop(&mut self) {
        // The places are still locked here. So this cannot undo what the next
        // guard stores.
        self.locked.store(false, Ordering::SeqCst);
    }
}

impl MapGuard<'_> {
    /// Installs `map` as the current map. Shares of the old one stay valid.
    pub(crate) fn replace(&mut self, map: DataMap) {
        let map = Arc::new(map);
        for place in &mut self.places {
            **place = Arc::new(Arc::clone(&map));
        }
    }

    /// Takes a share of the map.
    pub(crate) fn share(&self) -> MapShare {
        Arc::clone(&self.places[my_place()])
    }
}

impl Deref for MapGuard<'_> {
    type Target = DataMap;
    fn deref(&self) -> &DataMap {
        &self.places[0]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::layout::V09;
    use std::time::Duration;

    /// Who has a share of the map waits while another thread has the map
    /// locked, and sees what that thread did. Afterwards nobody waits.
    #[test]
    fn a_share_holder_waits_for_the_guard() {
        let file = tempfile::tempfile().unwrap();
        file.set_len(1 << 16).unwrap();
        let map = crate::os::map_data(file, 1 << 16, false, V09.format, false).unwrap();
        let cell = MapCell::new(map);
        cell.wait_unlocked();
        let done = AtomicBool::new(false);
        std::thread::scope(|s| {
            let guard = cell.lock();
            let waiter = s.spawn(|| {
                cell.wait_unlocked();
                assert!(done.load(Ordering::SeqCst), "did not wait");
            });
            std::thread::sleep(Duration::from_millis(50));
            done.store(true, Ordering::SeqCst);
            drop(guard);
            waiter.join().unwrap();
        });
        assert!(!cell.locked.load(Ordering::SeqCst));
        cell.wait_unlocked();
    }

    /// A kept value is handed out once.
    #[test]
    fn a_spare_is_taken_once() {
        let spares = Spares::<Vec<u8>>::new();
        assert!(spares.take().is_empty());
        spares.put(vec![1]);
        assert_eq!(spares.take(), [1]);
        assert!(spares.take().is_empty());
    }
}
