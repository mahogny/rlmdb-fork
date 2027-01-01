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

use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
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

/// A share of a data map. The outer count belongs to one place, so taking a
/// share writes to nothing that the other places use.
pub(crate) type MapShare = Arc<Arc<DataMap>>;

/// The current data map of an environment (`me_map`).
///
/// Every place has a lock and a share of its own. They all hold the same map.
pub(crate) struct MapCell {
    places: Box<[Padded<RwLock<MapShare>>]>,
}

impl MapCell {
    /// A cell with the map `map`.
    pub(crate) fn new(map: DataMap) -> MapCell {
        let map = Arc::new(map);
        MapCell {
            places: (0..PLACES)
                .map(|_| Padded(RwLock::new(Arc::new(Arc::clone(&map)))))
                .collect(),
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

    /// Locks the map for the caller alone.
    pub(crate) fn lock(&self) -> MapGuard<'_> {
        // Everyone takes the places in this order, so two callers cannot
        // wait for each other.
        let places = self.places.iter();
        MapGuard(
            places
                .map(|p| p.0.write().unwrap_or_else(|e| e.into_inner()))
                .collect(),
        )
    }
}

/// The map, locked for the holder alone ([`MapCell::lock`]). Nobody else can
/// take a share of it or read through it.
pub(crate) struct MapGuard<'a>(Vec<RwLockWriteGuard<'a, MapShare>>);

impl MapGuard<'_> {
    /// Installs `map` as the current map. Shares of the old one stay valid.
    pub(crate) fn replace(&mut self, map: DataMap) {
        let map = Arc::new(map);
        for place in &mut self.0 {
            **place = Arc::new(Arc::clone(&map));
        }
    }

    /// Takes a share of the map.
    pub(crate) fn share(&self) -> MapShare {
        Arc::clone(&self.0[my_place()])
    }
}

impl Deref for MapGuard<'_> {
    type Target = DataMap;
    fn deref(&self) -> &DataMap {
        &self.0[0]
    }
}
