//! Database handles: the environment's DBI table and each transaction's view
//! of it.
//!
//! C keeps three parallel arrays per environment, indexed by `MDB_dbi`:
//!
//! * `me_dbxs`: name and comparators;
//! * `me_dbflags`: persistent flags plus `MDB_VALID`;
//! * `me_dbiseqs`: a sequence number that is bumped whenever a slot is
//!   closed or reused.
//!
//! Each transaction has its own `mt_dbs` (the `MDB_db` records of its
//! snapshot) and `mt_dbflags` (`DB_VALID`, `DB_STALE`, …).
//!
//! Slot 0 is the free-page DB and slot 1 the main DB. Their records come
//! from the meta page. Named databases live in the main DB as `F_SUBDATA`
//! nodes.
//!
//! Here the environment table is a `DbiRegistry`. It has an `RwLock` and
//! atomic sequence numbers, so handles may be opened from any thread. The
//! view of a transaction is a vector of `TxnDb` that is filled lazily:
//!
//! * The record of a handle is *stale* (`DB_STALE`) until the transaction
//!   first uses it. It is then read again from the transaction's own
//!   snapshot of the main DB, because another transaction may have
//!   changed the named DB since the handle was opened. This is the
//!   refresh in `mdb_page_search` (mdb.c line 5757). If the flags of the
//!   DB changed meanwhile, because it was dropped and recreated, the use
//!   fails with `MDB_INCOMPATIBLE`. If the DB no longer exists in this
//!   snapshot, it fails with `MDB_BAD_DBI`.
//! * A handle closed with [`Environment::close_db`](crate::core::Environment::close_db)
//!   has its sequence number bumped. Transactions that cached it then get
//!   `MDB_BAD_DBI` (`TXN_DBI_CHANGED`).
//!
//! There is one documented deviation from C. A handle opened inside a
//! read transaction is published to the environment immediately. It
//! stays valid after the transaction ends, whether it commits or aborts.
//! C discards handles opened by an aborted read transaction. Keeping them
//! cannot affect other processes.
//!
//! A kept handle can name a database that other transactions do not have.
//! An open therefore looks the database up in the snapshot of its
//! transaction, also if the name has a handle already
//! (`KNOWN_C_BUGS.md` row 99).

use std::borrow::Cow;
use std::ops::Range;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock, RwLockWriteGuard};

use crate::cmp::{CmpFn, Comparator};
use crate::consts::*;
use crate::core::cursor::Cursor;
use crate::core::txn::{TxnCore, Writes};
use crate::core::Stat;
use crate::error::{Error, MdbError, Result};
use crate::flags::DatabaseFlags;
use crate::format::{Db, Layout};

/// A database handle (`MDB_dbi`). It is `Copy` and borrows nothing.
/// Validity is checked on every use.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct Dbi(pub(crate) u32);

impl Dbi {
    /// The free-page database (`FREE_DBI`). Read-only transactions may open
    /// a cursor on it; [`Transaction::get`](crate::core::Transaction::get)
    /// refuses it as C does.
    pub const FREE: Dbi = Dbi(FREE_DBI);
    /// The main (unnamed) database (`MAIN_DBI`).
    pub const MAIN: Dbi = Dbi(MAIN_DBI);

    /// The C handle value.
    pub fn to_raw(self) -> u32 {
        self.0
    }

    /// Wraps a C handle value. Invalid values are rejected when used.
    pub fn from_raw(dbi: u32) -> Dbi {
        Dbi(dbi)
    }
}

/// `mt_dbflags` bit: the DB was written in this transaction (`DB_DIRTY`).
/// Its record goes back into the main DB at commit.
pub(crate) const DB_DIRTY: u8 = 0x01;
/// `mt_dbflags` bit: the DB record is older than the transaction.
pub(crate) const DB_STALE: u8 = 0x02;
/// `mt_dbflags` bit: the handle was created by this write transaction
/// (`DB_NEW`). It becomes valid for others at commit and is closed by an
/// abort.
pub(crate) const DB_NEW: u8 = 0x04;
/// `mt_dbflags` bit: the handle is valid (`DB_VALID`).
pub(crate) const DB_VALID: u8 = 0x08;
/// `mt_dbflags` bit: valid for user operations (not set for `FREE_DBI`).
pub(crate) const DB_USRVALID: u8 = 0x10;
/// `mx_dbflag` bit: the DB is a `MDB_DUPSORT` sub-DB (`DB_DUPDATA`).
pub(crate) const DB_DUPDATA: u8 = 0x20;

/// State bit of a view in a nested transaction: an ancestor created the
/// database (`DB_NEW` there), so no commit has it yet.
///
/// C has no such bit. A nested transaction clears `DB_NEW` in its copy of the
/// views, because the handle is not its own to close. It still must not open
/// the handle for other transactions.
pub(crate) const DB_NEW_ABOVE: u8 = 0x40;

/// State bit of a view: this transaction, or a nested one that committed
/// into it, put the handle into the table of the environment. C has no such
/// bit. An abort may close only such handles
/// ([`RwTxn::close_vanished_handles`](crate::core::RwTxn)).
pub(crate) const DB_OPENED: u8 = 0x80;

/// One slot of the environment's DBI table (`me_dbxs[i]` + `me_dbflags[i]`).
#[derive(Debug, Clone, Default)]
pub(crate) struct DbiSlot {
    /// `md_name`; `None` for the core DBs and for free slots.
    pub(crate) name: Option<Box<[u8]>>,
    /// Persistent flags (`me_dbflags & PERSISTENT_FLAGS`).
    pub(crate) flags: u16,
    /// The txnid of the snapshot that `flags` was read from. See
    /// [`DbiRegistry::renew_flags`].
    pub(crate) flags_from: u64,
    /// `MDB_VALID`. A slot reserved by a write transaction for a database it
    /// created stays invalid for other transactions until the commit.
    pub(crate) valid: bool,
    /// The txnid of the write transaction that created the database, while
    /// `valid` is unset.
    pub(crate) created_by: u64,
    /// Key comparator installed with `set_compare`.
    pub(crate) custom_cmp: Option<CmpFn>,
    /// Data comparator installed with `set_dupsort`.
    pub(crate) custom_dcmp: Option<CmpFn>,
}

/// What a transaction needs to know of a slot at its first use, in a form
/// that is read without the lock of the table. See [`DbiRegistry::view`].
#[derive(Default)]
struct SlotView {
    /// The [`name_id`] of the name.
    name_id: AtomicU64,
    /// The flags of the slot, and the `VIEW_` bits.
    bits: AtomicU32,
}

/// The slot is open for every transaction (`DbiSlot::valid`).
const VIEW_VALID: u32 = 1 << 16;
/// The slot has a comparison function of the program. The view does not say
/// which one.
const VIEW_CUSTOM: u32 = 1 << 17;

/// The DBI table, locked for changes ([`DbiRegistry::write`]). Dropping it
/// publishes the views of the changed slots.
pub(crate) struct SlotsGuard<'a> {
    registry: &'a DbiRegistry,
    slots: RwLockWriteGuard<'a, Vec<DbiSlot>>,
    /// The range that holds every slot that may have changed. A program can
    /// have thousands of databases, and most changes are to one slot.
    changed: Range<usize>,
}

impl SlotsGuard<'_> {
    /// Slot `i`, to change it.
    pub(crate) fn slot_mut(&mut self, i: usize) -> Option<&mut DbiSlot> {
        let slot = self.slots.get_mut(i)?;
        self.changed = if self.changed.is_empty() {
            i..i + 1
        } else {
            self.changed.start.min(i)..self.changed.end.max(i + 1)
        };
        Some(slot)
    }

    /// Puts `slot` in slot `i`, which is in use already or the next one.
    pub(crate) fn set(&mut self, i: usize, slot: DbiSlot) {
        if i == self.slots.len() {
            self.slots.push(DbiSlot::default());
        }
        if let Some(dst) = self.slot_mut(i) {
            *dst = slot;
        }
    }
}

impl std::ops::Deref for SlotsGuard<'_> {
    type Target = Vec<DbiSlot>;
    fn deref(&self) -> &Vec<DbiSlot> {
        &self.slots
    }
}

impl Drop for SlotsGuard<'_> {
    fn drop(&mut self) {
        self.registry.store_views(&self.slots, self.changed.clone());
        self.registry.version.fetch_add(1, Ordering::Release);
    }
}

/// The environment's DBI table.
pub(crate) struct DbiRegistry {
    /// The views of the slots, one per possible slot.
    views: Box<[SlotView]>,
    /// Odd while the table is being changed. It grows with every change.
    version: AtomicU64,
    /// `me_dbxs`/`me_dbflags`; `len()` is `me_numdbs`.
    slots: RwLock<Vec<DbiSlot>>,
    /// `me_dbiseqs`, one per possible slot (`me_maxdbs`).
    seqs: Box<[AtomicU32]>,
    /// Slots kept for a database, each with the [`name_id`] of its name.
    /// See [`DbiRegistry::reserve`].
    reserved: Mutex<Vec<(usize, u64)>>,
}

impl DbiRegistry {
    /// A table with room for `max_dbs` named databases plus the two core DBs.
    pub(crate) fn new(max_dbs: u32) -> DbiRegistry {
        let total = max_dbs as usize + CORE_DBS as usize;
        let core = DbiSlot {
            valid: true,
            ..DbiSlot::default()
        };
        let registry = DbiRegistry {
            views: (0..total).map(|_| SlotView::default()).collect(),
            version: AtomicU64::new(0),
            slots: RwLock::new(vec![core.clone(), core]),
            seqs: (0..total).map(|_| AtomicU32::new(0)).collect(),
            reserved: Mutex::new(Vec::new()),
        };
        // Publishes the views of the core slots.
        let mut slots = registry.write();
        slots.changed = 0..slots.len();
        drop(slots);
        registry
    }

    /// `me_maxdbs`: total number of slots including the core DBs.
    pub(crate) fn capacity(&self) -> usize {
        self.seqs.len()
    }

    fn seq(&self, i: usize) -> u32 {
        self.seqs[i].load(Ordering::SeqCst)
    }

    /// `me_dbiseqs[i]`.
    pub(crate) fn seq_of(&self, i: usize) -> u32 {
        self.seqs
            .get(i)
            .map_or(u32::MAX, |s| s.load(Ordering::SeqCst))
    }

    /// `++me_dbiseqs[i]`: the new sequence number of a (re)used slot.
    pub(crate) fn bump_seq(&self, i: usize) -> u32 {
        self.seqs[i].fetch_add(1, Ordering::SeqCst) + 1
    }

    /// `me_dbxs[i].md_name`, and the sequence number of the slot with that
    /// name.
    ///
    /// Both are read under the lock. Another thread can close the handle and
    /// open another database in the slot at any time. A name that is read
    /// after the sequence number was checked could be that of the other
    /// database.
    pub(crate) fn name_of(&self, i: usize) -> Option<(Box<[u8]>, u32)> {
        let slots = self.read();
        let name = slots.get(i)?.name.clone()?;
        Some((name, self.seq(i)))
    }

    /// The registration in slot `i`, if the slot still has the sequence
    /// number `seq`. `MDB_BAD_DBI` if the handle was closed since.
    pub(crate) fn registration(&self, i: usize, seq: u32) -> Result<DbiSlot> {
        let slots = self.read();
        match slots.get(i) {
            Some(slot) if slot.name.is_some() && self.seq(i) == seq => Ok(slot.clone()),
            _ => Err(MdbError::BadDbi.into()),
        }
    }

    /// The name of the database in slot `i`, as [`DbiRegistry::registration`].
    pub(crate) fn name_at(&self, i: usize, seq: u32) -> Result<Box<[u8]>> {
        self.registration(i, seq)?
            .name
            .ok_or_else(|| MdbError::BadDbi.into())
    }

    pub(crate) fn read(&self) -> std::sync::RwLockReadGuard<'_, Vec<DbiSlot>> {
        self.slots.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn write(&self) -> SlotsGuard<'_> {
        let slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        self.version.fetch_add(1, Ordering::Relaxed);
        // Orders the odd version before the stores of `store_views`.
        fence(Ordering::Release);
        SlotsGuard {
            registry: self,
            slots,
            changed: 0..0,
        }
    }

    /// Stores the views of the slots in `changed`. The version is odd.
    fn store_views(&self, slots: &[DbiSlot], changed: Range<usize>) {
        let all = self.views.iter().zip(slots);
        for (view, slot) in all.skip(changed.start).take(changed.len()) {
            let custom = slot.custom_cmp.is_some() || slot.custom_dcmp.is_some();
            let bits = u32::from(slot.flags)
                | if slot.valid { VIEW_VALID } else { 0 }
                | if custom { VIEW_CUSTOM } else { 0 };
            view.bits.store(bits, Ordering::Relaxed);
            let id = slot.name.as_deref().map_or(0, name_id);
            view.name_id.store(id, Ordering::Relaxed);
        }
    }

    /// Reads slot `i` without the lock: its flags, its [`name_id`] and its
    /// sequence number, all from one moment.
    ///
    /// Every transaction looks at the slots that it uses. With the lock, the
    /// threads of a program would wait for each other there.
    ///
    /// Returns `None` if the caller must look at the slot itself, under the
    /// lock. That is so in these cases:
    ///
    /// * The table is being changed.
    /// * The slot is not open for every transaction.
    /// * The slot has a comparison function of the program.
    fn view(&self, i: usize) -> Option<(u16, u64, u32)> {
        let version = self.version.load(Ordering::Acquire);
        if version & 1 != 0 {
            return None;
        }
        let view = self.views.get(i)?;
        let bits = view.bits.load(Ordering::Relaxed);
        let name_id = view.name_id.load(Ordering::Relaxed);
        let seq = self.seq(i);
        // Orders the loads above before the second look at the version.
        fence(Ordering::Acquire);
        let same = self.version.load(Ordering::Relaxed) == version;
        (same && bits & (VIEW_VALID | VIEW_CUSTOM) == VIEW_VALID).then_some((
            bits as u16,
            name_id,
            seq,
        ))
    }

    fn reservations(&self) -> std::sync::MutexGuard<'_, Vec<(usize, u64)>> {
        self.reserved.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Keeps slot `i` for the database with the [`name_id`] `id`.
    ///
    /// A nested transaction does this when it drops a database, before the
    /// handle is closed. If the transaction aborts, the database and the
    /// handle are back. Another transaction may open the database in the
    /// meantime, from the last committed snapshot. Without the reservation
    /// it could get another slot. The database would then be open in two
    /// slots, each with its own record, and the changes made through one of
    /// them would be lost.
    ///
    /// A slot can be reserved for several databases, if nested transactions
    /// at different levels dropped them.
    pub(crate) fn reserve(&self, i: usize, id: u64) {
        let mut reserved = self.reservations();
        if !reserved.contains(&(i, id)) {
            reserved.push((i, id));
        }
    }

    /// The slot that is reserved for the database `id`. If there are
    /// several, it is the oldest one. That is the slot in the view of the
    /// outermost transaction.
    fn reserved_slot(&self, id: u64) -> Option<usize> {
        let reserved = self.reservations();
        reserved.iter().find(|r| r.1 == id).map(|r| r.0)
    }

    /// Whether slot `i` is reserved for a database other than `id`.
    fn is_reserved_for_other(&self, i: usize, id: u64) -> bool {
        self.reservations().iter().any(|r| r.0 == i && r.1 != id)
    }

    /// Ends all reservations. For the end of a top-level write transaction,
    /// and of a nested one directly below it. No drop can be undone then
    /// that is not undone already.
    pub(crate) fn end_reservations(&self) {
        self.reservations().clear();
    }

    /// Whether database `name` has a handle.
    pub(crate) fn is_open(&self, name: &[u8]) -> bool {
        self.read().iter().any(|s| s.name.as_deref() == Some(name))
    }

    /// Opens slot `i` for every transaction, for a reader with the snapshot
    /// `txnid`, if that snapshot has the database of the slot. Returns
    /// whether it does.
    ///
    /// A commit publishes its txnid first and its handles after that
    /// ([`DbiRegistry::finish_new`]). A reader that begins in between finds
    /// the database in its snapshot, and the handle not open yet.
    fn publish_committed(&self, i: usize, seq: u32, txnid: u64) -> bool {
        let mut slots = self.write();
        let Some(slot) = slots.slot_mut(i).filter(|s| s.name.is_some()) else {
            return false;
        };
        if self.seq(i) != seq {
            return false;
        }
        if !slot.valid && txnid >= slot.created_by {
            slot.valid = true;
        }
        slot.valid
    }

    /// `mdb_dbis_update` for one `DB_NEW` slot: publish it with `flags`
    /// (commit) or close it (abort).
    ///
    /// `seq` is the sequence number under which the transaction created the
    /// database. If the slot has another one by now, the handle was closed,
    /// and the slot may belong to another database. It is then left alone.
    ///
    /// An abort also leaves a slot that is open for every transaction. The
    /// database was then dropped and created again by the writer, while a
    /// reader had opened it from an older snapshot. The handle is the
    /// reader's.
    ///
    /// `txnid` is the one of the transaction.
    pub(crate) fn finish_new(&self, i: usize, seq: u32, keep: bool, flags: u16, txnid: u64) {
        let mut slots = self.write();
        let Some(slot) = slots.slot_mut(i).filter(|s| s.name.is_some()) else {
            return;
        };
        if self.seq(i) != seq {
            return;
        }
        if keep {
            slot.flags = (u32::from(flags) & PERSISTENT_FLAGS) as u16;
            slot.flags_from = txnid;
            slot.valid = true;
        } else if !slot.valid {
            *slot = DbiSlot::default();
            self.bump_seq(i);
        }
    }

    /// Gives slot `i` the flags that the writer created its database with.
    /// Returns the old ones, or `None` if the slot no longer has the sequence
    /// number `seq` and is left alone.
    ///
    /// A commit does this before it publishes its txnid. The slot can be open
    /// for every transaction with other flags, from a database of that name
    /// that was dropped. A reader that begins right after the commit compares
    /// the flags of the new database with those of the slot.
    pub(crate) fn set_new_flags(&self, i: usize, seq: u32, flags: u16) -> Option<u16> {
        let mut slots = self.write();
        let slot = slots.slot_mut(i).filter(|s| s.name.is_some())?;
        if self.seq(i) != seq {
            return None;
        }
        let new = (u32::from(flags) & PERSISTENT_FLAGS) as u16;
        Some(std::mem::replace(&mut slot.flags, new))
    }

    /// Gives slot `i` the flags `flags`, which the snapshot `txnid` has for
    /// its database. Returns the comparators that follow from them.
    ///
    /// The flags of a slot can be out of date. Another process may have
    /// created the database again with other flags. Or a reader opened the
    /// handle from an older snapshot, in which the database had other flags.
    ///
    /// The result is `None`, and the slot is left alone, if:
    ///
    /// * its flags are from a newer snapshot,
    /// * it no longer has the sequence number `seq`.
    ///
    /// `newest` is the txnid of the last commit. Flags from a later snapshot
    /// are from one that was rolled back, so they do not count.
    ///
    /// The sequence number stays. A transaction that has read the record of
    /// the database goes on with the flags in its own view.
    fn renew_flags(
        &self,
        i: usize,
        seq: u32,
        flags: u16,
        txnid: u64,
        newest: u64,
    ) -> Option<(Comparator, Option<Comparator>)> {
        let mut slots = self.write();
        let slot = slots.slot_mut(i).filter(|s| s.name.is_some())?;
        if self.seq(i) != seq || (slot.flags_from > txnid && slot.flags_from <= newest) {
            return None;
        }
        slot.flags = (u32::from(flags) & PERSISTENT_FLAGS) as u16;
        slot.flags_from = txnid;
        Some(Self::comparators(slot, i, flags))
    }

    /// [`DbiRegistry::close`], if slot `i` still has the sequence number
    /// `seq`. Otherwise the handle was closed already, and the slot may be
    /// that of another database.
    pub(crate) fn close_at(&self, i: usize, seq: u32) {
        let mut slots = self.write();
        if let Some(slot) = slots.slot_mut(i).filter(|s| s.name.is_some()) {
            if self.seq(i) == seq {
                *slot = DbiSlot::default();
                self.bump_seq(i);
            }
        }
    }

    /// `mdb_dbi_close`: forget a named handle. Core handles and unknown
    /// handles are ignored, as in C.
    pub(crate) fn close(&self, dbi: Dbi) {
        let i = dbi.0 as usize;
        if i < CORE_DBS as usize || i >= self.capacity() {
            return;
        }
        let mut slots = self.write();
        if let Some(slot) = slots.slot_mut(i) {
            if slot.name.is_some() {
                *slot = DbiSlot::default();
                self.seqs[i].fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    /// Closes every slot that is still reserved for a database that a
    /// write transaction created ([`DbiSlot::valid`] unset), as
    /// [`DbiRegistry::finish_new`] closes one at an abort.
    ///
    /// This is for the end of a top-level write transaction that does not
    /// know all of these slots. That happens when one of its nested
    /// transactions was leaked with `mem::forget` and took the table of
    /// the databases it created along. There is one write transaction per
    /// environment, so every such slot belongs to its tree of
    /// transactions.
    pub(crate) fn close_unpublished(&self) {
        let mut slots = self.write();
        for i in CORE_DBS as usize..slots.len() {
            if slots[i].name.is_some() && !slots[i].valid {
                slots.set(i, DbiSlot::default());
                self.bump_seq(i);
            }
        }
    }

    /// Reopens a handle closed by `drop_db` in a nested transaction that
    /// aborted, in its old slot, if that is still free. Returns the slot's
    /// new sequence number.
    ///
    /// If another transaction has opened the same database in the slot
    /// meanwhile, its registration stays. It only gets the comparison
    /// functions of the old one.
    ///
    /// A reader may have opened the database in another slot meanwhile. That
    /// handle is closed, and its next use fails with `MDB_BAD_DBI`. Two
    /// handles must never name one database. A write transaction that used
    /// both would have two records of it, and would lose the changes made
    /// through one of them.
    pub(crate) fn reopen(&self, i: usize, slot: DbiSlot) -> Option<u32> {
        let mut slots = self.write();
        let dst = slots.slot_mut(i)?;
        if dst.name.is_some() {
            if dst.name == slot.name {
                dst.custom_cmp = dst.custom_cmp.or(slot.custom_cmp);
                dst.custom_dcmp = dst.custom_dcmp.or(slot.custom_dcmp);
            }
            return None;
        }
        let other = slots
            .iter()
            .position(|s| s.name.is_some() && s.name == slot.name);
        if let Some(other) = other {
            slots.set(other, DbiSlot::default());
            self.bump_seq(other);
        }
        slots.set(i, slot);
        Some(self.bump_seq(i))
    }

    /// [`DbiRegistry::reopen`] for a handle that the parent has no view of.
    ///
    /// If the database is open in any slot, that handle stays. It gets the
    /// comparison functions of the old one. Without them, later writes
    /// would put keys in the wrong order.
    pub(crate) fn reopen_unused(&self, i: usize, slot: DbiSlot) {
        let mut slots = self.write();
        let open = slots
            .iter()
            .position(|s| s.name.is_some() && s.name == slot.name);
        if let Some(open) = open.and_then(|open| slots.slot_mut(open)) {
            open.custom_cmp = open.custom_cmp.or(slot.custom_cmp);
            open.custom_dcmp = open.custom_dcmp.or(slot.custom_dcmp);
            return;
        }
        if let Some(dst) = slots.slot_mut(i).filter(|s| s.name.is_none()) {
            *dst = slot;
            self.bump_seq(i);
        }
    }

    /// `mdb_set_compare` / `mdb_set_dupsort`: install a custom comparator.
    pub(crate) fn set_comparator(&self, dbi: Dbi, cmp: Option<CmpFn>, dup: bool) -> Result<()> {
        let mut slots = self.write();
        let slot = slots
            .slot_mut(dbi.0 as usize)
            .filter(|s| s.valid && dbi.0 != FREE_DBI)
            .ok_or_else(Error::einval)?;
        if dup {
            slot.custom_dcmp = cmp;
        } else {
            slot.custom_cmp = cmp;
        }
        Ok(())
    }

    /// The comparators to use for slot `i` given the DB's flags.
    pub(crate) fn comparators(
        slot: &DbiSlot,
        i: usize,
        flags: u16,
    ) -> (Comparator, Option<Comparator>) {
        if i == FREE_DBI as usize {
            // me_dbxs[FREE_DBI].md_cmp = mdb_cmp_long (aligned MDB_INTEGERKEY)
            return (Comparator::Long, None);
        }
        let flags = u32::from(flags);
        let key = slot
            .custom_cmp
            .map(Comparator::Custom)
            .unwrap_or_else(|| Comparator::default_key(flags));
        let dup = if flags & MDB_DUPSORT != 0 {
            slot.custom_dcmp
                .map(Comparator::Custom)
                .or_else(|| Comparator::default_dup(flags))
        } else {
            None
        };
        (key, dup)
    }
}

/// What [`TxnCore::adopt_registration`] found for an open database.
pub(crate) enum Adopted {
    /// The transaction has a view of it that can be used as it is.
    Live,
    /// The database must be looked up for this view. `published` is
    /// [`DbiSlot::valid`] of its slot.
    Look { view: TxnDb, published: bool },
}

/// What [`TxnCore::choose_slot`] found for a database.
pub(crate) enum SlotChoice {
    /// The database is open in this slot.
    Open(usize),
    /// It is not open, and gets this slot.
    Free(usize),
    /// It is not open, and gets a new slot at the end of the table.
    Push,
    /// There is no slot for it (`MDB_DBS_FULL`).
    Full,
}

/// A transaction's view of one DBI slot (`mt_dbs[i]`, `mt_dbflags[i]`,
/// `mt_dbiseqs[i]`, plus the comparators from `mt_dbxs[i]`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct TxnDb {
    /// The `MDB_db` record (only meaningful once not `DB_STALE`).
    pub(crate) db: Db,
    /// `mt_dbflags`; 0 means "not looked at yet in this transaction".
    pub(crate) state: u8,
    /// Changes when the view gets a record that cursors on the old one must
    /// not be used with. See [`TxnDb::next_gen`] and
    /// [`Slot::is_on`](crate::core::wcursor::Slot::is_on).
    pub(crate) gen: u8,
    /// Sequence number of the slot when this view was taken.
    pub(crate) seq: u32,
    /// Key comparator.
    pub(crate) key_cmp: Comparator,
    /// Data comparator (`MDB_DUPSORT` only).
    pub(crate) dup_cmp: Option<Comparator>,
    /// [`name_id`] of the name of the database, 0 for the core DBs. It
    /// tells whether a view and a registration are about the same
    /// database. That is not certain otherwise: a slot may be closed and
    /// reused for another name, and a nested transaction may register a
    /// name again in a new generation of the slot.
    pub(crate) name_id: u64,
}

impl TxnDb {
    /// The duplicate order of a `MDB_DUPSORT` database (for its
    /// sub-cursors), `None` for any other.
    #[inline]
    pub(crate) fn dup_order(&self) -> Option<Comparator> {
        (u32::from(self.db.flags) & MDB_DUPSORT != 0)
            .then(|| self.dup_cmp.unwrap_or(Comparator::Memn))
    }

    /// Whether this is a live view of the registration of the slot with
    /// sequence number `seq`. A live view is valid, was taken under that
    /// registration, and has a record that is not `DB_STALE`: it was read
    /// from the state of the transaction or written in it.
    ///
    /// The transaction then holds the database. Its changes are in this
    /// record, which the commit writes back.
    pub(crate) fn is_live_view(&self, seq: u32) -> bool {
        self.state & (DB_VALID | DB_STALE) == DB_VALID && self.seq == seq
    }
}

/// A fingerprint of a database name (FNV-1a, never 0).
pub(crate) fn name_id(name: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in name {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100_0000_01b3);
    }
    h | 1
}

impl TxnDb {
    /// The [`TxnDb::gen`] of the view that replaces this one and has the
    /// record `db`.
    ///
    /// It changes if this view has another record and the database was not
    /// dropped through it. The cursors on it may then be on pages that the
    /// new tree does not have. A drop through this view leaves no positioned
    /// cursors behind.
    pub(crate) fn next_gen(&self, db: &Db) -> u8 {
        let seen = self.state & DB_VALID != 0;
        self.gen.wrapping_add(u8::from(seen && self.db != *db))
    }

    /// An entry not yet looked at in this transaction.
    pub(crate) const UNKNOWN: TxnDb = TxnDb {
        db: Db {
            pad: 0,
            flags: 0,
            depth: 0,
            branch_pages: 0,
            leaf_pages: 0,
            overflow_pages: 0,
            entries: 0,
            root: P_INVALID,
        },
        state: 0,
        gen: 0,
        seq: 0,
        key_cmp: Comparator::Memn,
        dup_cmp: None,
        name_id: 0,
    };
}

/// Fills `dbs` for a transaction that starts on snapshot `core_dbs`, as
/// `mdb_txn_renew0` does. The two core records come from the meta page.
/// Every other slot is looked at lazily.
pub(crate) fn init_txn_dbs(registry: &DbiRegistry, dbs: &mut Vec<TxnDb>, core_dbs: &[Db; 2]) {
    dbs.clear();
    for i in 0..CORE_DBS as usize {
        // Nobody can give the free DB another order, so only the main DB is
        // looked up.
        let plain = i == FREE_DBI as usize || registry.view(i).is_some();
        let (key_cmp, dup_cmp) = match plain {
            true => DbiRegistry::comparators(&DbiSlot::default(), i, core_dbs[i].flags),
            false => DbiRegistry::comparators(&registry.read()[i], i, core_dbs[i].flags),
        };
        dbs.push(TxnDb {
            db: core_dbs[i],
            state: if i == FREE_DBI as usize {
                DB_VALID
            } else {
                DB_VALID | DB_USRVALID
            },
            gen: 0,
            seq: registry.seq(i),
            key_cmp,
            dup_cmp,
            name_id: 0,
        });
    }
    dbs.resize(registry.capacity(), TxnDb::UNKNOWN);
}

/// Database names are C strings: arbitrary bytes without NUL. A name with
/// a NUL byte could not be opened by a C process (`EINVAL`).
pub(crate) fn check_db_name(name: &[u8]) -> Result<()> {
    if name.contains(&0) {
        return Err(Error::einval());
    }
    Ok(())
}

/// The key of the named database `name` in the main DB, after
/// [`check_db_name`].
///
/// In LMDB 0.9 it is the bytes of the name. In 1.0 it is the name with
/// its terminating NUL, which 1.0's `mdb_dbi_open` keeps
/// (`strlen(name) + 1` bytes, upstream commit e4cf950;
/// [`Layout::db_name_nul`]).
///
/// The registry and the transactions use this form throughout. So a 1.0
/// name is looked up, created, updated at commit and dropped with its
/// NUL.
pub(crate) fn db_name_key<'a>(layout: &Layout, name: &'a [u8]) -> Result<Cow<'a, [u8]>> {
    check_db_name(name)?;
    if !layout.db_name_nul {
        return Ok(Cow::Borrowed(name));
    }
    let mut key = Vec::with_capacity(name.len() + 1);
    key.extend_from_slice(name);
    key.push(0);
    Ok(Cow::Owned(key))
}

/// Outcome of looking a name up in the main DB.
pub(crate) enum NamedDb {
    /// An `F_SUBDATA` node with this record.
    Found(Db),
    /// No exact match.
    Missing,
}

impl TxnCore<'_> {
    /// `TXN_DBI_EXIST(txn, dbi, validity)` plus `TXN_DBI_CHANGED`: returns
    /// the entry of this transaction for `dbi`. The first time, it takes a
    /// stale view of the slot of the environment. Returns `EINVAL` if the
    /// handle is not valid, and `MDB_BAD_DBI` if it was closed or reused
    /// since.
    #[inline]
    pub(crate) fn dbi_entry(&self, dbi: Dbi, validity: u8) -> Result<TxnDb> {
        let i = dbi.0 as usize;
        let registry = &self.env.dbis;
        let mut entry = *self.dbs.borrow().get(i).ok_or_else(Error::einval)?;
        if entry.state == 0 {
            entry = self.first_use(i)?;
        }
        if entry.state & validity == 0 {
            return Err(Error::einval());
        }
        if entry.seq != registry.seq(i) {
            return Err(MdbError::BadDbi.into());
        }
        Ok(entry)
    }

    /// [`Self::dbi_entry`] without copying the entry out: the same checks,
    /// in the same order, with the same errors.
    ///
    /// This is for the write operations, which read what they need of the
    /// entry afterwards ([`Self::fresh_order`]). A copy of the whole
    /// entry, returned through memory, was a measurable part of every
    /// put.
    #[inline]
    pub(crate) fn check_dbi(&self, dbi: Dbi, validity: u8) -> Result<()> {
        let i = dbi.0 as usize;
        let (mut state, mut seq) = self
            .dbs
            .borrow()
            .get(i)
            .map(|e| (e.state, e.seq))
            .ok_or_else(Error::einval)?;
        if state == 0 {
            let entry = self.first_use(i)?;
            (state, seq) = (entry.state, entry.seq);
        }
        if state & validity == 0 {
            return Err(Error::einval());
        }
        if seq != self.env.dbis.seq(i) {
            return Err(MdbError::BadDbi.into());
        }
        Ok(())
    }

    /// For a `dbi` that [`Self::check_dbi`] accepted: the refresh of
    /// [`Self::refreshed`], then the persistent flags of the record and
    /// its duplicate order ([`TxnDb::dup_order`]).
    #[inline]
    pub(crate) fn fresh_order(&self, dbi: Dbi) -> Result<(u16, Option<Comparator>)> {
        let i = dbi.0 as usize;
        let entry = {
            let dbs = self.dbs.borrow();
            let entry = dbs.get(i).ok_or_else(Error::einval)?;
            if entry.state & DB_STALE == 0 {
                return Ok((entry.db.flags, entry.dup_order()));
            }
            *entry
        };
        let entry = self.refresh_stale(i, entry)?;
        Ok((entry.db.flags, entry.dup_order()))
    }

    /// The first use of DBI slot `i` in this transaction: take a stale
    /// view of the environment's slot (see [`Self::dbi_entry`]).
    #[cold]
    fn first_use(&self, i: usize) -> Result<TxnDb> {
        let registry = &self.env.dbis;
        let (flags, name_id, seq, (key_cmp, dup_cmp)) = match registry.view(i) {
            Some((flags, name_id, seq)) => {
                let order = DbiRegistry::comparators(&DbiSlot::default(), i, flags);
                (flags, name_id, seq, order)
            }
            None => {
                let slots = registry.read();
                let slot = slots.get(i).filter(|s| s.valid).ok_or_else(Error::einval)?;
                let order = DbiRegistry::comparators(slot, i, slot.flags);
                let id = slot.name.as_deref().map_or(0, name_id);
                (slot.flags, id, registry.seq(i), order)
            }
        };
        let entry = TxnDb {
            db: Db::empty(flags),
            state: DB_VALID | DB_USRVALID | DB_STALE,
            gen: self.dbs.borrow()[i].gen,
            seq,
            key_cmp,
            dup_cmp,
            name_id,
        };
        self.dbs.borrow_mut()[i] = entry;
        Ok(entry)
    }

    /// As [`Self::dbi_entry`], with a stale record refreshed from this
    /// transaction's snapshot of the main DB.
    #[inline]
    pub(crate) fn fresh_dbi(&self, dbi: Dbi, validity: u8) -> Result<TxnDb> {
        let entry = self.dbi_entry(dbi, validity)?;
        self.refreshed(dbi, entry)
    }

    /// The refresh of [`Self::fresh_dbi`], for an `entry` that
    /// [`Self::dbi_entry`] just returned.
    pub(crate) fn refreshed(&self, dbi: Dbi, entry: TxnDb) -> Result<TxnDb> {
        if entry.state & DB_STALE == 0 {
            return Ok(entry);
        }
        self.refresh_stale(dbi.0 as usize, entry)
    }

    /// The `DB_STALE` branch of `mdb_page_search`: re-read a named DB's
    /// record from the main DB of this snapshot.
    fn refresh_stale(&self, i: usize, mut entry: TxnDb) -> Result<TxnDb> {
        let name = {
            let slots = self.env.dbis.read();
            if entry.seq != self.env.dbis.seq(i) {
                return Err(MdbError::BadDbi.into());
            }
            slots
                .get(i)
                .and_then(|s| s.name.clone())
                .ok_or(MdbError::BadDbi)?
        };
        let db = match self.find_named_db(&name)? {
            NamedDb::Found(db) => db,
            NamedDb::Missing => return Err(MdbError::BadDbi.into()),
        };
        // The txn may not know this DBI, or another process may have dropped
        // and recreated the DB with other flags.
        if u32::from(entry.db.flags) & PERSISTENT_FLAGS != u32::from(db.flags) {
            return Err(MdbError::Incompatible.into());
        }
        entry.gen = entry.next_gen(&db);
        entry.db = db;
        entry.state &= !DB_STALE;
        self.dbs.borrow_mut()[i] = entry;
        Ok(entry)
    }

    /// Searches the main DB for `name` and returns its `MDB_db` record if
    /// it is a named DB.
    ///
    /// * `MDB_NOTFOUND` if the main DB is empty.
    /// * `Missing` if there is no exact match.
    /// * `MDB_INCOMPATIBLE` if the key holds plain data instead of a DB
    ///   record.
    pub(crate) fn find_named_db(&self, name: &[u8]) -> Result<NamedDb> {
        let main = self.dbs.borrow()[MAIN_DBI as usize];
        let mut mc = Cursor::new(main.db, main.key_cmp, 0, self.layout);
        self.find_named_db_at(&mut mc, name)
    }

    /// [`Self::find_named_db`] with `mc`, an unpositioned cursor on the
    /// main DB. The cursor is left where the search ends, as
    /// `mdb_cursor_set` with `MDB_SET` leaves the cursor of `mdb_dbi_open`
    /// (mdb.c 0.9 line 10020, 1.0 line 12356). That is on the record, or
    /// where `name` would be inserted in the leaf that the descent
    /// reached.
    pub(crate) fn find_named_db_at<'t>(
        &'t self,
        mc: &mut Cursor<'t>,
        name: &[u8],
    ) -> Result<NamedDb> {
        // mdb_cursor_set: a zero-length key (DB name) is invalid.
        if name.is_empty() {
            return Err(MdbError::BadValSize.into());
        }
        mc.page_search(self, Some(name), 0)?;
        let (found, exact) = mc.node_search(name)?;
        if !found || !exact {
            return Ok(NamedDb::Missing);
        }
        let leaf = mc.current_node()?;
        if leaf.flags() & (crate::format::node::F_DUPDATA | crate::format::node::F_SUBDATA)
            != crate::format::node::F_SUBDATA
        {
            return Err(MdbError::Incompatible.into());
        }
        let data = crate::core::cursor::node_read(self, leaf)?;
        Ok(NamedDb::Found(Db::read(data).ok_or(MdbError::Corrupted)?))
    }

    /// `mdb_dbi_open` without `MDB_CREATE`: the handle of an existing
    /// database. `None` names the main DB.
    pub(crate) fn open_db(&self, name: Option<&[u8]>) -> Result<Dbi> {
        let Some(name) = name else {
            return Ok(Dbi::MAIN);
        };
        let given = name;
        let key = db_name_key(self.layout, name)?;
        let name: &[u8] = &key;
        let registry = &self.env.dbis;
        let mut slots = registry.write();

        // Is the DB already open?
        let unused = match self.choose_slot(&slots, name) {
            SlotChoice::Open(i) => {
                let adopted = self.adopt_registration(&slots, i, name)?;
                drop(slots);
                if let Adopted::Look { view, published } = adopted {
                    match self.look_up_registered(i, name, view, published) {
                        Ok(true) => {}
                        Ok(false) => return Err(MdbError::NotFound.into()),
                        // Another thread closed the handle during the
                        // lookup. Start over with the slot as it is now.
                        Err(_) if !published && registry.seq_of(i) != view.seq => {
                            return self.open_db(Some(given));
                        }
                        Err(e) => return Err(e),
                    }
                }
                return Ok(Dbi(i as u32));
            }
            SlotChoice::Free(i) => Some(i),
            SlotChoice::Push => None,
            SlotChoice::Full => {
                // The database may still be open in a slot of this
                // transaction.
                return self
                    .reopen_live_view(&mut slots, name)
                    .ok_or_else(|| MdbError::DbsFull.into());
            }
        };
        if let Some(dbi) = self.reopen_live_view(&mut slots, name) {
            return Ok(dbi);
        }
        // Cannot mix named databases with some main DB flags.
        let main = self.dbs.borrow()[MAIN_DBI as usize];
        if u32::from(main.db.flags) & (MDB_DUPSORT | MDB_INTEGERKEY) != 0 {
            return Err(MdbError::NotFound.into());
        }
        let db = match self.find_named_db(name)? {
            NamedDb::Found(db) => db,
            NamedDb::Missing => return Err(MdbError::NotFound.into()),
        };

        // Register the handle in the environment and in this transaction.
        let slot = DbiSlot {
            name: Some(name.into()),
            flags: (u32::from(db.flags) & PERSISTENT_FLAGS) as u16,
            flags_from: self.snapshot_id(),
            valid: true,
            created_by: 0,
            custom_cmp: None,
            custom_dcmp: None,
        };
        let i = unused.unwrap_or(slots.len());
        slots.set(i, slot);
        let seq = registry.seqs[i].fetch_add(1, Ordering::SeqCst) + 1;
        let (key_cmp, dup_cmp) = DbiRegistry::comparators(&slots[i], i, db.flags);
        drop(slots);
        let mut dbs = self.dbs.borrow_mut();
        dbs[i] = TxnDb {
            db,
            state: DB_VALID | DB_USRVALID | DB_OPENED,
            seq,
            gen: dbs[i].next_gen(&db),
            key_cmp,
            dup_cmp,
            name_id: name_id(name),
        };
        Ok(Dbi(i as u32))
    }

    /// The txnid of the snapshot that this transaction began from.
    ///
    /// In a damaged file that can be the highest number there is. The id of a
    /// writer has then wrapped to 0.
    pub(crate) fn snapshot_id(&self) -> u64 {
        self.txnid.wrapping_sub(u64::from(self.is_writer()))
    }

    /// The [`name_id`] of the database that this transaction has changed
    /// through DBI slot `i`, if its view of the slot holds such changes.
    pub(crate) fn changes_in_slot(&self, i: usize) -> Option<u64> {
        let changed = DB_VALID | DB_DIRTY;
        let dbs = self.dbs.borrow();
        let e = dbs.get(i).filter(|e| e.state & changed == changed)?;
        Some(e.name_id)
    }

    /// Finds the slot for a handle of database `name`.
    ///
    /// C takes the slot that has the name, or else the first without one.
    /// But a slot without a name can still be needed. The changes of a
    /// transaction to a database are only in its view of the slot, and the
    /// commit writes them back from there. So these slots are passed over
    /// (`KNOWN_C_BUGS.md` row 89):
    ///
    /// * A slot in which this transaction has changed another database. The
    ///   handle was closed since.
    /// * A slot that is held for another database
    ///   ([`TxnCore::slot_held_for_other`]). Its drop is not final yet.
    ///
    /// A nested transaction may still take a held slot if the table is full
    /// and has no other. C can create a database in place of a dropped one
    /// then. If the transaction aborts, it gives the slot back
    /// ([`TxnCore::put_in_held_slot`]). Any other transaction is refused,
    /// because nothing would give the slot back in time.
    ///
    /// A slot that is held for `name` comes first. So the database does not
    /// get a second slot. If such a slot is in use, or is held for a second
    /// database too, a transaction other than the writer is refused for the
    /// same reason.
    pub(crate) fn choose_slot(&self, slots: &[DbiSlot], name: &[u8]) -> SlotChoice {
        let registry = &self.env.dbis;
        let id = name_id(name);
        let nested = self.writes.get().is_some_and(|w| !w.parents.is_empty());
        let reserved = registry.reserved_slot(id);
        let (mut own, mut free, mut held) = (None, None, None);
        for (i, slot) in slots.iter().enumerate().skip(CORE_DBS as usize) {
            match &slot.name {
                Some(n) if &**n == name => return SlotChoice::Open(i),
                Some(_) => continue,
                None => {}
            }
            if self.changes_in_slot(i).is_some_and(|changed| changed != id) {
                continue;
            }
            let for_other = self.slot_held_for_other(i, id);
            if reserved == Some(i) && (self.is_writer() || !for_other) {
                own.get_or_insert(i);
            } else if for_other {
                held.get_or_insert(i);
            } else {
                free.get_or_insert(i);
            }
        }
        if reserved.is_some() && own.is_none() && !self.is_writer() {
            return SlotChoice::Full;
        }
        if let Some(i) = own.or(free) {
            return SlotChoice::Free(i);
        }
        if slots.len() < registry.capacity() {
            return SlotChoice::Push;
        }
        match held.filter(|_| nested) {
            Some(i) => SlotChoice::Free(i),
            None => SlotChoice::Full,
        }
    }

    /// Whether DBI slot `i` is kept for a database other than the one with
    /// the [`name_id`] `id`. Either an ancestor of this transaction has
    /// changes to that database in its view of the slot, or a nested
    /// transaction dropped it and can still abort.
    pub(crate) fn slot_held_for_other(&self, i: usize, id: u64) -> bool {
        let held = |w: &Writes| w.held_slots.iter().any(|&(s, h)| s == i && h != id);
        self.writes.get().is_some_and(held) || self.env.dbis.is_reserved_for_other(i, id)
    }

    /// For the abort of a nested transaction, whose view of slot `i` is
    /// `view`: whether the transaction opened a database in a slot that is
    /// held for another one. The handle must be closed then, so that the
    /// other database can have the slot back. `lmdb.h` allows that for every
    /// handle that an aborted transaction opened.
    ///
    /// Returns the sequence number of the slot then.
    pub(crate) fn put_in_held_slot(&self, i: usize, view: &TxnDb) -> Option<u32> {
        if view.state & DB_VALID == 0 || !self.slot_held_for_other(i, view.name_id) {
            return None;
        }
        let (name, seq) = self.env.dbis.name_of(i)?;
        (name_id(&name) == view.name_id).then_some(seq)
    }

    /// Reopens `name` when it is not open in the environment but this
    /// transaction still has a view of it with changes. The view is then in a slot
    /// whose handle was closed under the transaction, by `drop_db` in a
    /// nested transaction or by `Environment::close_db`.
    ///
    /// Opening the name again must keep that view. Within a write
    /// transaction the DB record in the main DB is only written back at
    /// commit. Reading the record again would lose the changes of this
    /// transaction to the database. C does lose them (KNOWN_C_BUGS.md row
    /// 19).
    ///
    /// A view without changes does not count. It has nothing to lose, and it
    /// can be out of date. The database may have been dropped since through
    /// a handle in another slot.
    ///
    /// Registers the slot of the view again and returns its handle.
    /// `None` if the transaction has no such view.
    pub(crate) fn reopen_live_view(&self, slots: &mut SlotsGuard<'_>, name: &[u8]) -> Option<Dbi> {
        let id = name_id(name);
        let mut dbs = self.dbs.borrow_mut();
        let i = (CORE_DBS as usize..dbs.len()).find(|&i| {
            let e = &dbs[i];
            e.state & (DB_VALID | DB_DIRTY) == DB_VALID | DB_DIRTY
                && e.name_id == id
                && slots.get(i).is_none_or(|s| s.name.is_none())
        })?;
        let e = &mut dbs[i];
        let slot = DbiSlot {
            name: Some(name.into()),
            flags: (u32::from(e.db.flags) & PERSISTENT_FLAGS) as u16,
            flags_from: self.snapshot_id(),
            valid: e.state & (DB_NEW | DB_NEW_ABOVE) == 0,
            created_by: self.txnid,
            custom_cmp: None,
            custom_dcmp: None,
        };
        if i > slots.len() {
            return None;
        }
        slots.set(i, slot);
        e.seq = self.env.dbis.bump_seq(i);
        e.state |= DB_OPENED;
        Some(Dbi(i as u32))
    }

    /// Finds out what this transaction knows of `name`, which is open in the
    /// environment in slot `i`. `slots` is the locked handle table.
    ///
    /// The transaction may have a usable view of the same database from
    /// an earlier generation of the slot. That happens when the handle
    /// was closed by `drop_db` in a nested transaction that aborted, or
    /// was registered again by a nested transaction. If that view holds
    /// changes, it carries over to the current generation. C gets the same
    /// effect from the nested transaction, which updates the `mt_dbiseqs` of
    /// its parent.
    ///
    /// In every other case the result is a new view. The caller must look the
    /// database up with [`TxnCore::look_up_registered`]. The view names the
    /// generation of the slot that has `name`, because the table is still
    /// locked here. A handle that is closed or reused later is therefore
    /// noticed.
    ///
    /// A view of another name can hold changes of this transaction
    /// ([`TxnCore::changes_in_slot`]). Another transaction took the slot
    /// after the handle was closed. Forgetting the view would lose the
    /// changes, so the result is `MDB_BAD_DBI`. The commit fails with the
    /// same error.
    pub(crate) fn adopt_registration(
        &self,
        slots: &[DbiSlot],
        i: usize,
        name: &[u8],
    ) -> Result<Adopted> {
        let seq = self.env.dbis.seq(i);
        let id = name_id(name);
        let mut dbs = self.dbs.borrow_mut();
        let e = &mut dbs[i];
        if e.state & DB_VALID != 0 && e.name_id == id {
            if e.state & DB_DIRTY != 0 {
                e.seq = seq;
                return Ok(Adopted::Live);
            }
            if e.seq == seq && e.state & DB_STALE == 0 {
                return Ok(Adopted::Live);
            }
        }
        if e.state & (DB_VALID | DB_DIRTY) == DB_VALID | DB_DIRTY {
            return Err(MdbError::BadDbi.into());
        }
        let slot = &slots[i];
        let (key_cmp, dup_cmp) = DbiRegistry::comparators(slot, i, slot.flags);
        Ok(Adopted::Look {
            view: TxnDb {
                db: Db::empty(slot.flags),
                state: DB_VALID | DB_USRVALID | DB_STALE,
                seq,
                gen: e.gen,
                key_cmp,
                dup_cmp,
                name_id: id,
            },
            published: slot.valid,
        })
    }

    /// Looks up `name` in the main DB for `view`, which
    /// [`TxnCore::adopt_registration`] made for slot `i`. If the database is
    /// there, the view becomes that of this transaction, and the result is
    /// `true`. The result is `false` if the snapshot has no such database.
    ///
    /// C does not look. It returns the handle, and the first use fails. Two
    /// mistakes came from that. A handle could name another database by the
    /// time of its first use. And `MDB_CREATE` did not create a database that
    /// was only open for an old snapshot (`KNOWN_C_BUGS.md` row 99).
    ///
    /// `published` is unset while the writer that created the database has
    /// not committed. Another transaction can then only know a database of
    /// that name from before. It has other contents, so the handle cannot
    /// stand for both, and the result is `MDB_BAD_DBI`. If the writer
    /// committed just now, the handle is opened for everyone here
    /// ([`DbiRegistry::publish_committed`]).
    ///
    /// The record can have other flags than the handle, if the database was
    /// created again. The handle then gets the flags of the newer snapshot
    /// ([`DbiRegistry::renew_flags`]). In a transaction with an older snapshot
    /// the handle is returned as in C, and its uses fail with
    /// `MDB_INCOMPATIBLE`.
    pub(crate) fn look_up_registered(
        &self,
        i: usize,
        name: &[u8],
        mut view: TxnDb,
        published: bool,
    ) -> Result<bool> {
        let db = match self.find_named_db(name) {
            Ok(NamedDb::Found(db)) => db,
            Ok(NamedDb::Missing) => return Ok(false),
            Err(e) if e.not_found() => return Ok(false),
            Err(e) => return Err(e),
        };
        if !published && !self.env.dbis.publish_committed(i, view.seq, self.txnid) {
            return Err(MdbError::BadDbi.into());
        }
        let mut same = u32::from(view.db.flags) & PERSISTENT_FLAGS == u32::from(db.flags);
        if !same {
            let (own, newest) = (self.snapshot_id(), self.env.published_txnid());
            let registry = &self.env.dbis;
            if let Some(order) = registry.renew_flags(i, view.seq, db.flags, own, newest) {
                (view.key_cmp, view.dup_cmp) = order;
                same = true;
            }
        }
        let mut dbs = self.dbs.borrow_mut();
        if same {
            view.db = db;
            view.state &= !DB_STALE;
            view.gen = dbs[i].next_gen(&db);
        }
        dbs[i] = view;
        Ok(true)
    }

    /// `mdb_set_compare` or `mdb_set_dupsort` called with a transaction.
    /// Installs `cmp` for the handle, which is environment-wide as C's
    /// `me_dbxs` is, and uses it in this transaction from now on.
    pub(crate) fn set_comparator(&self, db: Dbi, cmp: Option<CmpFn>, dup: bool) -> Result<()> {
        let entry = self.dbi_entry(db, DB_USRVALID)?;
        let i = db.0 as usize;
        let registry = &self.env.dbis;
        let mut slots = registry.write();
        // Checked again under the lock. Another thread may have closed the
        // handle, and another database may have the slot now.
        if entry.seq != registry.seq(i) {
            return Err(MdbError::BadDbi.into());
        }
        let slot = slots.slot_mut(i).ok_or_else(Error::einval)?;
        if dup {
            slot.custom_dcmp = cmp;
        } else {
            slot.custom_cmp = cmp;
        }
        let (key_cmp, dup_cmp) = DbiRegistry::comparators(slot, i, entry.db.flags);
        drop(slots);
        let mut dbs = self.dbs.borrow_mut();
        dbs[i].key_cmp = key_cmp;
        dbs[i].dup_cmp = dup_cmp;
        Ok(())
    }

    /// The key and duplicate-data comparators this transaction uses for
    /// `db` (`mdb_cmp` / `mdb_dcmp`).
    pub(crate) fn comparators(&self, db: Dbi) -> Result<(Comparator, Option<Comparator>)> {
        let entry = self.dbi_entry(db, DB_VALID)?;
        Ok((entry.key_cmp, entry.dup_cmp))
    }

    /// `mdb_dbi_flags`: the persistent flags of a user DB.
    pub(crate) fn db_flags(&self, dbi: Dbi) -> Result<DatabaseFlags> {
        let entry = self.dbi_entry(dbi, DB_USRVALID)?;
        Ok(DatabaseFlags::from_bits_retain(
            u32::from(entry.db.flags) & PERSISTENT_FLAGS,
        ))
    }

    /// `mdb_stat` for a database of this transaction.
    pub(crate) fn db_stat(&self, dbi: Dbi) -> Result<Stat> {
        let entry = self.fresh_dbi(dbi, DB_VALID)?;
        Ok(Stat::from_db(self.env.page_size(), &entry.db))
    }
}

#[cfg(test)]
mod tests {
    use crate::core::{Environment, Transaction};
    use crate::error::{Error, MdbError};
    use crate::flags::{DatabaseFlags, EnvironmentFlags};

    fn code(e: Error) -> i32 {
        e.to_err_code()
    }

    /// A database is dropped, and created again with other flags. Its handle
    /// is open meanwhile, for a reader of the old snapshot. A new reader that
    /// begins when the commit has published its txnid, and has not finished
    /// its handles, can use the database.
    #[test]
    fn a_recreated_database_has_its_flags_at_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let env = Environment::builder().max_dbs(4).open(dir.path()).unwrap();
        let create = DatabaseFlags::CREATE;
        let a = env.create_db(Some("a"), create).unwrap();
        let old = env.begin_ro_txn().unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.drop_db(a).unwrap();
        txn.commit().unwrap();
        old.open_db(Some("a")).unwrap();
        let dup = DatabaseFlags::DUP_SORT;

        // A commit that fails leaves the handle as it was.
        let mut txn = env.begin_rw_txn().unwrap();
        txn.create_db(Some("a"), create | dup).unwrap();
        env.fail_next_meta_sync(5);
        assert!(txn.write_meta().is_err());
        let a = old.open_db(Some("a")).unwrap();
        assert_eq!(old.stat(a).unwrap().entries, 0);
        drop(txn);
        drop(old);
        drop(env);

        let env = Environment::builder().max_dbs(4).open(dir.path()).unwrap();
        let a = env.create_db(Some("b"), create).unwrap();
        let old = env.begin_ro_txn().unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.drop_db(a).unwrap();
        txn.commit().unwrap();
        old.open_db(Some("b")).unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.create_db(Some("b"), create | dup).unwrap();
        assert!(txn.prepare0().unwrap());
        txn.write_meta().unwrap();
        let new = env.begin_ro_txn().unwrap();
        let b = new.open_db(Some("b")).unwrap();
        assert_eq!(new.stat(b).unwrap().entries, 0);
        assert_eq!(new.db_flags(b).unwrap(), dup);
        drop(new);
        txn.end(true);
    }

    /// Names are validated as C validates keys in `mdb_dbi_open`.
    ///
    /// * The empty name fails in `mdb_cursor_set` with `MDB_BAD_VALSIZE`,
    ///   on open and on create.
    /// * A name longer than the maximum key size is simply not found on
    ///   open. On create, the put of the record fails with
    ///   `MDB_BAD_VALSIZE`.
    #[test]
    fn empty_and_too_long_names() {
        let dir = tempfile::tempdir().unwrap();
        let env = Environment::builder()
            .max_dbs(4)
            .flags(EnvironmentFlags::NO_SYNC)
            .open(dir.path())
            .unwrap();
        let bad = MdbError::BadValSize.to_err_code();
        let long = vec![b'n'; 512];
        let max = vec![b'm'; 511];
        for populated in [false, true] {
            let mut txn = env.begin_rw_txn().unwrap();
            assert_eq!(code(txn.open_db(Some("")).unwrap_err()), bad);
            assert_eq!(code(txn.open_db_bytes(Some(b"")).unwrap_err()), bad);
            assert_eq!(
                code(txn.create_db(Some(""), DatabaseFlags::CREATE).unwrap_err()),
                bad
            );
            assert_eq!(
                code(
                    txn.create_db_bytes(Some(b""), DatabaseFlags::CREATE)
                        .unwrap_err()
                ),
                bad
            );
            assert!(txn.open_db_bytes(Some(&long)).unwrap_err().not_found());
            assert_eq!(
                code(
                    txn.create_db_bytes(Some(&long), DatabaseFlags::CREATE)
                        .unwrap_err()
                ),
                bad
            );
            // The longest valid name works.
            if populated {
                txn.create_db_bytes(Some(&max), DatabaseFlags::CREATE)
                    .unwrap();
            }
            txn.commit().unwrap();
            let ro = env.begin_ro_txn().unwrap();
            assert_eq!(code(ro.open_db(Some("")).unwrap_err()), bad);
            assert_eq!(code(ro.open_db_bytes(Some(b"")).unwrap_err()), bad);
            assert!(ro.open_db_bytes(Some(&long)).unwrap_err().not_found());
            assert_eq!(ro.open_db_bytes(Some(&max)).is_ok(), populated);
        }
        // NUL bytes cannot be part of a C name.
        let mut txn = env.begin_rw_txn().unwrap();
        let e = txn
            .create_db_bytes(Some(b"a\0b"), DatabaseFlags::CREATE)
            .unwrap_err();
        assert_eq!(code(e), libc::EINVAL);
        // Non-UTF-8 names are fine.
        let db = txn
            .create_db_bytes(Some(b"\xff\xfe"), DatabaseFlags::CREATE)
            .unwrap();
        txn.commit().unwrap();
        let ro = env.begin_ro_txn().unwrap();
        assert_eq!(ro.open_db_bytes(Some(b"\xff\xfe")).unwrap(), db);
    }

    /// The view of a slot is always that of one moment, while another thread
    /// changes the table.
    #[test]
    fn a_view_is_never_half_changed() {
        use super::{name_id, DbiRegistry, DbiSlot, Ordering, CORE_DBS};

        let registry = DbiRegistry::new(1);
        let i = CORE_DBS as usize;
        let names = [&b"a"[..], &b"b"[..]];
        let put = |n: usize| {
            let mut slots = registry.write();
            let slot = DbiSlot {
                name: Some(names[n % 2].into()),
                flags: (n % 2) as u16,
                valid: true,
                ..DbiSlot::default()
            };
            slots.set(i, slot);
            // An even number goes with "a", an odd one with "b".
            registry.seqs[i].store(n as u32, Ordering::SeqCst);
        };
        put(0);
        assert_eq!(registry.view(i), Some((0, name_id(b"a"), 0)));
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            for _ in 0..2 {
                s.spawn(|| {
                    while !done.load(Ordering::Relaxed) {
                        if let Some((flags, id, seq)) = registry.view(i) {
                            assert_eq!(u32::from(flags), seq % 2);
                            assert_eq!(id, name_id(names[seq as usize % 2]));
                        }
                    }
                });
            }
            for n in 1..100_000 {
                put(n);
            }
            done.store(true, Ordering::Relaxed);
        });
        // A slot that is not open for everyone, or that has a comparison
        // function of the program, has no view.
        registry.write().slot_mut(i).unwrap().valid = false;
        assert_eq!(registry.view(i), None);
        registry.write().slot_mut(i).unwrap().valid = true;
        assert!(registry.view(i).is_some());
        registry.write().slot_mut(i).unwrap().custom_cmp = Some(|a, b| a.cmp(b));
        assert_eq!(registry.view(i), None);
    }
}
