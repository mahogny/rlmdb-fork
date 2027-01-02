//! Lifetime erasure: the one place where Rust's borrow structure is
//! replaced by C's "do not use X after Y" rules.
//!
//! In [`rlmdb::core`] a [`RoTxn<'env>`] borrows its [`Environment`], and a
//! [`RoCursor<'txn>`] borrows its transaction. In C all three are separate
//! heap objects, and the *caller* manages their lifetimes. This module
//! stores the borrowing values with their lifetimes set to `'static`. The
//! rules below make that sound.
//!
//! # The rules
//!
//! 1. **Environment outlives transactions.** The [`Environment`] lives
//!    inside a heap-allocated `MDB_env`. Only `mdb_env_close` frees it.
//!    `lmdb.h` requires all transactions to be ended before that call.
//!    Closing an environment with live transactions is undefined
//!    behaviour in C too. [`ErasedRoTxn::begin`] is `unsafe` with that
//!    contract.
//! 2. **Transactions do not move.** A read transaction is stored in the
//!    [`RoTxnSpace`] of its `MDB_txn`, which is on the heap. It is owned
//!    through a raw pointer. Cursors can therefore hold references into
//!    it while the owning `MDB_txn` is accessed through shared references
//!    only. The transaction is dropped before the handle is turned back
//!    into a box, because a box claims its memory for itself.
//! 3. **Cursors die before their transaction ends.** [`ErasedRoTxn::cursor`]
//!    is `unsafe`. Its caller, the `MDB_txn` handle, must drop every
//!    cursor it created before it resets or drops the transaction.
//!    `MDB_txn` keeps a list of its cursors for exactly this purpose
//!    (`MDB_txn::release_cursors`).
//! 4. **Write transactions need no cursor borrows.** A write transaction
//!    ([`ErasedRwTxn`]) is boxed too. Its cursors are handles into the
//!    transaction ([`rlmdb::CursorId`]), not borrows. So nothing refers
//!    to the transaction except through its owning `MDB_txn`.
//!
//!    After `mdb_txn_prepare` the transaction is an [`ErasedPreparedTxn`].
//!    It holds the writer lock of the environment as the write
//!    transaction did, and nothing else.
//! 5. **A parent is untouched while its child lives.** A nested write
//!    transaction borrows its parent mutably.
//!    [`ErasedRwTxn::begin_nested`] is `unsafe`. The `MDB_txn` of the
//!    parent refuses every access to the parent with `MDB_BAD_TXN`, as
//!    C's `MDB_TXN_HAS_CHILD` does. It also ends the child before the
//!    parent (`MDB_txn::child`).
//!
//! Nothing here hands out `'static` references. Values read through an
//! erased transaction or cursor borrow the erased handle itself.

use rlmdb::{Dbi, Environment, PreparedTxn, ReusableRoTxn, RoCursor, RoTxn, RwTxn, Transaction};
use std::cell::UnsafeCell;
use std::ffi::c_uint;
use std::mem::MaybeUninit;
use std::ptr::NonNull;

/// The memory for the read transaction of an `MDB_txn`. C also allocates a
/// transaction once, and uses the memory again after `mdb_txn_reset`.
///
/// It is empty at first. An [`ErasedRoTxn`] fills it, and owns what is in it.
pub(crate) struct RoTxnSpace(UnsafeCell<MaybeUninit<ReusableRoTxn<'static>>>);

impl RoTxnSpace {
    /// Memory without a transaction.
    pub(crate) fn empty() -> RoTxnSpace {
        RoTxnSpace(UnsafeCell::new(MaybeUninit::uninit()))
    }
}

/// An active read transaction at a stable address, in a [`RoTxnSpace`].
pub(crate) struct ErasedRoTxn(StoredRoTxn);

/// A read transaction in a [`RoTxnSpace`], active or reset.
struct StoredRoTxn {
    txn: NonNull<ReusableRoTxn<'static>>,
}

impl Drop for StoredRoTxn {
    /// `mdb_txn_abort`.
    fn drop(&mut self) {
        // SAFETY: `ErasedRoTxn::store` put a transaction there, and `self` is
        // its only owner. No cursor refers to it any more (rule 3).
        unsafe { self.txn.drop_in_place() };
    }
}

impl ErasedRoTxn {
    /// Begins a read transaction in `space`, for `mdb_txn_begin` with
    /// `MDB_RDONLY`.
    ///
    /// # Safety
    ///
    /// * `env` must stay alive and must not move until the returned value
    ///   has been dropped, and anything derived from it too.
    /// * The same holds for `space`. No other transaction may be in it.
    pub(crate) unsafe fn begin(
        env: &Environment,
        space: &RoTxnSpace,
    ) -> rlmdb::Result<ErasedRoTxn> {
        let txn = env.begin_ro_txn()?;
        // SAFETY: only the lifetime changes. The caller guarantees that
        // the environment outlives the transaction (rule 1).
        let txn = unsafe { std::mem::transmute::<RoTxn<'_>, RoTxn<'static>>(txn) };
        // SAFETY: the caller guarantees what `store` needs.
        Ok(unsafe { ErasedRoTxn::store(txn, space) })
    }

    /// Moves `txn` into `space`.
    ///
    /// # Safety
    ///
    /// `space` must stay alive and must not move until the returned value has
    /// been dropped. No other transaction may be in it.
    unsafe fn store(txn: RoTxn<'static>, space: &RoTxnSpace) -> ErasedRoTxn {
        // SAFETY: the pointer comes from a reference, so it is valid and not
        // null. The memory is in an UnsafeCell, so it may be written. Nobody
        // else uses it, because no other transaction is in it.
        let txn = unsafe { NonNull::from((*space.0.get()).write(ReusableRoTxn::new(txn))) };
        ErasedRoTxn(StoredRoTxn { txn })
    }

    /// The transaction. Slices read through it borrow `self`.
    #[inline]
    pub(crate) fn txn(&self) -> &RoTxn<'static> {
        // SAFETY: self owns the transaction in the space. It is accessed
        // mutably only in `reset`, `renew` and Drop, which take `self` by
        // value or mutably. The space outlives self, see `store`.
        let txn = unsafe { self.0.txn.as_ref() };
        // It is active: `store` and `renew` return it so.
        txn.txn().expect("an active transaction")
    }

    /// Makes a cursor over `dbi`, for `mdb_cursor_open` and
    /// `mdb_cursor_renew`.
    ///
    /// # Safety
    ///
    /// The returned cursor must be dropped before `self` is dropped or
    /// [`reset`](Self::reset) (rule 3).
    pub(crate) unsafe fn cursor(&self, dbi: Dbi) -> rlmdb::Result<ErasedRoCursor> {
        let cursor = self.txn().cursor(dbi)?;
        // SAFETY: the cursor borrows the stored transaction. That
        // transaction does not move (rule 2). Per the caller's guarantee,
        // it outlives the cursor.
        let cursor = unsafe { std::mem::transmute::<RoCursor<'_>, RoCursor<'static>>(cursor) };
        Ok(ErasedRoCursor { cursor })
    }

    /// `mdb_txn_reset`: releases the snapshot and keeps the reader slot. The
    /// transaction stays in its space.
    pub(crate) fn reset(mut self) -> ErasedInactiveTxn {
        // SAFETY: self owns the transaction, and is given by value. So nobody
        // else refers to it: slices borrow self, and no cursor is left
        // (rule 3).
        unsafe { self.0.txn.as_mut() }.reset();
        ErasedInactiveTxn(self.0)
    }
}

/// A read transaction after `mdb_txn_reset`. It owns a reader slot, and the
/// space of the transaction.
pub(crate) struct ErasedInactiveTxn(StoredRoTxn);

impl ErasedInactiveTxn {
    /// `mdb_txn_renew`, in place. On failure the reader slot is released and
    /// the space is empty again.
    pub(crate) fn renew(mut self) -> rlmdb::Result<ErasedRoTxn> {
        // The environment is the one the transaction was begun on. It is
        // still alive, by the contract of `ErasedRoTxn::begin`.
        //
        // SAFETY: self owns the transaction, and nobody can have a reference
        // to one that was reset, see `ErasedRoTxn::reset`.
        unsafe { self.0.txn.as_mut() }.renew()?;
        Ok(ErasedRoTxn(self.0))
    }
}

/// A read cursor whose transaction is an [`ErasedRoTxn`].
pub(crate) struct ErasedRoCursor {
    cursor: RoCursor<'static>,
}

impl ErasedRoCursor {
    /// `mdb_cursor_get`. Returned slices borrow `self`.
    pub(crate) fn get<'a>(
        &'a mut self,
        key: Option<&[u8]>,
        data: Option<&[u8]>,
        op: rlmdb::CursorOp,
    ) -> rlmdb::Result<Option<(&'a [u8], &'a [u8])>> {
        // MDB_NEXT and MDB_PREV, the steps of a scan, are the most common
        // calls. `next` and `prev` do what `get` does for them, but
        // without the dispatch on the operation.
        //
        // The test is here and not in `RoCursor::get`. There it slowed the
        // other operations down by as much as it saved.
        match op {
            rlmdb::CursorOp::Next => self.cursor.next(),
            rlmdb::CursorOp::Prev => self.cursor.prev(),
            _ => self.cursor.get(key, data, op),
        }
    }

    /// The persistent flags of the cursor's database.
    pub(crate) fn db_flags(&self) -> c_uint {
        self.cursor.db_flags().bits()
    }

    /// `mdb_cursor_count`.
    pub(crate) fn count(&mut self) -> rlmdb::Result<u64> {
        self.cursor.count()
    }

    /// Whether the cursor is positioned. C's `C_INITIALIZED`.
    pub(crate) fn is_initialized(&self) -> bool {
        self.cursor.is_initialized()
    }

    /// Whether the item at the cursor has duplicates (`F_DUPDATA`).
    pub(crate) fn current_has_dups(&self) -> bool {
        self.cursor.current_has_dups()
    }

    /// Whether the cursor is on the record of a named database, for
    /// `mdb_cursor_is_db` of LMDB 1.0.
    pub(crate) fn current_is_db(&self) -> bool {
        self.cursor.is_db()
    }
}

/// An active write transaction, boxed at a stable address. `mdb_txn_begin`
/// without `MDB_RDONLY` begins one.
pub(crate) struct ErasedRwTxn {
    txn: Box<RwTxn<'static>>,
}

impl ErasedRwTxn {
    /// Begins a write transaction, for `mdb_txn_begin(env, NULL, 0)`. The
    /// call waits for the writer lock.
    ///
    /// # Safety
    ///
    /// As for [`ErasedRoTxn::begin`], `env` must stay alive and must not
    /// move until the returned value has been dropped.
    pub(crate) unsafe fn begin(env: &Environment) -> rlmdb::Result<ErasedRwTxn> {
        let txn = env.begin_rw_txn()?;
        // SAFETY: only the lifetime changes. The caller guarantees that
        // the environment outlives the transaction (rule 1).
        let txn = unsafe { std::mem::transmute::<RwTxn<'_>, RwTxn<'static>>(txn) };
        Ok(ErasedRwTxn { txn: Box::new(txn) })
    }

    /// Begins a transaction nested in this one, for
    /// `mdb_txn_begin(env, parent, 0)`.
    ///
    /// # Safety
    ///
    /// `self` must not be used, moved or dropped until the returned child
    /// has been dropped (rule 5).
    pub(crate) unsafe fn begin_nested(&mut self) -> rlmdb::Result<ErasedRwTxn> {
        let child = self.txn.begin_nested_txn()?;
        // SAFETY: only the lifetime changes. The child borrows the boxed
        // parent. The parent does not move. Per the caller's guarantee, it
        // is neither used nor dropped while the child exists.
        let child = unsafe { std::mem::transmute::<RwTxn<'_>, RwTxn<'static>>(child) };
        Ok(ErasedRwTxn {
            txn: Box::new(child),
        })
    }

    /// The transaction, for reading. Slices read through it borrow `self`.
    pub(crate) fn txn(&self) -> &RwTxn<'static> {
        &self.txn
    }

    /// The transaction, for writing.
    pub(crate) fn txn_mut(&mut self) -> &mut RwTxn<'static> {
        &mut self.txn
    }

    /// `mdb_txn_commit`. On failure the transaction is aborted.
    pub(crate) fn commit(self) -> rlmdb::Result<()> {
        self.txn.commit()
    }

    /// Aborts the transaction but leaves the writer mutex of the lock file
    /// locked. Used when `mdb_txn_commit` runs on another thread than the
    /// one that owns that mutex. See [`RwTxn::abort_leaving_writer_mutex`].
    pub(crate) fn abort_leaving_writer_mutex(self) {
        (*self.txn).abort_leaving_writer_mutex();
    }

    /// `mdb_txn_prepare` of a top-level transaction without a child. On
    /// failure the transaction is aborted.
    pub(crate) fn prepare(self) -> rlmdb::Result<ErasedPreparedTxn> {
        // The transaction moves out of its box. Nothing refers to it: see
        // rule 4, and it has no child.
        let txn = Box::new((*self.txn).prepare()?);
        Ok(ErasedPreparedTxn { txn })
    }
}

/// A write transaction after `mdb_txn_prepare`, see [`RwTxn::prepare`]. It
/// holds the writer lock until it is committed or aborted. Dropping it
/// aborts it.
pub(crate) struct ErasedPreparedTxn {
    txn: Box<PreparedTxn<'static>>,
}

impl ErasedPreparedTxn {
    /// The prepared transaction. It gives its DBI checks and its DBI
    /// table, for the calls that C still serves.
    pub(crate) fn txn(&self) -> &PreparedTxn<'static> {
        &self.txn
    }

    /// `mdb_txn_commit` of a prepared transaction. On failure it is
    /// aborted.
    pub(crate) fn commit(self) -> rlmdb::Result<()> {
        self.txn.commit()
    }

    /// The same as [`ErasedRwTxn::abort_leaving_writer_mutex`], for a
    /// prepared transaction.
    pub(crate) fn abort_leaving_writer_mutex(self) {
        (*self.txn).abort_leaving_writer_mutex();
    }
}
