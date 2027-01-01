/* mdb_txn_commit2 (LMDB 0.9.38 and 1.0.4): a commit with flags.
 *
 *   capi_commit2 <scratch-dir> [nolock]
 *
 * The program is built four times: against C LMDB 0.9 and 1.0, the
 * oracles, and against rlmdb's 0.9 and 1.0 libraries (-DLMDB_RUST). Each
 * library creates environments of its own format. Every build must pass
 * the same checks.
 *
 * With "nolock", the environment has no lock file (MDB_NOLOCK).
 *
 * RUST_ONLY() marks what C cannot run:
 *
 *   - a second use of a transaction that a failed prepare ended, where C
 *     1.0 frees memory that it does not own (KNOWN_C_BUGS.md row 61);
 *   - MDB_TXN_PREPARE with the library of C 0.9, which has no such flag.
 *
 * Prints "capi_commit2: N checks, F failures" and exits 1 on failures.
 */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
/* mkdir; its Windows form (tests/compat). */
#include "../../../tests/compat/posix_compat.h"
#include "lmdb.h"

static int checks, failures;

#define CHECK(cond) do { checks++; if (!(cond)) { failures++; \
	fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); } } while (0)
#define RC(expr, expected) do { int rc_ = (expr), ex_ = (expected); checks++; \
	if (rc_ != ex_) { failures++; \
		fprintf(stderr, "%s:%d: %s returned %d (%s), expected %d (%s)\n", \
			__FILE__, __LINE__, #expr, rc_, mdb_strerror(rc_), ex_, mdb_strerror(ex_)); \
	} } while (0)
#define OK(expr) RC(expr, 0)

#ifdef LMDB_RUST
#define RUST_ONLY(stmt) do { stmt; } while (0)
#else
#define RUST_ONLY(stmt) do { } while (0)
#endif

static MDB_env *env;
static MDB_dbi dbi;

static MDB_val sv(const char *s)
{
	MDB_val v;
	v.mv_size = strlen(s);
	v.mv_data = (void *)s;
	return v;
}

static int put(MDB_txn *txn, const char *k, const char *d)
{
	MDB_val key = sv(k), data = sv(d);
	return mdb_put(txn, dbi, &key, &data, 0);
}

static int get(MDB_txn *txn, const char *k)
{
	MDB_val key = sv(k), data;
	return mdb_get(txn, dbi, &key, &data);
}

/* Whether a new read transaction finds k. */
static int committed(const char *k)
{
	MDB_txn *txn;
	int rc;
	OK(mdb_txn_begin(env, NULL, MDB_RDONLY, &txn));
	rc = get(txn, k);
	CHECK(rc == 0 || rc == MDB_NOTFOUND);
	mdb_txn_abort(txn);
	return rc == 0;
}

/* Puts until the map is full. The transaction can then only end. */
static void fail_txn(MDB_txn *txn)
{
	static char big[2000];
	MDB_val key, data;
	char k[16];
	int i, rc = 0;
	memset(big, 'x', sizeof(big));
	for (i = 0; i < 10000 && !rc; i++) {
		snprintf(k, sizeof(k), "%08d", i);
		key = sv(k);
		data.mv_size = sizeof(big);
		data.mv_data = big;
		rc = mdb_put(txn, dbi, &key, &data, 0);
	}
	RC(rc, MDB_MAP_FULL);
}

/* Without a failure, every flag value that does not prepare is a plain
 * commit, which frees the handle. */
static void test_success(void)
{
	static const unsigned flags[] = { 0, MDB_TXN_KEEP, 0x1, 0xffffff3fu, 0xffffff7fu };
	MDB_txn *txn, *child;
	MDB_cursor *cur;
	char k[16];
	size_t i;

	RC(mdb_txn_commit2(NULL, 0), EINVAL);
	RC(mdb_txn_commit2(NULL, MDB_TXN_KEEP), EINVAL);
	for (i = 0; i < sizeof(flags) / sizeof(flags[0]); i++) {
		snprintf(k, sizeof(k), "ok%d", (int)i);
		OK(mdb_txn_begin(env, NULL, 0, &txn));
		OK(put(txn, k, "1"));
		/* Freed with the transaction. */
		OK(mdb_cursor_open(txn, dbi, &cur));
		OK(mdb_txn_commit2(txn, flags[i]));
		CHECK(committed(k));

		/* A nested transaction, and a parent with an active child. */
		OK(mdb_txn_begin(env, NULL, 0, &txn));
		OK(mdb_txn_begin(env, txn, 0, &child));
		OK(put(child, k, "2"));
		OK(mdb_cursor_open(child, dbi, &cur));
		OK(mdb_txn_commit2(child, flags[i]));
		OK(get(txn, k));
		OK(mdb_txn_begin(env, txn, 0, &child));
		OK(put(child, "child", "2"));
		OK(mdb_txn_commit2(txn, flags[i]));
		CHECK(committed("child"));

		/* Nothing to write, and read-only, also after a reset. */
		OK(mdb_txn_begin(env, NULL, 0, &txn));
		OK(mdb_txn_commit2(txn, flags[i]));
		OK(mdb_txn_begin(env, NULL, MDB_RDONLY, &txn));
		OK(mdb_txn_commit2(txn, flags[i]));
		OK(mdb_txn_begin(env, NULL, MDB_RDONLY, &txn));
		mdb_txn_reset(txn);
		OK(mdb_txn_commit2(txn, flags[i]));
	}
}

/* A failed commit with MDB_TXN_KEEP: the handle stays for the abort. */
static void test_keep(void)
{
	MDB_txn *txn, *child, *grandchild;
	MDB_cursor *cur, *cur2;

	/* Without the flag the handle is freed. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	fail_txn(txn);
	RC(mdb_txn_commit2(txn, 0), MDB_BAD_TXN);

	/* A cursor may be closed between the commit and the abort, or is
	 * freed by the abort. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(mdb_cursor_open(txn, dbi, &cur));
	OK(mdb_cursor_open(txn, dbi, &cur2));
	OK(put(txn, "lost", "1"));
	fail_txn(txn);
	RC(mdb_txn_commit2(txn, MDB_TXN_KEEP), MDB_BAD_TXN);
	CHECK(mdb_txn_env(txn) == env);
	mdb_cursor_close(cur);
	/* It can fail again. */
	RC(mdb_txn_commit2(txn, MDB_TXN_KEEP), MDB_BAD_TXN);
	CHECK(!committed("lost"));
	mdb_txn_abort(txn);

	/* The same, ended by a commit that frees the handle. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	fail_txn(txn);
	RC(mdb_txn_commit2(txn, MDB_TXN_KEEP), MDB_BAD_TXN);
	RC(mdb_txn_commit(txn), MDB_BAD_TXN);

	/* A nested transaction blocks its parent until the abort. The
	 * parent has failed with it. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(put(txn, "lost", "1"));
	OK(mdb_txn_begin(env, txn, 0, &child));
	OK(mdb_cursor_open(child, dbi, &cur));
	fail_txn(child);
	RC(mdb_txn_commit2(child, MDB_TXN_KEEP), MDB_BAD_TXN);
	RC(get(txn, "lost"), MDB_BAD_TXN);
	RC(mdb_txn_begin(env, txn, 0, &grandchild), MDB_BAD_TXN);
	mdb_txn_abort(child);
	RC(put(txn, "lost", "2"), MDB_BAD_TXN);
	RC(mdb_txn_commit2(txn, MDB_TXN_KEEP), MDB_BAD_TXN);
	mdb_txn_abort(txn);

	/* The abort of the parent frees a child that was kept. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(mdb_txn_begin(env, txn, 0, &child));
	fail_txn(child);
	RC(mdb_txn_commit2(child, MDB_TXN_KEEP), MDB_BAD_TXN);
	mdb_txn_abort(txn);

	/* So does the commit of the parent, which then fails. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(mdb_txn_begin(env, txn, 0, &child));
	fail_txn(child);
	RC(mdb_txn_commit2(child, MDB_TXN_KEEP), MDB_BAD_TXN);
	RC(mdb_txn_commit(txn), MDB_BAD_TXN);

	/* A parent is kept, its failed active child is not. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(mdb_cursor_open(txn, dbi, &cur));
	OK(mdb_txn_begin(env, txn, 0, &child));
	fail_txn(child);
	RC(mdb_txn_commit2(txn, MDB_TXN_KEEP), MDB_BAD_TXN);
	mdb_txn_abort(txn);

	/* Nothing above is left, and the next writer works. */
	CHECK(!committed("lost"));
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(put(txn, "after keep", "1"));
	OK(mdb_txn_commit2(txn, MDB_TXN_KEEP));
	CHECK(committed("after keep"));
}

#ifdef MDB_TXN_PREPARE
/* MDB_TXN_PREPARE is mdb_txn_prepare. */
static void test_prepare(void)
{
	static const unsigned keep[] = { 0, MDB_TXN_KEEP };
	MDB_txn *txn, *child;
	char k[16];
	int i;

	RC(mdb_txn_commit2(NULL, MDB_TXN_PREPARE), EINVAL);
	for (i = 0; i < 2; i++) {
		unsigned prepare = MDB_TXN_PREPARE | keep[i];
		snprintf(k, sizeof(k), "prepared%d", i);
		OK(mdb_txn_begin(env, NULL, 0, &txn));
		OK(put(txn, k, "1"));
		OK(mdb_txn_commit2(txn, prepare));
		CHECK(!committed(k));
		RC(mdb_txn_commit2(txn, prepare), MDB_TXN_PENDING);
		RC(mdb_txn_prepare(txn), MDB_TXN_PENDING);
		RC(put(txn, "lost", "1"), MDB_BAD_TXN);
		OK(mdb_txn_commit2(txn, keep[i]));
		CHECK(committed(k));

		OK(mdb_txn_begin(env, NULL, 0, &txn));
		OK(put(txn, "lost", "1"));
		OK(mdb_txn_commit2(txn, prepare));
		mdb_txn_abort(txn);
		CHECK(!committed("lost"));

		/* A nested or read-only transaction is committed. */
		OK(mdb_txn_begin(env, NULL, 0, &txn));
		OK(mdb_txn_begin(env, txn, 0, &child));
		OK(put(child, "lost", "1"));
		OK(mdb_txn_commit2(child, prepare));
		OK(get(txn, "lost"));
		mdb_txn_abort(txn);
		OK(mdb_txn_begin(env, NULL, MDB_RDONLY, &txn));
		OK(mdb_txn_commit2(txn, prepare));
	}

	/* With MDB_TXN_KEEP a failed prepare leaves the transaction for the
	 * abort, in C too. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	fail_txn(txn);
	RC(mdb_txn_commit2(txn, MDB_TXN_PREPARE | MDB_TXN_KEEP), MDB_BAD_TXN);
	mdb_txn_abort(txn);
	/* A nested one is kept too. */
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(mdb_txn_begin(env, txn, 0, &child));
	fail_txn(child);
	RC(mdb_txn_commit2(child, MDB_TXN_PREPARE | MDB_TXN_KEEP), MDB_BAD_TXN);
	mdb_txn_abort(child);
	mdb_txn_abort(txn);

	/* Without the flag C 1.0 frees memory that it does not own. */
	RUST_ONLY(OK(mdb_txn_begin(env, NULL, 0, &txn)));
	RUST_ONLY(fail_txn(txn));
	RUST_ONLY(RC(mdb_txn_commit2(txn, MDB_TXN_PREPARE), MDB_BAD_TXN));
	RUST_ONLY(mdb_txn_abort(txn));
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(put(txn, "after prepare", "1"));
	OK(mdb_txn_commit(txn));
	CHECK(committed("after prepare"));
}
#endif

int main(int argc, char **argv)
{
	char path[1200];
	MDB_txn *txn;
	unsigned flags = MDB_NOTLS;

	if (argc < 2 || argc > 3) {
		fprintf(stderr, "usage: capi_commit2 <scratch-dir> [nolock]\n");
		return 2;
	}
	if (argc == 3)
		flags |= MDB_NOLOCK;
	snprintf(path, sizeof(path), "%s/env", argv[1]);
	mkdir(path, 0775);
	OK(mdb_env_create(&env));
	OK(mdb_env_set_mapsize(env, 1u << 20));
	OK(mdb_env_open(env, path, flags, 0664));
	if (failures)
		return 1;
	OK(mdb_txn_begin(env, NULL, 0, &txn));
	OK(mdb_dbi_open(txn, NULL, 0, &dbi));
	OK(put(txn, "first", "1"));
	OK(mdb_txn_commit(txn));

	test_success();
	test_keep();
#ifdef MDB_TXN_PREPARE
	test_prepare();
#endif
	mdb_env_close(env);

	printf("capi_commit2: %d checks, %d failures\n", checks, failures);
	return failures ? 1 : 0;
}
