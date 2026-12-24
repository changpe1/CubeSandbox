/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   Journal shipping -- no S3, no credentials, no DPDK, no threads
 *
 *   === What this test proves ===
 *
 *   s3_jship exists because of one concrete failure: the write path deleted the
 *   object a mapping superseded as soon as the *local* journal held the
 *   replacement, so a node killed a moment later left S3 with a checkpoint
 *   naming objects that no longer existed. Half the objects a 50 s run had
 *   referenced were 404 and the attach failed outright.
 *
 *   So the properties under test are not "does it upload":
 *
 *     [2] a retired object is not deleted before S3 holds the mapping that
 *         replaced it -- and *is* deleted once it does;
 *     [3] a failed upload keeps holding it back, for as long as that lasts;
 *     [4] a checkpoint is the other way for S3 to hold it, and makes the
 *         segments below it collectable;
 *     [5] the segment chain a replay follows has no holes in it, and a replay
 *         refuses rather than silently stopping at a corrupt or foreign
 *         segment;
 *     [6] a gap in S3's chain is cleaned up before anything new is shipped, so
 *         a later reader cannot chain a new segment onto stale ones;
 *     [7] an unload that cannot ship keeps the objects rather than deleting
 *         them, and says so.
 *
 *   The S3 client is stubbed by an in-memory bucket: PUT / GET / DELETE / LIST
 *   against a flat key->bytes table, completing synchronously on the calling
 *   thread -- the contract the real client has for callers without an SPDK
 *   thread. Every assertion is then a plain statement about what is in that
 *   bucket.
 *
 *   Usage:
 *     ./s3_jship_test
 */

#include "spdk/stdinc.h"
#include "spdk/crc32.h"
#include "spdk/log.h"
#include "spdk/util.h"

#include "s3lvol/s3_jship.h"
#include "s3lvol/s3_journal.h"

static int g_pass, g_fail;

static void
check_true(const char *what, bool ok, const char *detail)
{
	if (ok) {
		g_pass++;
		printf("  [PASS] %-56s %s\n", what, detail ? detail : "");
	} else {
		g_fail++;
		printf("  [FAIL] %-56s %s\n", what, detail ? detail : "");
	}
}

static void
check_int(const char *what, int got, int want)
{
	char detail[64];

	snprintf(detail, sizeof(detail), "got %d, want %d", got, want);
	check_true(what, got == want, detail);
}

static void
check_u64(const char *what, uint64_t got, uint64_t want)
{
	char detail[96];

	snprintf(detail, sizeof(detail), "got %" PRIu64 ", want %" PRIu64,
		 got, want);
	check_true(what, got == want, detail);
}

/* ==========================================================================
 * Stub S3: an in-memory bucket
 * ========================================================================== */

#define BUCKET_MAX_OBJECTS 256
#define BUCKET_MAX_BODY    (64 * 1024)

struct bucket_object {
	char     key[512];
	uint8_t  body[BUCKET_MAX_BODY];
	size_t   len;
	bool     present;
};

static struct bucket_object g_bucket[BUCKET_MAX_OBJECTS];
static uint32_t g_puts, g_deletes, g_lists;
/* When set, every PUT fails with this errno. */
static int g_put_fail;
/* When set, every DELETE fails with this errno. */
static int g_delete_fail;

struct pending_del {
	s3_op_cb  cb;
	void     *cb_arg;
	int       status;
};
static bool g_defer_deletes;
static struct pending_del g_pending_dels[64];
static uint32_t g_n_pending_dels;

static void
flush_pending_deletes(void)
{
	while (g_n_pending_dels > 0) {
		struct pending_del batch[64];
		uint32_t i, n = g_n_pending_dels;

		memcpy(batch, g_pending_dels, n * sizeof(batch[0]));
		g_n_pending_dels = 0;
		for (i = 0; i < n; i++) {
			if (batch[i].cb) {
				batch[i].cb(batch[i].cb_arg, batch[i].status);
			}
		}
	}
}
/* When set, the next LIST still names this key but the object is gone by the
 * time anyone GETs it. */
static char g_vanish_after_list[256];

static struct bucket_object *
bucket_find(const char *key)
{
	uint32_t i;

	for (i = 0; i < BUCKET_MAX_OBJECTS; i++) {
		if (g_bucket[i].present && strcmp(g_bucket[i].key, key) == 0) {
			return &g_bucket[i];
		}
	}
	return NULL;
}

static struct bucket_object *
bucket_alloc(const char *key)
{
	uint32_t i;

	for (i = 0; i < BUCKET_MAX_OBJECTS; i++) {
		if (!g_bucket[i].present) {
			g_bucket[i].present = true;
			snprintf(g_bucket[i].key, sizeof(g_bucket[i].key), "%s",
				 key);
			g_bucket[i].len = 0;
			return &g_bucket[i];
		}
	}
	return NULL;
}

static void
bucket_reset(void)
{
	memset(g_bucket, 0, sizeof(g_bucket));
	g_puts = g_deletes = g_lists = 0;
	g_put_fail = g_delete_fail = 0;
	g_defer_deletes = false;
	g_n_pending_dels = 0;
}

static uint32_t
bucket_count(const char *prefix)
{
	uint32_t i, n = 0;
	size_t plen = strlen(prefix);

	for (i = 0; i < BUCKET_MAX_OBJECTS; i++) {
		if (g_bucket[i].present &&
		    strncmp(g_bucket[i].key, prefix, plen) == 0) {
			n++;
		}
	}
	return n;
}

int
s3_put(struct s3_client *client, const char *key, struct iovec *iov, int iovcnt,
       bool if_none_match, s3_op_cb cb, void *cb_arg)
{
	struct bucket_object *o;
	int i;

	(void)client;
	(void)if_none_match;
	g_puts++;

	if (g_put_fail != 0) {
		if (cb) {
			cb(cb_arg, g_put_fail);
		}
		return 0;
	}

	o = bucket_find(key);
	if (!o) {
		o = bucket_alloc(key);
	}
	if (!o) {
		if (cb) {
			cb(cb_arg, -ENOSPC);
		}
		return 0;
	}
	o->len = 0;
	for (i = 0; i < iovcnt; i++) {
		assert(o->len + iov[i].iov_len <= sizeof(o->body));
		memcpy(o->body + o->len, iov[i].iov_base, iov[i].iov_len);
		o->len += iov[i].iov_len;
	}
	if (cb) {
		cb(cb_arg, 0);
	}
	return 0;
}

int
s3_get_range(struct s3_client *client, const char *key, uint64_t offset,
	     uint64_t len, void *buf, s3_get_cb cb, void *cb_arg)
{
	struct bucket_object *o = bucket_find(key);
	uint64_t n;

	(void)client;
	if (!o) {
		cb(cb_arg, 0, -ENOENT);
		return 0;
	}
	if (offset >= o->len) {
		cb(cb_arg, 0, 0);
		return 0;
	}
	/* Like S3: a range running past the end is shortened, not refused. */
	n = spdk_min(len, o->len - offset);
	memcpy(buf, o->body + offset, n);
	cb(cb_arg, n, 0);
	return 0;
}

int
s3_delete(struct s3_client *client, const char *key, s3_op_cb cb, void *cb_arg)
{
	struct bucket_object *o;
	int st = g_delete_fail;

	(void)client;
	g_deletes++;

	if (st == 0) {
		o = bucket_find(key);
		if (o) {
			o->present = false;
		}
	}
	if (cb) {
		if (g_defer_deletes) {
			assert(g_n_pending_dels < SPDK_COUNTOF(g_pending_dels));
			g_pending_dels[g_n_pending_dels].cb = cb;
			g_pending_dels[g_n_pending_dels].cb_arg = cb_arg;
			g_pending_dels[g_n_pending_dels].status = st;
			g_n_pending_dels++;
			return 0;
		}
		/* 404 counts as success, as the real client does. */
		cb(cb_arg, st);
	}
	return 0;
}

int
s3_head(struct s3_client *client, const char *key, uint64_t *out_size,
	s3_op_cb cb, void *cb_arg)
{
	struct bucket_object *o = bucket_find(key);

	(void)client;
	if (out_size) {
		*out_size = o ? o->len : 0;
	}
	cb(cb_arg, o ? 0 : -ENOENT);
	return 0;
}

/* Lexicographic, like S3, and in one page: the listings here are small. */
static int
bucket_key_cmp(const void *a, const void *b)
{
	return strcmp(*(const char *const *)a, *(const char *const *)b);
}

int
s3_list(struct s3_client *client, const char *prefix,
	const char *continuation_token, uint32_t max_keys,
	s3_list_cb cb, void *cb_arg)
{
	const char *keys[BUCKET_MAX_OBJECTS];
	uint32_t n = 0, i;
	size_t plen = strlen(prefix);

	(void)client;
	(void)continuation_token;
	(void)max_keys;
	g_lists++;

	for (i = 0; i < BUCKET_MAX_OBJECTS; i++) {
		if (g_bucket[i].present &&
		    strncmp(g_bucket[i].key, prefix, plen) == 0) {
			keys[n++] = g_bucket[i].key;
		}
	}
	qsort(keys, n, sizeof(keys[0]), bucket_key_cmp);

	/* Simulate another holder deleting an object between our LIST and our
	 * GET: the key is in the listing handed back, the object is not there
	 * any more. Done before the callback because the caller starts
	 * downloading from inside it. The key strings stay readable -- only
	 * the present flag is cleared. */
	if (g_vanish_after_list[0] != '\0') {
		struct bucket_object *o = bucket_find(g_vanish_after_list);

		if (o) {
			o->present = false;
		}
		g_vanish_after_list[0] = '\0';
	}

	cb(cb_arg, keys, n, NULL, 0);
	return 0;
}

/* ==========================================================================
 * Helpers
 * ========================================================================== */

#define PREFIX "lvs0"
#define SEG_PREFIX PREFIX "/meta/journal/"

static uint32_t
rec_crc(const struct s3_journal_record *rec)
{
	struct s3_journal_record tmp = *rec;

	tmp.crc = 0;
	return spdk_crc32c_update(&tmp, sizeof(tmp), ~0u);
}

/* A valid CHUNK_UPDATE record. The uuid is derived from the chunk index so a
 * retired object's key is predictable. */
static struct s3_journal_record
make_rec(uint64_t lsn, uint64_t chunk_index, struct spdk_uuid *out_uuid)
{
	struct s3_journal_record rec;
	char uuid_str[SPDK_UUID_STRING_LEN];

	memset(&rec, 0, sizeof(rec));
	rec.lsn = lsn;
	rec.op = S3_JOURNAL_OP_CHUNK_UPDATE;
	rec.chunk_index = chunk_index;
	rec.gen = lsn;
	rec.valid_bytes = 4096;
	snprintf(uuid_str, sizeof(uuid_str),
		 "00000000-0000-4000-8000-%012" PRIx64, chunk_index);
	spdk_uuid_parse(&rec.uuid, uuid_str);
	rec.crc = rec_crc(&rec);
	if (out_uuid) {
		spdk_uuid_copy(out_uuid, &rec.uuid);
	}
	return rec;
}

static void
data_key(const struct spdk_uuid *uuid, char *out, size_t out_len)
{
	char uuid_str[SPDK_UUID_STRING_LEN];

	spdk_uuid_fmt_lower(uuid_str, sizeof(uuid_str), uuid);
	snprintf(out, out_len, "%s/data/%s", PREFIX, uuid_str);
}

/* Put a data object in the bucket so its deletion is observable. */
static void
place_data_object(const struct spdk_uuid *uuid)
{
	char key[512];
	struct bucket_object *o;

	data_key(uuid, key, sizeof(key));
	o = bucket_find(key);
	if (!o) {
		o = bucket_alloc(key);
	}
	assert(o != NULL);
	o->len = 1;
}

static bool
data_object_present(const struct spdk_uuid *uuid)
{
	char key[512];

	data_key(uuid, key, sizeof(key));
	return bucket_find(key) != NULL;
}

/* Feed a record through the listener the way the journal does: the record
 * first, then the resolved LSN. */
static void
durable(struct s3_jship *j, const struct s3_journal_record *rec)
{
	s3_jship_on_durable(j, rec, rec->lsn);
}

static struct s3_jship *
jship_new(uint32_t max_records, const struct spdk_uuid *uuid)
{
	struct s3_jship_opts opts = {
		/* 1 ms, so a poll after a brief sleep always finds a segment
		 * due; the record cap is what the tests mostly drive. */
		.interval_ms = 1,
		.max_records = max_records,
	};
	struct s3_jship *j = NULL;
	int rc;

	/* The stub ignores the client, but the module insists on one. */
	rc = s3_jship_create((struct s3_client *)&g_bucket, PREFIX, uuid, &opts,
			     &j);
	assert(rc == 0 && j != NULL);
	return j;
}

static uint64_t
jship_s3_lsn(const struct s3_jship *j)
{
	struct s3_jship_stats st;

	s3_jship_get_stats(j, &st);
	return st.s3_lsn;
}

static uint64_t
jship_live_segments(const struct s3_jship *j)
{
	struct s3_jship_stats st;

	s3_jship_get_stats(j, &st);
	return st.segments_live;
}

static void
drain_cb(void *cb_arg, int status)
{
	*(int *)cb_arg = status;
}

/* Drive the drain to completion.
 *
 * There is no SPDK thread here, so no poller was registered and nothing
 * advances the drain on its own -- the loop stands in for the reactor. The
 * sleep is what the retry pacing needs: a failing upload is retried no faster
 * than the poll interval. */
static int
drain(struct s3_jship *j)
{
	int status = 0xdead;
	int rounds = 0;

	s3_jship_drain(j, drain_cb, &status);
	while (status == 0xdead && rounds++ < 1000) {
		usleep(S3_JSHIP_POLL_US);
		s3_jship_poll(j);
	}
	assert(status != 0xdead);
	return status;
}

struct replay_result {
	uint64_t s3_lsn;
	int      status;
	bool     called;
};

static uint64_t g_applied_lsns[64];
static uint32_t g_applied;

static int
apply_cb(void *cb_arg, const struct s3_journal_record *rec)
{
	(void)cb_arg;
	if (g_applied < SPDK_COUNTOF(g_applied_lsns)) {
		g_applied_lsns[g_applied] = rec->lsn;
	}
	g_applied++;
	return 0;
}

static void
replay_done(void *cb_arg, uint64_t s3_lsn, int status)
{
	struct replay_result *r = cb_arg;

	r->s3_lsn = s3_lsn;
	r->status = status;
	r->called = true;
}

/* ==========================================================================
 * Tests
 * ========================================================================== */

static void
test_segment_format(void)
{
	struct s3_jship *j;
	struct s3_journal_record rec;
	struct bucket_object *o;
	const struct s3_jseg_header *hdr;
	const struct s3_journal_record *recs;
	struct spdk_uuid lvs_uuid;

	printf("\n[1] the segment that lands in S3\n");
	bucket_reset();
	spdk_uuid_parse(&lvs_uuid, "11111111-2222-4333-8444-555555555555");
	j = jship_new(1, &lvs_uuid);
	assert(s3_jship_start(j, 0) == 0);

	rec = make_rec(1, 7, NULL);
	durable(j, &rec);
	s3_jship_poll(j);

	o = bucket_find(SEG_PREFIX "0000000000000001-0000000000000001");
	check_true("key is <first>-<last> in fixed-width hex", o != NULL,
		   o ? o->key : "(absent)");
	if (!o) {
		s3_jship_destroy(j);
		return;
	}
	check_u64("body is header + one record", o->len,
		  sizeof(struct s3_jseg_header) + sizeof(rec));

	hdr = (const struct s3_jseg_header *)o->body;
	check_true("magic", hdr->magic == S3_JSEG_MAGIC, NULL);
	check_int("version", (int)hdr->version, S3_JSEG_VERSION);
	check_int("num_records", (int)hdr->num_records, 1);
	check_u64("first_lsn", hdr->first_lsn, 1);
	check_u64("last_lsn", hdr->last_lsn, 1);
	check_true("lvstore uuid is stamped in",
		   spdk_uuid_compare(&hdr->lvs_uuid, &lvs_uuid) == 0, NULL);
	check_true("record CRC survives the round trip",
		   spdk_crc32c_update(o->body + sizeof(*hdr), sizeof(rec), 0) ==
		   hdr->records_crc, NULL);

	recs = (const struct s3_journal_record *)(o->body + sizeof(*hdr));
	check_true("the record is byte-identical",
		   memcmp(recs, &rec, sizeof(rec)) == 0, NULL);
	check_u64("S3 now covers LSN 1", jship_s3_lsn(j), 1);

	/* Nothing new: polling again must not produce a second segment. */
	s3_jship_poll(j);
	check_u64("an idle poll uploads nothing",
		  bucket_count(SEG_PREFIX), 1);

	(void)drain(j);
	s3_jship_destroy(j);
}

static void
test_retire_waits_for_s3(void)
{
	struct s3_jship *j;
	struct s3_journal_record rec;
	struct spdk_uuid old_uuid, new_uuid;

	printf("\n[2] a superseded object outlives the local journal record\n");
	bucket_reset();
	j = jship_new(1, NULL);
	assert(s3_jship_start(j, 0) == 0);

	/* The object chunk 3 used to point at. */
	(void)make_rec(1, 3, &old_uuid);
	place_data_object(&old_uuid);

	/* The write path's order: the journal makes the new mapping durable
	 * (listener first, then the append callback), and the callback retires
	 * the object it replaced. */
	rec = make_rec(1, 4, &new_uuid);
	durable(j, &rec);
	check_int("retire accepted", s3_jship_retire(j, &old_uuid), 0);
	check_true("not deleted yet: S3 does not have the new mapping",
		   data_object_present(&old_uuid), NULL);
	check_u64("no deletes issued", g_deletes, 0);

	s3_jship_poll(j);
	check_true("deleted once the segment lands",
		   !data_object_present(&old_uuid), NULL);

	/* A retire whose barrier S3 already covers goes immediately: there is
	 * nothing left to wait for. */
	(void)make_rec(2, 9, &old_uuid);
	place_data_object(&old_uuid);
	check_int("retire below the S3 LSN", s3_jship_retire(j, &old_uuid), 0);
	check_true("released without another round trip",
		   !data_object_present(&old_uuid), NULL);

	(void)drain(j);
	s3_jship_destroy(j);
}

static void
test_upload_failure_holds_objects(void)
{
	struct s3_jship *j;
	struct s3_journal_record rec;
	struct spdk_uuid old_uuid;
	struct s3_jship_stats st;

	printf("\n[3] a failing upload keeps the objects it would orphan\n");
	bucket_reset();
	j = jship_new(1, NULL);
	assert(s3_jship_start(j, 0) == 0);

	(void)make_rec(1, 5, &old_uuid);
	place_data_object(&old_uuid);

	g_put_fail = -EIO;
	rec = make_rec(1, 6, NULL);
	durable(j, &rec);
	assert(s3_jship_retire(j, &old_uuid) == 0);
	s3_jship_poll(j);

	s3_jship_get_stats(j, &st);
	check_u64("the upload failed", st.segment_upload_failures, 1);
	check_u64("S3 still covers nothing", st.s3_lsn, 0);
	check_true("the superseded object is still there",
		   data_object_present(&old_uuid), NULL);
	check_u64("and is still queued", st.retires_pending, 1);

	/* The retry is paced: a poll inside the backoff must not re-issue. */
	s3_jship_poll(j);
	check_u64("the retry is backed off", g_puts, 1);

	/* S3 comes back. The drain forces the retry regardless of backoff. */
	g_put_fail = 0;
	check_int("drain succeeds once S3 recovers", drain(j), 0);
	s3_jship_get_stats(j, &st);
	check_u64("the record is in S3", st.s3_lsn, 1);
	check_true("and the object is finally deleted",
		   !data_object_present(&old_uuid), NULL);
	s3_jship_destroy(j);
}

static void
test_checkpoint_collects_segments(void)
{
	struct s3_jship *j;
	struct s3_journal_record rec;
	struct spdk_uuid old_uuid;
	struct s3_jship_stats st;
	uint32_t i;

	printf("\n[4] a checkpoint is the other way S3 catches up\n");
	bucket_reset();
	j = jship_new(1, NULL);
	assert(s3_jship_start(j, 0) == 0);

	for (i = 1; i <= 3; i++) {
		rec = make_rec(i, 100 + i, NULL);
		durable(j, &rec);
		s3_jship_poll(j);
	}
	check_u64("three segments live", bucket_count(SEG_PREFIX), 3);
	check_u64("counted as live", jship_live_segments(j), 3);

	/* A checkpoint covering the first two makes them redundant. */
	s3_jship_checkpointed(j, 2);
	check_u64("two are now collectable", jship_live_segments(j), 1);
	check_u64("and deleted", bucket_count(SEG_PREFIX), 1);
	check_true("the one left is the segment above the checkpoint",
		   bucket_find(SEG_PREFIX
			       "0000000000000003-0000000000000003") != NULL,
		   NULL);

	/* A checkpoint ahead of everything shipped also releases retires: S3
	 * holds the mapping through the snapshot, not through a segment. */
	(void)make_rec(9, 42, &old_uuid);
	place_data_object(&old_uuid);
	s3_jship_on_durable(j, NULL, 9);
	assert(s3_jship_retire(j, &old_uuid) == 0);
	check_true("held while S3 is behind", data_object_present(&old_uuid),
		   NULL);
	s3_jship_checkpointed(j, 9);
	check_true("released by the checkpoint", !data_object_present(&old_uuid),
		   NULL);
	s3_jship_get_stats(j, &st);
	check_u64("nothing left to ship", st.records_pending, 0);
	check_u64("S3 covers the checkpoint LSN", st.s3_lsn, 9);

	(void)drain(j);
	s3_jship_destroy(j);
}

/* Write a segment into the bucket by hand, so a replay can be given exactly
 * the chain (or non-chain) the test is about. */
static void
place_segment(uint64_t first, uint64_t last, const struct spdk_uuid *lvs_uuid,
	      uint32_t n_recs, bool corrupt_record, bool corrupt_header)
{
	uint8_t body[BUCKET_MAX_BODY];
	struct s3_jseg_header *hdr = (struct s3_jseg_header *)body;
	struct s3_journal_record *recs =
		(struct s3_journal_record *)(body + sizeof(*hdr));
	struct bucket_object *o;
	char key[512];
	struct s3_jseg_header tmp;
	uint32_t i;

	memset(body, 0, sizeof(body));
	hdr->magic = S3_JSEG_MAGIC;
	hdr->version = S3_JSEG_VERSION;
	hdr->num_records = n_recs;
	if (lvs_uuid) {
		spdk_uuid_copy(&hdr->lvs_uuid, lvs_uuid);
	}
	hdr->first_lsn = first;
	hdr->last_lsn = last;
	for (i = 0; i < n_recs; i++) {
		recs[i] = make_rec(first + i, 200 + first + i, NULL);
	}
	if (corrupt_record && n_recs > 0) {
		/* Flip a payload byte but keep the record CRC consistent, so
		 * only the segment-wide CRC can catch it -- which is exactly
		 * what that CRC is for. */
		recs[0].chunk_index ^= 1;
		recs[0].crc = rec_crc(&recs[0]);
	}
	hdr->records_crc = spdk_crc32c_update(recs,
					      (size_t)n_recs * sizeof(*recs), 0);
	if (corrupt_record && n_recs > 0) {
		hdr->records_crc ^= 0xffu;
	}
	tmp = *hdr;
	tmp.crc = 0;
	hdr->crc = spdk_crc32c_update(&tmp, sizeof(tmp), 0);
	if (corrupt_header) {
		hdr->crc ^= 0xffu;
	}

	snprintf(key, sizeof(key), SEG_PREFIX "%016" PRIx64 "-%016" PRIx64,
		 first, last);
	o = bucket_find(key);
	if (!o) {
		o = bucket_alloc(key);
	}
	assert(o != NULL);
	o->len = sizeof(*hdr) + (size_t)n_recs * sizeof(*recs);
	memcpy(o->body, body, o->len);
}

static void
test_replay(void)
{
	struct s3_jship *j;
	struct replay_result r;
	struct spdk_uuid lvs_uuid, other_uuid;

	spdk_uuid_parse(&lvs_uuid, "11111111-2222-4333-8444-555555555555");
	spdk_uuid_parse(&other_uuid, "99999999-8888-4777-8666-555555555555");

	printf("\n[5] replay follows the chain, and only the chain\n");

	/* A contiguous chain on top of a checkpoint at LSN 10. */
	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	place_segment(13, 15, &lvs_uuid, 3, false, false);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	g_applied = 0;
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_true("replay completed", r.called, NULL);
	check_int("status", r.status, 0);
	check_u64("chain ends at the last contiguous LSN", r.s3_lsn, 15);
	check_int("every record applied", (int)g_applied, 5);
	check_true("in LSN order",
		   g_applied_lsns[0] == 11 && g_applied_lsns[4] == 15, NULL);
	check_u64("s3_lsn is where the local journal picks up",
		  jship_s3_lsn(j), 15);
	s3_jship_destroy(j);

	/* A gap: 11-12 then 14-15. The chain stops at 12, and the orphan beyond
	 * the gap must not be chained in. */
	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	place_segment(14, 15, &lvs_uuid, 2, false, false);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	g_applied = 0;
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("a gap is not an error", r.status, 0);
	check_u64("the chain stops before the gap", r.s3_lsn, 12);
	check_int("only the chained records applied", (int)g_applied, 2);
	s3_jship_destroy(j);

	/* Records at or below the checkpoint are already in the snapshot. */
	bucket_reset();
	place_segment(9, 12, &lvs_uuid, 4, false, false);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	g_applied = 0;
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("a segment straddling the checkpoint is usable", r.status, 0);
	check_u64("it still ends the chain at its last LSN", r.s3_lsn, 12);
	check_int("but only the records above the checkpoint are applied",
		  (int)g_applied, 2);
	s3_jship_destroy(j);

	/* Another lvstore that used this prefix. Its segments are not this
	 * lvstore's history and must not be applied. */
	bucket_reset();
	place_segment(11, 12, &other_uuid, 2, false, false);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	g_applied = 0;
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("a foreign segment does not fail the replay", r.status, 0);
	check_u64("and does not extend the chain", r.s3_lsn, 10);
	check_int("nothing applied", (int)g_applied, 0);
	s3_jship_destroy(j);

	/* Corruption. An S3 PUT is atomic, so there is no torn tail to
	 * tolerate: stopping quietly would discard mappings silently. */
	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, true, false);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("a bad records CRC fails the replay", r.status, -EILSEQ);
	s3_jship_destroy(j);

	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, true);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("a bad header CRC fails the replay", r.status, -EILSEQ);
	s3_jship_destroy(j);

	/* The key says one range, the header another. One of them is wrong and
	 * there is no way to tell which. */
	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	{
		struct bucket_object *o =
			bucket_find(SEG_PREFIX
				    "000000000000000b-000000000000000c");
		struct s3_jseg_header *hdr;
		struct s3_jseg_header tmp;

		assert(o != NULL);
		hdr = (struct s3_jseg_header *)o->body;
		hdr->last_lsn = 13;
		tmp = *hdr;
		tmp.crc = 0;
		hdr->crc = spdk_crc32c_update(&tmp, sizeof(tmp), 0);
	}
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("key and header disagreeing fails the replay", r.status,
		  -EILSEQ);
	s3_jship_destroy(j);

	/* Nothing in S3 above the checkpoint. */
	bucket_reset();
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	g_applied = 0;
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("an empty prefix replays cleanly", r.status, 0);
	check_u64("S3 covers just the checkpoint", r.s3_lsn, 10);
	s3_jship_destroy(j);

	/* A segment in the middle of the chain is listed, then deleted before
	 * it is downloaded. Skipping it would end the chain at 12 and mark
	 * 16-17 as debris beyond a gap -- deleting records that may exist
	 * nowhere else. The replay has to fail and delete nothing. */
	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	place_segment(13, 15, &lvs_uuid, 3, false, false);
	place_segment(16, 17, &lvs_uuid, 2, false, false);
	snprintf(g_vanish_after_list, sizeof(g_vanish_after_list),
		 SEG_PREFIX "%016" PRIx64 "-%016" PRIx64, (uint64_t)13,
		 (uint64_t)15);
	j = jship_new(0, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	check_int("a chain segment vanishing mid-replay fails the replay",
		  r.status, -EILSEQ);
	s3_jship_destroy(j);
	check_true("the segments after the hole are still there",
		   bucket_find(SEG_PREFIX "0000000000000010-0000000000000011") !=
		   NULL, NULL);
}

struct ext_result {
	bool     called;
	bool     found;
	uint64_t first, last;
	int      status;
};

static void
ext_done(void *cb_arg, bool found, uint64_t first, uint64_t last, int status)
{
	struct ext_result *r = cb_arg;

	r->called = true;
	r->found  = found;
	r->first  = first;
	r->last   = last;
	r->status = status;
}

static void
test_find_extension(void)
{
	struct spdk_uuid lvs_uuid;
	struct ext_result r;

	spdk_uuid_parse(&lvs_uuid, "11111111-2222-4333-8444-555555555555");
	printf("\n[9] has the chain been extended past an LSN?\n");

	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	place_segment(13, 15, &lvs_uuid, 3, false, false);

	memset(&r, 0, sizeof(r));
	s3_jship_find_extension((struct s3_client *)0x1, PREFIX, 15, ext_done, &r);
	check_true("completed", r.called, NULL);
	check_int("status", r.status, 0);
	check_true("nothing past the end of the chain", !r.found, NULL);

	memset(&r, 0, sizeof(r));
	s3_jship_find_extension((struct s3_client *)0x1, PREFIX, 12, ext_done, &r);
	check_true("a segment continuing from 12 is found", r.found, NULL);
	check_true("and it is 13-15", r.first == 13 && r.last == 15, NULL);

	/* A segment straddling the LSN extends it too: replay would pick it. */
	memset(&r, 0, sizeof(r));
	s3_jship_find_extension((struct s3_client *)0x1, PREFIX, 14, ext_done, &r);
	check_true("a segment straddling 14 extends the chain", r.found, NULL);

	/* Beyond a gap: replay can never reach it from here, so it does not
	 * count -- and the next attach deletes it as debris. */
	bucket_reset();
	place_segment(20, 22, &lvs_uuid, 3, false, false);
	memset(&r, 0, sizeof(r));
	s3_jship_find_extension((struct s3_client *)0x1, PREFIX, 15, ext_done, &r);
	check_int("status", r.status, 0);
	check_true("a segment beyond a gap does not extend the chain", !r.found,
		   NULL);

	memset(&r, 0, sizeof(r));
	s3_jship_find_extension((struct s3_client *)0x1, PREFIX, UINT64_MAX,
				ext_done, &r);
	check_int("an LSN with no successor is refused", r.status, -EINVAL);
}

static void
test_replay_then_ship(void)
{
	struct s3_jship *j;
	struct replay_result r;
	struct s3_journal_record rec;
	struct spdk_uuid lvs_uuid;

	printf("\n[6] after a replay, shipping resumes where S3 ended\n");
	spdk_uuid_parse(&lvs_uuid, "11111111-2222-4333-8444-555555555555");

	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	j = jship_new(1, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	assert(r.status == 0 && r.s3_lsn == 12);

	/* The local journal holds LSN 13, which S3 does not: handed over as a
	 * backfill and shipped first thing. */
	rec = make_rec(13, 77, NULL);
	check_int("backfill accepted", s3_jship_backfill(j, &rec), 0);
	/* A record S3 already has is ignored rather than re-shipped. */
	rec = make_rec(12, 76, NULL);
	check_int("backfill below the S3 LSN is a no-op",
		  s3_jship_backfill(j, &rec), 0);

	assert(s3_jship_start(j, 13) == 0);
	s3_jship_poll(j);
	check_true("the next segment starts right after S3's end",
		   bucket_find(SEG_PREFIX
			       "000000000000000d-000000000000000d") != NULL,
		   NULL);
	check_u64("the chain is unbroken", jship_s3_lsn(j), 13);
	/* 11-12 was already there and 13-13 is new: the LSN 12 backfill did
	 * not come back as a second copy of what S3 already holds. */
	check_u64("and nothing was re-shipped", bucket_count(SEG_PREFIX), 2);

	(void)drain(j);
	s3_jship_destroy(j);

	printf("     a segment beyond a gap is deleted before anything new ships\n");
	bucket_reset();
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	place_segment(14, 15, &lvs_uuid, 2, false, false);
	j = jship_new(1, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	assert(r.status == 0 && r.s3_lsn == 12);

	rec = make_rec(13, 78, NULL);
	assert(s3_jship_backfill(j, &rec) == 0);
	assert(s3_jship_start(j, 13) == 0);
	s3_jship_poll(j);

	check_true("the orphan past the gap is gone",
		   bucket_find(SEG_PREFIX
			       "000000000000000e-000000000000000f") == NULL,
		   NULL);
	check_true("and the new segment exists",
		   bucket_find(SEG_PREFIX
			       "000000000000000d-000000000000000d") != NULL,
		   NULL);
	/* 11-12 and 13-13: a reader now sees one unbroken chain. */
	check_u64("two segments, contiguous", bucket_count(SEG_PREFIX), 2);

	(void)drain(j);
	s3_jship_destroy(j);

	printf("     drain before start does not delete replayed garbage segments\n");
	bucket_reset();
	place_segment(1, 5, &lvs_uuid, 2, false, false);
	place_segment(11, 12, &lvs_uuid, 2, false, false);
	place_segment(14, 15, &lvs_uuid, 2, false, false);
	j = jship_new(1, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 10, apply_cb, NULL, replay_done, &r);
	assert(r.status == 0 && r.s3_lsn == 12);
	/* Unwind without calling s3_jship_start(). */
	check_int("drain before start completes cleanly", drain(j), 0);
	check_u64("no S3 deletes were issued before start", g_deletes, 0);
	check_u64("all segments remain in S3", bucket_count(SEG_PREFIX), 3);
	s3_jship_destroy(j);

	printf("     drain refills GC window past 16 blocking segments\n");
	bucket_reset();
	/* 2 stale segments below ckpt (LSN 50), 1 live (51-52), 18 blocking past gap. */
	place_segment(2, 3, &lvs_uuid, 2, false, false);
	place_segment(4, 5, &lvs_uuid, 2, false, false);
	place_segment(51, 52, &lvs_uuid, 2, false, false);
	for (uint64_t k = 0; k < 18; k++) {
		place_segment(54 + k * 2, 55 + k * 2, &lvs_uuid, 2, false,
			      false);
	}
	j = jship_new(1, &lvs_uuid);
	memset(&r, 0, sizeof(r));
	s3_jship_replay(j, 50, apply_cb, NULL, replay_done, &r);
	assert(r.status == 0 && r.s3_lsn == 52);

	rec = make_rec(53, 79, NULL);
	assert(s3_jship_backfill(j, &rec) == 0);
	g_defer_deletes = true;
	assert(s3_jship_start(j, 53) == 0);
	/* Start drain while the first 16 blocking deletes are in flight. */
	{
		int dstatus = 1;

		s3_jship_drain(j, drain_cb, &dstatus);
		flush_pending_deletes();
		check_int("drain ships tail once all blocking GC finishes",
			  dstatus, 0);
	}
	check_u64("backfill LSN 53 reached S3", jship_s3_lsn(j), 53);
	check_true("last blocking segment beyond the gap is deleted",
		   bucket_find(SEG_PREFIX
			       "0000000000000058-0000000000000059") == NULL,
		   NULL);
	s3_jship_destroy(j);
}

static void
test_drain_gives_up(void)
{
	struct s3_jship *j;
	struct s3_journal_record rec;
	struct spdk_uuid old_uuid;
	struct s3_jship_stats st;

	printf("\n[7] an unload that cannot ship keeps the objects\n");
	bucket_reset();
	j = jship_new(1, NULL);
	assert(s3_jship_start(j, 0) == 0);

	(void)make_rec(1, 11, &old_uuid);
	place_data_object(&old_uuid);

	g_put_fail = -EIO;
	rec = make_rec(1, 12, NULL);
	durable(j, &rec);
	assert(s3_jship_retire(j, &old_uuid) == 0);

	check_int("the drain reports failure", drain(j), -EIO);
	check_true("the superseded object is kept, not deleted",
		   data_object_present(&old_uuid), NULL);
	s3_jship_get_stats(j, &st);
	check_u64("counted as dropped, i.e. an orphan", st.retires_dropped, 1);
	check_u64("nothing pending afterwards", st.retires_pending, 0);
	check_u64("S3 was never advanced", st.s3_lsn, 0);
	check_true("it tried more than once",
		   st.segment_upload_failures >= S3_JSHIP_DRAIN_MAX_FAILURES,
		   NULL);
	s3_jship_destroy(j);
}

static void
test_segment_prefix(void)
{
	char buf[512];
	char small[8];

	printf("\n[8] the segment prefix\n");
	check_int("built", s3_jship_segment_prefix(PREFIX, buf, sizeof(buf)), 0);
	check_true("value", strcmp(buf, SEG_PREFIX) == 0, buf);
	check_int("a buffer too small is refused, not truncated",
		  s3_jship_segment_prefix(PREFIX, small, sizeof(small)),
		  -ENAMETOOLONG);
}

int
main(void)
{
	printf("=== s3_jship: shipping the chunk map journal to S3 ===\n");

	test_segment_format();
	test_retire_waits_for_s3();
	test_upload_failure_holds_objects();
	test_checkpoint_collects_segments();
	test_replay();
	test_replay_then_ship();
	test_drain_gives_up();
	test_segment_prefix();
	test_find_extension();

	printf("\n%d passed, %d failed\n", g_pass, g_fail);
	return g_fail == 0 ? 0 : 1;
}
