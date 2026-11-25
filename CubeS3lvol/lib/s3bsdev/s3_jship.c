/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   s3_jship -- ship the chunk map journal to S3
 *
 *   The design, the on-S3 format and the recovery rules are in
 *   include/s3lvol/s3_jship.h. What follows are the invariants this file keeps,
 *   in the order they are easiest to break:
 *
 *   1. *s3_lsn only moves forward, and only to an LSN S3 really covers*: the
 *      end of a segment whose PUT succeeded, or a checkpoint whose PUT did. A
 *      retired object is deleted only once s3_lsn reaches its barrier, so an
 *      s3_lsn that runs ahead of S3 is a 404 in somebody's recovery.
 *   2. *One upload in flight, starting at s3_lsn + 1.* That is what keeps the
 *      chain without holes; a second concurrent upload could land first and
 *      leave a gap behind it if the earlier one then failed.
 *   3. *Every durable record above s3_lsn is in recs[], or a hole is
 *      recorded.* A record dropped on the floor (allocation failure) would make
 *      the next segment claim a range it does not fully hold; hole_lsn stops
 *      shipping just below it until a checkpoint covers it instead.
 *   4. *Retire barriers are the resolved LSN at retire time.* The caller
 *      retires from inside the journal's completion of the superseding record,
 *      after the listener has seen it, so the barrier is at or above that
 *      record's LSN. Conservative by at most one batch.
 */

#include "spdk/stdinc.h"
#include "spdk/crc32.h"
#include "spdk/log.h"
#include "spdk/queue.h"
#include "spdk/string.h"
#include "spdk/thread.h"
#include "spdk/util.h"

#include "s3lvol/s3_jship.h"
#include "s3lvol/s3_chunk_map.h"

#define JSHIP_KEY_MAX           512
#define JSHIP_SEG_DIR           "/meta/journal/"
/* "<16 hex>-<16 hex>" */
#define JSHIP_SEG_NAME_LEN      33
#define JSHIP_GC_MAX_INFLIGHT   16
#define JSHIP_BACKOFF_MIN_US    100000ULL
#define JSHIP_BACKOFF_MAX_US    5000000ULL
#define JSHIP_REC_SIZE          sizeof(struct s3_journal_record)
#define JSHIP_SEG_MAX_BYTES     (sizeof(struct s3_jseg_header) + \
				 (uint64_t)S3_JSHIP_MAX_RECORDS_CEILING * JSHIP_REC_SIZE)

enum jship_seg_state {
	JSEG_LIVE,
	JSEG_GC_PENDING,
	JSEG_GC_INFLIGHT,
};

struct jship_seg {
	struct s3_jship          *owner;
	uint64_t                  first;
	uint64_t                  last;
	enum jship_seg_state      state;
	/* Has to be gone before anything new is shipped -- see "Garbage" in the
	 * header. */
	bool                      blocking;
	TAILQ_ENTRY(jship_seg)    link;
};

struct jship_retire {
	struct spdk_uuid              uuid;
	uint64_t                      barrier;
	STAILQ_ENTRY(jship_retire)    link;
};

struct s3_jship {
	struct s3_client         *client;
	char                     *prefix;
	struct spdk_uuid          lvs_uuid;
	uint64_t                  interval_us;
	uint32_t                  max_records;

	bool                      replay_done;
	bool                      replay_inflight;
	bool                      started;
	bool                      draining;
	bool                      drain_gave_up;
	s3_jship_cb               drain_cb;
	void                     *drain_arg;

	uint64_t                  s3_lsn;
	uint64_t                  ckpt_lsn;
	uint64_t                  resolved_lsn;
	/* Lowest LSN of a durable record that could not be buffered; 0 = none. */
	uint64_t                  hole_lsn;
	/* Highest such LSN. Shipping stops below hole_lsn, so only one hole is
	 * ever in the way -- but a checkpoint covering hole_lsn does not cover
	 * a later one, and clearing on hole_lsn alone would let shipping run
	 * straight past the records dropped after it. */
	uint64_t                  hole_max_lsn;

	/* Durable records above s3_lsn, ascending once sorted. */
	struct s3_journal_record *recs;
	uint32_t                  n_recs;
	uint32_t                  cap_recs;
	bool                      recs_unsorted;
	/* When the oldest unshipped LSN became pending; 0 = nothing pending. */
	uint64_t                  pending_since_us;

	bool                      put_inflight;
	void                     *put_buf;
	struct iovec              put_iov;
	uint64_t                  put_first;
	uint64_t                  put_last;
	uint32_t                  put_n;
	uint64_t                  put_started_us;
	char                      put_key[JSHIP_KEY_MAX];
	uint32_t                  put_failures;
	uint64_t                  retry_at_us;

	TAILQ_HEAD(, jship_seg)   segs;
	uint64_t                  n_live;
	uint32_t                  n_blocking;
	uint32_t                  gc_inflight;
	bool                      gc_submitting;
	uint32_t                  gc_blocking_failures;

	STAILQ_HEAD(, jship_retire) retires;
	uint64_t                  n_retires;

	struct spdk_poller       *poller;

	uint64_t                  segments_uploaded;
	uint64_t                  segment_upload_failures;
	uint64_t                  segments_deleted;
	uint64_t                  records_uploaded;
	uint64_t                  retires_released;
	uint64_t                  retires_dropped;
};

static void jship_check_drain(struct s3_jship *j);
static void jship_gc_submit(struct s3_jship *j);
static int jship_ship(struct s3_jship *j, uint64_t now);

static uint64_t
jship_now_us(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)ts.tv_nsec / 1000;
}

int
s3_jship_segment_prefix(const char *prefix, char *out, size_t out_len)
{
	int rc;

	if (!prefix || !out) {
		return -EINVAL;
	}
	rc = snprintf(out, out_len, "%s" JSHIP_SEG_DIR, prefix);
	if (rc < 0 || (size_t)rc >= out_len) {
		return -ENAMETOOLONG;
	}
	return 0;
}

static int
jship_seg_key(const struct s3_jship *j, uint64_t first, uint64_t last,
	      char *out, size_t out_len)
{
	int rc = snprintf(out, out_len, "%s" JSHIP_SEG_DIR "%016" PRIx64 "-%016"
			  PRIx64, j->prefix, first, last);

	if (rc < 0 || (size_t)rc >= out_len) {
		return -ENAMETOOLONG;
	}
	return 0;
}

/* Parse the name part of a segment key. Exactly two 16-digit lowercase hex
 * numbers, as written; anything else is not ours. */
static bool
jship_parse_seg_name(const char *name, uint64_t *first, uint64_t *last)
{
	char *end;
	size_t i;

	if (strlen(name) != JSHIP_SEG_NAME_LEN || name[16] != '-') {
		return false;
	}
	for (i = 0; i < JSHIP_SEG_NAME_LEN; i++) {
		char c = name[i];

		if (i == 16) {
			continue;
		}
		if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
			return false;
		}
	}
	*first = strtoull(name, &end, 16);
	if (end != name + 16) {
		return false;
	}
	*last = strtoull(name + 17, &end, 16);
	if (*end != '\0') {
		return false;
	}
	return *first >= 1 && *first <= *last;
}

static uint32_t
jseg_header_crc(const struct s3_jseg_header *hdr)
{
	struct s3_jseg_header tmp;

	memcpy(&tmp, hdr, sizeof(tmp));
	tmp.crc = 0;
	return spdk_crc32c_update(&tmp, sizeof(tmp), 0);
}

/* ==========================================================================
 * Create / destroy
 * ========================================================================== */

int
s3_jship_create(struct s3_client *client, const char *prefix,
		const struct spdk_uuid *lvs_uuid,
		const struct s3_jship_opts *opts, struct s3_jship **out)
{
	struct s3_jship *j;
	char probe[JSHIP_KEY_MAX];

	if (!client || !prefix || !out) {
		return -EINVAL;
	}
	/* The longest key this will ever build; checked once here so the
	 * per-segment paths never have to fail on it. */
	if (snprintf(probe, sizeof(probe), "%s" JSHIP_SEG_DIR "%016" PRIx64 "-%016"
		     PRIx64, prefix, UINT64_MAX, UINT64_MAX) >= (int)sizeof(probe)) {
		return -ENAMETOOLONG;
	}

	j = calloc(1, sizeof(*j));
	if (!j) {
		return -ENOMEM;
	}
	j->prefix = strdup(prefix);
	if (!j->prefix) {
		free(j);
		return -ENOMEM;
	}
	j->client = client;
	if (lvs_uuid) {
		spdk_uuid_copy(&j->lvs_uuid, lvs_uuid);
	}

	j->interval_us = (uint64_t)(opts && opts->interval_ms ?
				    opts->interval_ms :
				    S3_JSHIP_DEFAULT_INTERVAL_MS) * 1000;
	j->max_records = opts && opts->max_records ? opts->max_records :
			 S3_JSHIP_DEFAULT_MAX_RECORDS;
	if (j->max_records > S3_JSHIP_MAX_RECORDS_CEILING) {
		j->max_records = S3_JSHIP_MAX_RECORDS_CEILING;
	}

	TAILQ_INIT(&j->segs);
	STAILQ_INIT(&j->retires);

	*out = j;
	return 0;
}

int
s3_jship_set_lvs_uuid(struct s3_jship *j, const struct spdk_uuid *lvs_uuid)
{
	if (!j || !lvs_uuid) {
		return -EINVAL;
	}
	if (!spdk_uuid_is_null(&j->lvs_uuid)) {
		/* Changing it would split the chain in two: the segments already
		 * in S3 carry the old one and a replay would call them foreign. */
		return spdk_uuid_compare(&j->lvs_uuid, lvs_uuid) == 0 ? 0 : -EEXIST;
	}
	spdk_uuid_copy(&j->lvs_uuid, lvs_uuid);
	return 0;
}

void
s3_jship_destroy(struct s3_jship *j)
{
	struct jship_seg *seg;
	struct jship_retire *r;

	if (!j) {
		return;
	}

	assert(!j->put_inflight && j->gc_inflight == 0 && !j->replay_inflight);
	if (j->put_inflight || j->gc_inflight != 0 || j->replay_inflight) {
		SPDK_ERRLOG("s3_jship for '%s' destroyed with S3 requests in "
			    "flight; leaking it to avoid use-after-free\n",
			    j->prefix);
		return;
	}

	if (j->poller) {
		spdk_poller_unregister(&j->poller);
	}
	if (j->n_retires > 0) {
		/* Not deleted, so orphans rather than lost data. Said here because
		 * nobody else will notice. */
		SPDK_WARNLOG("'%s': %" PRIu64 " superseded object(s) were never "
			     "released for deletion and are now orphans\n",
			     j->prefix, j->n_retires);
	}
	while ((r = STAILQ_FIRST(&j->retires)) != NULL) {
		STAILQ_REMOVE_HEAD(&j->retires, link);
		free(r);
	}
	while ((seg = TAILQ_FIRST(&j->segs)) != NULL) {
		TAILQ_REMOVE(&j->segs, seg, link);
		free(seg);
	}
	free(j->recs);
	free(j->prefix);
	free(j);
}

/* ==========================================================================
 * Segment bookkeeping and GC
 * ========================================================================== */

static struct jship_seg *
jship_seg_add(struct s3_jship *j, uint64_t first, uint64_t last,
	      enum jship_seg_state state, bool blocking)
{
	struct jship_seg *seg, *it;

	seg = calloc(1, sizeof(*seg));
	if (!seg) {
		return NULL;
	}
	seg->owner = j;
	seg->first = first;
	seg->last = last;
	seg->state = state;
	seg->blocking = blocking;

	TAILQ_FOREACH(it, &j->segs, link) {
		if (it->first > first) {
			break;
		}
	}
	if (it) {
		TAILQ_INSERT_BEFORE(it, seg, link);
	} else {
		TAILQ_INSERT_TAIL(&j->segs, seg, link);
	}
	if (state == JSEG_LIVE) {
		j->n_live++;
	}
	if (blocking) {
		j->n_blocking++;
	}
	return seg;
}

static void
jship_seg_mark_gc(struct s3_jship *j, struct jship_seg *seg)
{
	if (seg->state == JSEG_LIVE) {
		assert(j->n_live > 0);
		j->n_live--;
		seg->state = JSEG_GC_PENDING;
	}
}

static void
jship_gc_done(void *cb_arg, int status)
{
	struct jship_seg *seg = cb_arg;
	struct s3_jship *j = seg->owner;
	bool was_blocking = seg->blocking;

	assert(j->gc_inflight > 0);
	j->gc_inflight--;

	if (status == 0) {
		TAILQ_REMOVE(&j->segs, seg, link);
		if (was_blocking) {
			assert(j->n_blocking > 0);
			j->n_blocking--;
			j->gc_blocking_failures = 0;
		}
		j->segments_deleted++;
		free(seg);
	} else {
		/* Retried by the next poll. A redundant segment that lingers is
		 * harmless; a blocking one holds shipping back, which is what it
		 * is for. */
		SPDK_WARNLOG("'%s': could not delete journal segment %016" PRIx64
			     "-%016" PRIx64 ": %s\n", j->prefix, seg->first,
			     seg->last, spdk_strerror(-status));
		seg->state = JSEG_GC_PENDING;
		if (was_blocking) {
			j->gc_blocking_failures++;
		}
	}

	if (j->gc_submitting) {
		return;
	}

	if (status == 0) {
		/* Refill the GC window so pending blocking segments past the
		 * first JSHIP_GC_MAX_INFLIGHT entries are submitted before
		 * jship_check_drain() runs. */
		jship_gc_submit(j);
		if (j->draining && j->n_blocking == 0) {
			(void)jship_ship(j, jship_now_us());
		}
	}

	jship_check_drain(j);
}

static void
jship_gc_submit(struct s3_jship *j)
{
	struct jship_seg *seg, *tmp;
	char key[JSHIP_KEY_MAX];
	int pass;

	/* Never delete S3 segments before s3_jship_start(): an attach that
	 * fails after replay (e.g. takeover detected before shipping starts)
	 * drains on unwind and must leave S3 untouched. */
	if (!j->started || j->gc_submitting) {
		return;
	}

	/* Submit blocking segments first: they hold up all journal shipping,
	 * whereas older pre-checkpoint segments are non-urgent garbage. */
	j->gc_submitting = true;
	for (pass = (j->n_blocking > 0) ? 0 : 1; pass < 2; pass++) {
		bool want_blocking = (pass == 0);

		TAILQ_FOREACH_SAFE(seg, &j->segs, link, tmp) {
			int rc;

			if (j->gc_inflight >= JSHIP_GC_MAX_INFLIGHT) {
				goto out;
			}
			if (seg->state != JSEG_GC_PENDING ||
			    seg->blocking != want_blocking) {
				continue;
			}
			(void)jship_seg_key(j, seg->first, seg->last, key,
					    sizeof(key));
			seg->state = JSEG_GC_INFLIGHT;
			j->gc_inflight++;
			rc = s3_delete(j->client, key, jship_gc_done, seg);
			if (rc != 0) {
				j->gc_inflight--;
				seg->state = JSEG_GC_PENDING;
				if (seg->blocking) {
					j->gc_blocking_failures++;
				}
				goto out;
			}
		}
	}
out:
	j->gc_submitting = false;
}

/* ==========================================================================
 * Retired objects
 * ========================================================================== */

static void
jship_release_retires(struct s3_jship *j)
{
	struct jship_retire *r;

	while ((r = STAILQ_FIRST(&j->retires)) != NULL &&
	       r->barrier <= j->s3_lsn) {
		char key[JSHIP_KEY_MAX];
		int rc;

		STAILQ_REMOVE_HEAD(&j->retires, link);
		j->n_retires--;

		s3_chunk_data_key(j->prefix, &r->uuid, key, sizeof(key));
		/* Fire-and-forget, as the delete it replaces was: the mapping
		 * is durable in S3 now, so a failed delete is an orphan and
		 * nothing worse. */
		rc = s3_delete(j->client, key, NULL, NULL);
		if (rc != 0) {
			SPDK_WARNLOG("Could not submit delete for the superseded "
				     "object (key=%s): %s\n", key,
				     spdk_strerror(-rc));
		} else {
			j->retires_released++;
		}
		free(r);
	}
}

int
s3_jship_retire(struct s3_jship *j, const struct spdk_uuid *uuid)
{
	struct jship_retire *r;

	if (!j || !uuid || spdk_uuid_is_null(uuid)) {
		return -EINVAL;
	}
	r = calloc(1, sizeof(*r));
	if (!r) {
		return -ENOMEM;
	}
	spdk_uuid_copy(&r->uuid, uuid);
	r->barrier = j->resolved_lsn;
	STAILQ_INSERT_TAIL(&j->retires, r, link);
	j->n_retires++;

	/* Normally the barrier is ahead of S3 and this does nothing. */
	jship_release_retires(j);
	return 0;
}

/* ==========================================================================
 * Buffering
 * ========================================================================== */

static int
jship_buffer_record(struct s3_jship *j, const struct s3_journal_record *rec)
{
	if (j->n_recs == j->cap_recs) {
		uint32_t cap = j->cap_recs ? j->cap_recs * 2 : 256;
		struct s3_journal_record *grown;

		grown = realloc(j->recs, (size_t)cap * sizeof(*grown));
		if (!grown) {
			return -ENOMEM;
		}
		j->recs = grown;
		j->cap_recs = cap;
	}
	if (j->n_recs > 0 && rec->lsn <= j->recs[j->n_recs - 1].lsn) {
		j->recs_unsorted = true;
	}
	j->recs[j->n_recs++] = *rec;
	return 0;
}

/* Drop buffered records at or below \c lsn. recs[] is sorted whenever this
 * runs (sorting happens before shipping, and appends after start arrive in
 * order), so this is a prefix. */
static void
jship_drop_through(struct s3_jship *j, uint64_t lsn)
{
	uint32_t n = 0;

	assert(!j->recs_unsorted);
	while (n < j->n_recs && j->recs[n].lsn <= lsn) {
		n++;
	}
	if (n == 0) {
		return;
	}
	memmove(j->recs, j->recs + n, (size_t)(j->n_recs - n) * sizeof(*j->recs));
	j->n_recs -= n;
}

static int
jship_rec_cmp(const void *a, const void *b)
{
	const struct s3_journal_record *ra = a, *rb = b;

	return ra->lsn < rb->lsn ? -1 : ra->lsn > rb->lsn ? 1 : 0;
}

static void
jship_sort(struct s3_jship *j)
{
	uint32_t i, o = 0;

	if (!j->recs_unsorted) {
		return;
	}
	qsort(j->recs, j->n_recs, sizeof(*j->recs), jship_rec_cmp);
	/* Deduplicate: the same record can reach here twice only through a
	 * caller bug, but a segment with a repeated LSN would fail validation
	 * on every later replay. */
	for (i = 0; i < j->n_recs; i++) {
		if (o > 0 && j->recs[o - 1].lsn == j->recs[i].lsn) {
			continue;
		}
		j->recs[o++] = j->recs[i];
	}
	j->n_recs = o;
	j->recs_unsorted = false;
}

/* A durable record above s3_lsn could not be buffered. Shipping stops below the
 * lowest such LSN, and resumes only once a checkpoint covers the highest. */
static void
jship_note_hole(struct s3_jship *j, uint64_t lsn)
{
	if (j->hole_lsn == 0 || lsn < j->hole_lsn) {
		j->hole_lsn = lsn;
	}
	if (lsn > j->hole_max_lsn) {
		j->hole_max_lsn = lsn;
	}
	SPDK_ERRLOG("'%s': out of memory buffering journal record LSN %" PRIu64
		    " for S3; shipping stops below LSN %" PRIu64 " until a "
		    "checkpoint covers LSN %" PRIu64 "\n", j->prefix, lsn,
		    j->hole_lsn, j->hole_max_lsn);
}

void
s3_jship_on_durable(void *arg, const struct s3_journal_record *rec,
		    uint64_t resolved_lsn)
{
	struct s3_jship *j = arg;

	if (!j) {
		return;
	}

	if (rec && rec->lsn > j->s3_lsn) {
		if (jship_buffer_record(j, rec) != 0) {
			jship_note_hole(j, rec->lsn);
		}
	}

	if (resolved_lsn > j->resolved_lsn) {
		j->resolved_lsn = resolved_lsn;
	}
	if (j->resolved_lsn > j->s3_lsn && j->pending_since_us == 0) {
		j->pending_since_us = jship_now_us();
	}
}

int
s3_jship_backfill(struct s3_jship *j, const struct s3_journal_record *rec)
{
	int rc;

	if (!j || !rec) {
		return -EINVAL;
	}
	if (j->started) {
		return -EBUSY;
	}
	if (j->replay_inflight) {
		/* These records are coming out of S3 right now, so S3 has them
		 * by definition. Accepted silently so the apply callback can be
		 * the same one both replays use. */
		return 0;
	}
	if (rec->lsn <= j->s3_lsn) {
		return 0;
	}
	if (rec->lsn > j->resolved_lsn) {
		j->resolved_lsn = rec->lsn;
	}
	/* resolved_lsn has moved past this record either way, so a record that
	 * cannot be buffered must be recorded as a hole like on_durable() does
	 * -- otherwise the next segment would claim a range it does not hold.
	 * The error is still returned for the caller to log. */
	rc = jship_buffer_record(j, rec);
	if (rc != 0) {
		jship_note_hole(j, rec->lsn);
	}
	return rc;
}

/* ==========================================================================
 * Shipping
 * ========================================================================== */

static void
jship_put_done(void *cb_arg, int status)
{
	struct s3_jship *j = cb_arg;
	uint64_t now = jship_now_us();

	j->put_inflight = false;
	free(j->put_buf);
	j->put_buf = NULL;

	if (status == 0) {
		j->segments_uploaded++;
		j->records_uploaded += j->put_n;
		j->put_failures = 0;

		if (j->put_last > j->s3_lsn) {
			j->s3_lsn = j->put_last;
		}
		jship_drop_through(j, j->s3_lsn);

		/* A checkpoint that landed while this was in flight may already
		 * cover all of it. */
		if (!jship_seg_add(j, j->put_first, j->put_last,
				   j->put_last <= j->ckpt_lsn ? JSEG_GC_PENDING :
				   JSEG_LIVE, false)) {
			/* Only the bookkeeping is lost: the segment is in S3
			 * and the next attach finds it by listing. */
			SPDK_WARNLOG("'%s': out of memory tracking journal segment "
				     "%s\n", j->prefix, j->put_key);
		}

		/* What is still pending arrived after this segment was cut, so
		 * it has been waiting at most since then. */
		j->pending_since_us = j->resolved_lsn > j->s3_lsn ?
				      j->put_started_us : 0;

		SPDK_DEBUGLOG(s3_jship, "'%s': uploaded %s (%u records)\n",
			      j->prefix, j->put_key, j->put_n);

		jship_release_retires(j);
	} else {
		uint64_t backoff;

		j->put_failures++;
		j->segment_upload_failures++;
		backoff = JSHIP_BACKOFF_MIN_US << spdk_min(j->put_failures - 1, 6u);
		backoff = spdk_min(backoff, JSHIP_BACKOFF_MAX_US);
		if (j->draining) {
			/* An unload is waiting on this. Backing off for seconds
			 * would hold it there, and the drain has its own budget
			 * of attempts (S3_JSHIP_DRAIN_MAX_FAILURES) to bound how
			 * long it tries -- so pace the retries by the poll
			 * interval instead of the backoff. */
			backoff = spdk_min(backoff, (uint64_t)S3_JSHIP_POLL_US);
		}
		j->retry_at_us = now + backoff;

		if (j->put_failures == 1 || j->put_failures % 10 == 0) {
			SPDK_ERRLOG("'%s': uploading journal segment %s failed "
				    "(%s, %u in a row); S3 stays at LSN %" PRIu64
				    " and superseded objects are kept until it "
				    "catches up\n", j->prefix, j->put_key,
				    spdk_strerror(-status), j->put_failures,
				    j->s3_lsn);
		}
		if (j->draining && j->put_failures >= S3_JSHIP_DRAIN_MAX_FAILURES) {
			j->drain_gave_up = true;
		}
	}

	jship_gc_submit(j);
	jship_check_drain(j);
}

/* Cut and upload the next segment if one is due. Returns 1 when an upload was
 * started. */
static int
jship_ship(struct s3_jship *j, uint64_t now)
{
	struct s3_jseg_header *hdr;
	uint64_t first, last, limit;
	uint32_t n;
	int rc;

	if (!j->started || j->put_inflight || j->replay_inflight ||
	    j->drain_gave_up) {
		return 0;
	}
	if (j->n_blocking > 0) {
		return 0;
	}

	/* Never claim a range containing a record that could not be buffered. */
	limit = j->hole_lsn ? j->hole_lsn - 1 : j->resolved_lsn;
	if (limit <= j->s3_lsn) {
		return 0;
	}
	if (j->put_failures > 0 && now < j->retry_at_us) {
		return 0;
	}

	jship_sort(j);
	jship_drop_through(j, j->s3_lsn);

	if (!j->draining && j->n_recs < j->max_records &&
	    j->pending_since_us != 0 && now - j->pending_since_us < j->interval_us) {
		return 0;
	}

	n = 0;
	while (n < j->n_recs && n < j->max_records && j->recs[n].lsn <= limit) {
		n++;
	}
	first = j->s3_lsn + 1;
	/* Cut short of the limit only when the segment is full, and then right
	 * after its last record so the next one starts where this ends. */
	if (n == j->max_records && n < j->n_recs && j->recs[n].lsn <= limit) {
		last = j->recs[n - 1].lsn;
	} else {
		last = limit;
	}

	j->put_buf = malloc(sizeof(*hdr) + (size_t)n * JSHIP_REC_SIZE);
	if (!j->put_buf) {
		return 0;
	}
	hdr = j->put_buf;
	memset(hdr, 0, sizeof(*hdr));
	hdr->magic       = S3_JSEG_MAGIC;
	hdr->version     = S3_JSEG_VERSION;
	hdr->num_records = n;
	spdk_uuid_copy(&hdr->lvs_uuid, &j->lvs_uuid);
	hdr->first_lsn   = first;
	hdr->last_lsn    = last;
	if (n > 0) {
		memcpy(hdr + 1, j->recs, (size_t)n * JSHIP_REC_SIZE);
	}
	hdr->records_crc = spdk_crc32c_update(hdr + 1, (size_t)n * JSHIP_REC_SIZE, 0);
	hdr->crc         = jseg_header_crc(hdr);

	j->put_iov.iov_base = j->put_buf;
	j->put_iov.iov_len  = sizeof(*hdr) + (size_t)n * JSHIP_REC_SIZE;
	j->put_first        = first;
	j->put_last         = last;
	j->put_n            = n;
	j->put_started_us   = now;
	(void)jship_seg_key(j, first, last, j->put_key, sizeof(j->put_key));

	j->put_inflight = true;
	rc = s3_put(j->client, j->put_key, &j->put_iov, 1, false,
		    jship_put_done, j);
	if (rc != 0) {
		/* Same accounting as a failed upload, so the backoff and the
		 * drain's give-up apply to submission failures too. */
		jship_put_done(j, rc);
		return 0;
	}
	return 1;
}

int
s3_jship_poll(struct s3_jship *j)
{
	int busy;

	if (!j) {
		return 0;
	}
	jship_gc_submit(j);
	jship_release_retires(j);
	busy = jship_ship(j, jship_now_us());
	jship_check_drain(j);
	return busy;
}

static int
jship_poller_fn(void *arg)
{
	return s3_jship_poll(arg) ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}

int
s3_jship_start(struct s3_jship *j, uint64_t resolved_lsn)
{
	if (!j) {
		return -EINVAL;
	}
	if (j->started) {
		return -EALREADY;
	}

	if (resolved_lsn > j->resolved_lsn) {
		j->resolved_lsn = resolved_lsn;
	}
	if (j->resolved_lsn < j->s3_lsn) {
		/* The local journal is behind what S3 already has -- a node that
		 * is not the one that wrote it. Nothing local to ship. */
		j->resolved_lsn = j->s3_lsn;
	}
	jship_sort(j);
	if (j->n_recs > 0 && j->recs[j->n_recs - 1].lsn > j->resolved_lsn) {
		j->resolved_lsn = j->recs[j->n_recs - 1].lsn;
	}
	if (j->resolved_lsn > j->s3_lsn) {
		/* Backfill: this has been waiting since before the restart, so
		 * ship it first thing. */
		j->pending_since_us = jship_now_us() - j->interval_us;
		SPDK_NOTICELOG("'%s': %u journal record(s) up to LSN %" PRIu64
			       " are not in S3 yet (S3 covers LSN %" PRIu64 "); "
			       "uploading them now\n", j->prefix, j->n_recs,
			       j->resolved_lsn, j->s3_lsn);
	}

	if (spdk_get_thread() != NULL) {
		j->poller = SPDK_POLLER_REGISTER(jship_poller_fn, j, S3_JSHIP_POLL_US);
		if (!j->poller) {
			SPDK_ERRLOG("'%s': could not start the journal upload "
				    "poller\n", j->prefix);
			return -ENOMEM;
		}
	}

	j->started = true;
	jship_gc_submit(j);
	return 0;
}

/* ==========================================================================
 * Checkpoints
 * ========================================================================== */

void
s3_jship_checkpointed(struct s3_jship *j, uint64_t lsn)
{
	struct jship_seg *seg;

	if (!j) {
		return;
	}
	if (lsn > j->ckpt_lsn) {
		j->ckpt_lsn = lsn;
	}
	if (lsn > j->s3_lsn) {
		j->s3_lsn = lsn;
		jship_sort(j);
		jship_drop_through(j, lsn);
	}
	if (j->hole_lsn != 0 && lsn >= j->hole_max_lsn) {
		SPDK_NOTICELOG("'%s': checkpoint at LSN %" PRIu64 " covers every "
			       "record that could not be buffered (LSN %" PRIu64
			       "-%" PRIu64 "); journal upload resumes\n", j->prefix,
			       lsn, j->hole_lsn, j->hole_max_lsn);
		j->hole_lsn = 0;
		j->hole_max_lsn = 0;
	}
	if (j->resolved_lsn <= j->s3_lsn) {
		j->pending_since_us = 0;
	}

	TAILQ_FOREACH(seg, &j->segs, link) {
		if (seg->state == JSEG_LIVE && seg->last <= lsn) {
			jship_seg_mark_gc(j, seg);
		}
	}

	jship_release_retires(j);
	jship_gc_submit(j);
}

/* ==========================================================================
 * Drain
 * ========================================================================== */

static void
jship_check_drain(struct s3_jship *j)
{
	s3_jship_cb cb;
	void *arg;
	bool caught_up, stuck_at_hole;

	if (!j->draining || !j->drain_cb) {
		return;
	}
	if (j->put_inflight || j->gc_inflight != 0 || j->replay_inflight) {
		return;
	}

	/* Shipped as far as it can go, or not. A hole is "as far as it can go"
	 * -- waiting longer would not help, only a checkpoint can -- but it is
	 * not caught up: S3 is behind the local journal, and the caller has to
	 * hear it rather than be told the drain succeeded. */
	caught_up = !j->started || j->resolved_lsn <= j->s3_lsn;
	stuck_at_hole = !caught_up && j->hole_lsn != 0 &&
			j->hole_lsn - 1 <= j->s3_lsn;
	if (!caught_up && j->n_blocking > 0 &&
	    j->gc_blocking_failures >= S3_JSHIP_DRAIN_MAX_FAILURES) {
		/* Blocking garbage that would not delete: shipping cannot resume
		 * without it, so this is as far as the drain gets. */
		j->drain_gave_up = true;
	}
	if (!caught_up && !stuck_at_hole && !j->drain_gave_up) {
		return;
	}

	jship_release_retires(j);
	if (!caught_up || j->n_retires > 0) {
		struct jship_retire *r;

		SPDK_WARNLOG("'%s': unloading with S3 at LSN %" PRIu64 " and the "
			     "local journal at %" PRIu64 "; %" PRIu64 " superseded "
			     "object(s) are kept as orphans so that S3 stays "
			     "consistent\n", j->prefix, j->s3_lsn,
			     j->resolved_lsn, j->n_retires);
		while ((r = STAILQ_FIRST(&j->retires)) != NULL) {
			STAILQ_REMOVE_HEAD(&j->retires, link);
			free(r);
			j->n_retires--;
			j->retires_dropped++;
		}
	}

	if (j->poller) {
		spdk_poller_unregister(&j->poller);
	}

	cb = j->drain_cb;
	arg = j->drain_arg;
	j->drain_cb = NULL;
	j->drain_arg = NULL;
	cb(arg, caught_up ? 0 : -EIO);
}

void
s3_jship_drain(struct s3_jship *j, s3_jship_cb cb_fn, void *cb_arg)
{
	assert(cb_fn != NULL);

	if (!j) {
		cb_fn(cb_arg, 0);
		return;
	}
	if (j->drain_cb) {
		cb_fn(cb_arg, -EBUSY);
		return;
	}

	j->draining = true;
	j->drain_cb = cb_fn;
	j->drain_arg = cb_arg;
	/* Due right away rather than at the next interval. */
	j->pending_since_us = j->pending_since_us ? 1 : 0;
	j->put_failures = j->put_failures ? 1 : 0;
	j->gc_blocking_failures = j->gc_blocking_failures ? 1 : 0;
	j->retry_at_us = 0;

	(void)s3_jship_poll(j);
}

void
s3_jship_get_stats(const struct s3_jship *j, struct s3_jship_stats *out)
{
	if (!out) {
		return;
	}
	memset(out, 0, sizeof(*out));
	if (!j) {
		return;
	}
	out->s3_lsn = j->s3_lsn;
	out->resolved_lsn = j->resolved_lsn;
	out->ckpt_lsn = j->ckpt_lsn;
	out->segments_live = j->n_live;
	out->segments_uploaded = j->segments_uploaded;
	out->segment_upload_failures = j->segment_upload_failures;
	out->segments_deleted = j->segments_deleted;
	out->records_uploaded = j->records_uploaded;
	out->records_pending = j->n_recs;
	out->retires_pending = j->n_retires;
	out->retires_released = j->retires_released;
	out->retires_dropped = j->retires_dropped;
}

/* ==========================================================================
 * Replay
 * ========================================================================== */

#define JCAND_USED      0x1
#define JCAND_FOREIGN   0x2

struct jship_cand {
	uint64_t first;
	uint64_t last;
	uint32_t flags;
};

struct jship_replay_ctx {
	struct s3_jship         *j;
	uint64_t                 from_lsn;
	uint64_t                 next;

	s3_jship_apply_cb        apply_fn;
	void                    *apply_arg;
	s3_jship_replay_cb       done_fn;
	void                    *done_arg;

	struct jship_cand       *cands;
	uint32_t                 n_cands;
	uint32_t                 cap_cands;
	uint32_t                 cur;

	char                     list_prefix[JSHIP_KEY_MAX];
	size_t                   list_prefix_len;
	char                     key[JSHIP_KEY_MAX];

	void                    *buf;
	uint64_t                 applied;
	uint64_t                 used;
};

static void jship_replay_pick(struct jship_replay_ctx *rc);

static void
jship_replay_finish(struct jship_replay_ctx *rctx, int status)
{
	struct s3_jship *j = rctx->j;
	s3_jship_replay_cb done_fn = rctx->done_fn;
	void *done_arg = rctx->done_arg;
	uint64_t garbage = 0, beyond = 0;
	uint32_t i;

	j->replay_inflight = false;

	if (status == 0) {
		j->s3_lsn = rctx->next - 1;
		j->ckpt_lsn = rctx->from_lsn;
		if (j->resolved_lsn < j->s3_lsn) {
			j->resolved_lsn = j->s3_lsn;
		}

		for (i = 0; i < rctx->n_cands; i++) {
			const struct jship_cand *c = &rctx->cands[i];
			enum jship_seg_state st = JSEG_LIVE;
			bool blocking = false;

			if (c->flags & JCAND_USED) {
				st = JSEG_LIVE;
			} else if ((c->flags & JCAND_FOREIGN) ||
				   c->last <= rctx->from_lsn) {
				st = JSEG_GC_PENDING;
				garbage++;
			} else if (c->last > j->s3_lsn) {
				/* Past the end of the chain. See "Garbage" in
				 * the header for why it has to go first. */
				st = JSEG_GC_PENDING;
				blocking = true;
				beyond++;
			}
			if (!jship_seg_add(j, c->first, c->last, st, blocking)) {
				status = -ENOMEM;
				break;
			}
		}

		if (beyond > 0) {
			SPDK_WARNLOG("'%s': %" PRIu64 " journal segment(s) in S3 lie "
				     "beyond a gap after LSN %" PRIu64 " and cannot "
				     "be part of this history; deleting them before "
				     "uploading anything new\n", j->prefix, beyond,
				     j->s3_lsn);
		}
		SPDK_NOTICELOG("'%s': journal segments in S3: replayed %" PRIu64
			       " record(s) from %" PRIu64 " segment(s) on top of "
			       "the checkpoint at LSN %" PRIu64 "; S3 covers LSN %"
			       PRIu64 ", %" PRIu64 " stale segment(s) to delete\n",
			       j->prefix, rctx->applied, rctx->used,
			       rctx->from_lsn, j->s3_lsn, garbage + beyond);
	}

	if (status == 0) {
		j->replay_done = true;
	}

	free(rctx->buf);
	free(rctx->cands);
	free(rctx);

	done_fn(done_arg, status == 0 ? j->s3_lsn : 0, status);
}

/* Validate one downloaded segment. 0 = good, 1 = belongs to another lvstore,
 * negative errno = corrupt. */
static int
jship_replay_validate(struct jship_replay_ctx *rctx, const struct jship_cand *c,
		      uint64_t bytes)
{
	const struct s3_jseg_header *hdr = rctx->buf;
	const struct s3_journal_record *recs;
	uint64_t prev = 0;
	uint32_t i;

	if (bytes < sizeof(*hdr) || hdr->magic != S3_JSEG_MAGIC) {
		return -EILSEQ;
	}
	if (hdr->version != S3_JSEG_VERSION) {
		return -EPROTO;
	}
	if (jseg_header_crc(hdr) != hdr->crc) {
		return -EILSEQ;
	}
	if (!spdk_uuid_is_null(&rctx->j->lvs_uuid) &&
	    !spdk_uuid_is_null(&hdr->lvs_uuid) &&
	    spdk_uuid_compare(&hdr->lvs_uuid, &rctx->j->lvs_uuid) != 0) {
		return 1;
	}
	if (hdr->first_lsn != c->first || hdr->last_lsn != c->last) {
		return -EILSEQ;
	}
	if (hdr->num_records > S3_JSHIP_MAX_RECORDS_CEILING ||
	    bytes != sizeof(*hdr) + (uint64_t)hdr->num_records * JSHIP_REC_SIZE) {
		return -EILSEQ;
	}
	recs = (const struct s3_journal_record *)(hdr + 1);
	if (spdk_crc32c_update(recs, (size_t)hdr->num_records * JSHIP_REC_SIZE, 0) !=
	    hdr->records_crc) {
		return -EILSEQ;
	}
	for (i = 0; i < hdr->num_records; i++) {
		if (!s3_journal_record_is_valid(&recs[i]) ||
		    recs[i].lsn < c->first || recs[i].lsn > c->last ||
		    recs[i].lsn <= prev) {
			return -EILSEQ;
		}
		prev = recs[i].lsn;
	}
	return 0;
}

static void
jship_replay_got(void *cb_arg, uint64_t bytes_read, int status)
{
	struct jship_replay_ctx *rctx = cb_arg;
	struct jship_cand *c = &rctx->cands[rctx->cur];
	const struct s3_jseg_header *hdr = rctx->buf;
	const struct s3_journal_record *recs;
	uint32_t i;
	int rc;

	if (status == -ENOENT) {
		/* Listed a moment ago and gone now. The only thing in this tree
		 * that deletes a segment the chain still needs is another holder
		 * of this lvstore -- retiring what its checkpoint covers, or
		 * clearing debris its own (different) chain does not reach.
		 *
		 * Skipping it would be the worst answer: the chain would end
		 * here, every later segment would count as "beyond a gap", and
		 * finish() would schedule them for deletion ahead of any upload
		 * -- records that may exist nowhere else, gone because of a race
		 * this attach lost. Fail instead and delete nothing; a retry
		 * lists again and sees whatever the other side left. */
		SPDK_ERRLOG("'%s': journal segment %s was listed but has vanished "
			    "-- is another node collecting this lvstore? Refusing "
			    "to replay a chain with a hole in it\n",
			    rctx->j->prefix, rctx->key);
		jship_replay_finish(rctx, -EILSEQ);
		return;
	}
	if (status != 0) {
		SPDK_ERRLOG("'%s': could not download journal segment %s: %s\n",
			    rctx->j->prefix, rctx->key, spdk_strerror(-status));
		jship_replay_finish(rctx, status);
		return;
	}

	rc = jship_replay_validate(rctx, c, bytes_read);
	if (rc == 1) {
		SPDK_WARNLOG("'%s': journal segment %s belongs to another lvstore "
			     "that used this prefix; ignoring it\n",
			     rctx->j->prefix, rctx->key);
		c->flags |= JCAND_FOREIGN;
		jship_replay_pick(rctx);
		return;
	}
	if (rc != 0) {
		SPDK_ERRLOG("'%s': journal segment %s is corrupt (%s, %" PRIu64
			    " bytes); refusing to rebuild the chunk map from a "
			    "history with a hole in it\n", rctx->j->prefix,
			    rctx->key, spdk_strerror(-rc), bytes_read);
		jship_replay_finish(rctx, rc == -EPROTO ? -EPROTO : -EILSEQ);
		return;
	}

	recs = (const struct s3_journal_record *)(hdr + 1);
	for (i = 0; i < hdr->num_records; i++) {
		if (recs[i].lsn < rctx->next) {
			continue;
		}
		rc = rctx->apply_fn(rctx->apply_arg, &recs[i]);
		if (rc != 0) {
			SPDK_ERRLOG("'%s': applying LSN %" PRIu64 " from journal "
				    "segment %s failed: %d\n", rctx->j->prefix,
				    recs[i].lsn, rctx->key, rc);
			jship_replay_finish(rctx, rc);
			return;
		}
		rctx->applied++;
	}

	c->flags |= JCAND_USED;
	rctx->used++;
	rctx->next = c->last + 1;
	jship_replay_pick(rctx);
}

/* Follow the chain one link: of the segments that cover `next`, take the one
 * reaching furthest. */
static void
jship_replay_pick(struct jship_replay_ctx *rctx)
{
	struct jship_cand *best = NULL;
	uint32_t i;
	int rc;

	for (i = 0; i < rctx->n_cands; i++) {
		struct jship_cand *c = &rctx->cands[i];

		if (c->flags & (JCAND_USED | JCAND_FOREIGN)) {
			continue;
		}
		if (c->first > rctx->next || c->last < rctx->next) {
			continue;
		}
		if (!best || c->last > best->last) {
			best = c;
		}
	}
	if (!best) {
		jship_replay_finish(rctx, 0);
		return;
	}

	rctx->cur = (uint32_t)(best - rctx->cands);
	(void)jship_seg_key(rctx->j, best->first, best->last, rctx->key,
			    sizeof(rctx->key));
	/* Asking for the largest possible segment: S3 shortens a range that runs
	 * past the end of the object, so one GET returns the whole thing without
	 * a HEAD first. */
	rc = s3_get_range(rctx->j->client, rctx->key, 0, JSHIP_SEG_MAX_BYTES,
			  rctx->buf, jship_replay_got, rctx);
	if (rc != 0) {
		jship_replay_finish(rctx, rc);
	}
}

static int
jship_cand_cmp(const void *a, const void *b)
{
	const struct jship_cand *ca = a, *cb = b;

	if (ca->first != cb->first) {
		return ca->first < cb->first ? -1 : 1;
	}
	return ca->last > cb->last ? -1 : ca->last < cb->last ? 1 : 0;
}

static void
jship_replay_listed(void *cb_arg, const char *const *keys, uint32_t n_keys,
		    const char *next_token, int status)
{
	struct jship_replay_ctx *rctx = cb_arg;
	uint32_t i;
	int rc;

	if (status != 0) {
		SPDK_ERRLOG("'%s': listing journal segments failed: %s\n",
			    rctx->j->prefix, spdk_strerror(-status));
		jship_replay_finish(rctx, status);
		return;
	}

	for (i = 0; i < n_keys; i++) {
		uint64_t first, last;

		if (strncmp(keys[i], rctx->list_prefix, rctx->list_prefix_len) != 0 ||
		    !jship_parse_seg_name(keys[i] + rctx->list_prefix_len,
					  &first, &last)) {
			SPDK_WARNLOG("'%s': ignoring unexpected object %s under the "
				     "journal prefix\n", rctx->j->prefix, keys[i]);
			continue;
		}
		if (rctx->n_cands == rctx->cap_cands) {
			uint32_t cap = rctx->cap_cands ? rctx->cap_cands * 2 : 64;
			struct jship_cand *grown;

			grown = realloc(rctx->cands, (size_t)cap * sizeof(*grown));
			if (!grown) {
				jship_replay_finish(rctx, -ENOMEM);
				return;
			}
			rctx->cands = grown;
			rctx->cap_cands = cap;
		}
		rctx->cands[rctx->n_cands].first = first;
		rctx->cands[rctx->n_cands].last = last;
		rctx->cands[rctx->n_cands].flags = 0;
		rctx->n_cands++;
	}

	if (next_token) {
		rc = s3_list(rctx->j->client, rctx->list_prefix, next_token, 0,
			     jship_replay_listed, rctx);
		if (rc != 0) {
			jship_replay_finish(rctx, rc);
		}
		return;
	}

	qsort(rctx->cands, rctx->n_cands, sizeof(*rctx->cands), jship_cand_cmp);

	rctx->buf = malloc(JSHIP_SEG_MAX_BYTES);
	if (!rctx->buf) {
		jship_replay_finish(rctx, -ENOMEM);
		return;
	}
	jship_replay_pick(rctx);
}

void
s3_jship_replay(struct s3_jship *j, uint64_t from_lsn,
		s3_jship_apply_cb apply_fn, void *apply_arg,
		s3_jship_replay_cb done_fn, void *done_arg)
{
	struct jship_replay_ctx *rctx;
	int rc;

	assert(done_fn != NULL);

	if (!j || !apply_fn) {
		done_fn(done_arg, 0, -EINVAL);
		return;
	}
	if (j->started || j->replay_done || j->replay_inflight) {
		done_fn(done_arg, 0, -EBUSY);
		return;
	}

	rctx = calloc(1, sizeof(*rctx));
	if (!rctx) {
		done_fn(done_arg, 0, -ENOMEM);
		return;
	}
	rctx->j         = j;
	rctx->from_lsn  = from_lsn;
	rctx->next      = from_lsn + 1;
	rctx->apply_fn  = apply_fn;
	rctx->apply_arg = apply_arg;
	rctx->done_fn   = done_fn;
	rctx->done_arg  = done_arg;

	(void)s3_jship_segment_prefix(j->prefix, rctx->list_prefix,
				      sizeof(rctx->list_prefix));
	rctx->list_prefix_len = strlen(rctx->list_prefix);

	j->replay_inflight = true;
	rc = s3_list(j->client, rctx->list_prefix, NULL, 0,
		     jship_replay_listed, rctx);
	if (rc != 0) {
		jship_replay_finish(rctx, rc);
	}
}

/* ==========================================================================
 * Chain extension probe
 * ========================================================================== */

struct jship_ext_ctx {
	struct s3_client        *client;
	uint64_t                 lsn;
	char                     list_prefix[JSHIP_KEY_MAX];
	size_t                   list_prefix_len;
	s3_jship_extension_cb    cb_fn;
	void                    *cb_arg;
};

static void
jship_ext_finish(struct jship_ext_ctx *ctx, bool found, uint64_t first,
		 uint64_t last, int status)
{
	s3_jship_extension_cb cb_fn = ctx->cb_fn;
	void *cb_arg = ctx->cb_arg;

	free(ctx);
	cb_fn(cb_arg, found, first, last, status);
}

static void
jship_ext_listed(void *cb_arg, const char *const *keys, uint32_t n_keys,
		 const char *next_token, int status)
{
	struct jship_ext_ctx *ctx = cb_arg;
	uint32_t i;
	int rc;

	if (status != 0) {
		jship_ext_finish(ctx, false, 0, 0, status);
		return;
	}

	for (i = 0; i < n_keys; i++) {
		uint64_t first, last;

		if (strncmp(keys[i], ctx->list_prefix, ctx->list_prefix_len) != 0 ||
		    !jship_parse_seg_name(keys[i] + ctx->list_prefix_len,
					  &first, &last)) {
			continue;
		}
		if (last > ctx->lsn && first <= ctx->lsn + 1) {
			jship_ext_finish(ctx, true, first, last, 0);
			return;
		}
	}

	if (!next_token) {
		jship_ext_finish(ctx, false, 0, 0, 0);
		return;
	}
	rc = s3_list(ctx->client, ctx->list_prefix, next_token, 0,
		     jship_ext_listed, ctx);
	if (rc != 0) {
		jship_ext_finish(ctx, false, 0, 0, rc);
	}
}

void
s3_jship_find_extension(struct s3_client *client, const char *prefix,
			uint64_t lsn, s3_jship_extension_cb cb_fn, void *cb_arg)
{
	struct jship_ext_ctx *ctx;
	int rc;

	assert(cb_fn != NULL);

	if (!client || !prefix || lsn == UINT64_MAX) {
		cb_fn(cb_arg, false, 0, 0, -EINVAL);
		return;
	}
	ctx = calloc(1, sizeof(*ctx));
	if (!ctx) {
		cb_fn(cb_arg, false, 0, 0, -ENOMEM);
		return;
	}
	ctx->client = client;
	ctx->lsn    = lsn;
	ctx->cb_fn  = cb_fn;
	ctx->cb_arg = cb_arg;

	rc = s3_jship_segment_prefix(prefix, ctx->list_prefix,
				     sizeof(ctx->list_prefix));
	if (rc != 0) {
		jship_ext_finish(ctx, false, 0, 0, rc);
		return;
	}
	ctx->list_prefix_len = strlen(ctx->list_prefix);

	rc = s3_list(client, ctx->list_prefix, NULL, 0, jship_ext_listed, ctx);
	if (rc != 0) {
		jship_ext_finish(ctx, false, 0, 0, rc);
	}
}

SPDK_LOG_REGISTER_COMPONENT(s3_jship)
