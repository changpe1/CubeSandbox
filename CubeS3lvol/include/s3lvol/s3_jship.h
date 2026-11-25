/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/**
 * \file
 * s3_jship -- ship the chunk map journal to S3, so that S3 alone is enough to
 * rebuild the chunk map
 *
 * === Why ===
 *
 * The chunk map is persisted in two pieces: a full snapshot in S3 (the
 * checkpoint, at most every checkpoint_interval_sec) and the journal of every
 * change since, on the *local* device. Lose the node and the second piece goes
 * with it. What S3 is left with is a snapshot that is up to a minute old, and
 * worse than old: the create-once write path deletes a superseded object as soon
 * as the *local* journal has the new mapping, so a good part of that snapshot
 * points at objects that are already gone. Measured on a 4 GiB ext4 volume
 * killed after 50 s of writes: 50 of the 112 objects the checkpoint referenced
 * were 404 -- blobstore's super block among them -- and the attach failed
 * outright. The 61 objects that held the newer data were all still there; only
 * their mappings were missing.
 *
 * This module closes both halves of that:
 *
 *   1. every journal record that becomes durable locally is also uploaded, in
 *      small batches ("segments"), to `<prefix>/meta/journal/`;
 *   2. the object a mapping superseded is deleted only once S3 has the new
 *      mapping -- once a segment or a checkpoint covering it has landed --
 *      instead of as soon as the local journal does (s3_jship_retire()).
 *
 * S3 then always holds a consistent "checkpoint + segments" view: every object
 * it references exists, and it trails the local journal by at most one ship
 * interval.
 *
 * === Segments ===
 *
 *   key      <prefix>/meta/journal/<first_lsn %016x>-<last_lsn %016x>
 *   body     struct s3_jseg_header, then num_records journal records verbatim
 *
 * A segment *covers* [first_lsn, last_lsn]: it holds every record in that range
 * that became durable. It may hold fewer than last - first + 1, because a record
 * whose journal write failed is reported failed to its caller and never
 * committed (see s3_journal_set_durable_listener()), so there is nothing to
 * ship for it. Contiguity is therefore defined on the ranges, not on the
 * records: consecutive segments satisfy next.first == prev.last + 1, and that is
 * what a reader follows.
 *
 * Fixed-width hex keeps lexical order equal to numeric order, which is the order
 * S3 lists in.
 *
 * Only one segment is in flight at a time, and each one starts right after the
 * end of what S3 already covers, so the chain in S3 never has a hole.
 *
 * === Recovery ===
 *
 *   chunk map = checkpoint (LSN C) + segments covering C+1 .. S, in order
 *
 * s3_jship_replay() lists the prefix, follows the chain from C+1 for as long as
 * it is contiguous, and applies what it finds through the same apply function
 * as the local journal. The local journal is then replayed from S rather than C:
 * on the node that wrote it, everything up to S is already applied; on any other
 * node, whatever is in its local journal below S is somebody else's history.
 * Records the local journal holds above S (the tail that had not been shipped
 * when the process stopped) are fed back through s3_jship_backfill() and
 * shipped first thing.
 *
 * === Garbage ===
 *
 * A checkpoint makes every segment ending at or below its LSN redundant; those
 * are deleted once the checkpoint upload succeeds (s3_jship_checkpointed()).
 * Segments a replay finds below the checkpoint, from another lvstore that used
 * the same prefix, or *beyond* a gap in the chain, are deleted after the
 * replay. The last kind is deleted *before* anything new is shipped: a new
 * segment starting right after the gap could otherwise be chained, by a later
 * reader, into a stale segment that happens to start where it ends.
 *
 * === What this does not do ===
 *
 * It does not fence. Two processes writing the same prefix produce two
 * interleaved histories, and nothing here can tell which one a segment belongs
 * to beyond the lvstore UUID. Taking over from a node that may still be running
 * needs an owner lease with a generation in every segment, which is a separate
 * change.
 *
 * Nor does it make the ring of not-yet-uploaded *data* survive the node: a write
 * the guest flushed but that is still waiting in the write-back ring is gone
 * with it. That is bounded by the flusher's hold-back, not by this module.
 *
 * === Threading ===
 *
 * Owner thread only, like the journal it ships. S3 completions are bounced back
 * to it by the client.
 */

#ifndef S3LVOL_S3_JSHIP_H
#define S3LVOL_S3_JSHIP_H

#include "spdk/stdinc.h"
#include "spdk/assert.h"
#include "spdk/uuid.h"

#include "s3lvol/s3_client.h"
#include "s3lvol/s3_journal.h"

#ifdef __cplusplus
extern "C" {
#endif

/* "S3LVJSEG" */
#define S3_JSEG_MAGIC           0x53334C564A534547ULL
#define S3_JSEG_VERSION         1

/* Defaults. The interval is the recovery point objective for mappings: a node
 * lost now loses at most this much of the chunk map's recent history (the
 * objects themselves are kept until it ships, so nothing it does ship ever
 * points at a deleted object). */
#define S3_JSHIP_DEFAULT_INTERVAL_MS    1000
#define S3_JSHIP_DEFAULT_MAX_RECORDS    16384
#define S3_JSHIP_MAX_RECORDS_CEILING    65536

/* How often the poller looks. Shipping itself is paced by the interval; this
 * only bounds how late a due segment can start. */
#define S3_JSHIP_POLL_US                20000

/* A drain (unload) keeps retrying a failing upload this many times before it
 * gives up and lets the unload proceed with S3 behind. The local journal still
 * has everything, so a restart on the same node loses nothing. */
#define S3_JSHIP_DRAIN_MAX_FAILURES     5

/* On-S3 header. Field order is fixed once shipped; take new fields from
 * reserved and bump the version for anything that changes meaning. */
struct s3_jseg_header {
	uint64_t         magic;
	uint32_t         version;
	uint32_t         num_records;

	/* The lvstore this belongs to. A prefix can be reused by a later
	 * lvstore (create with force=true); its leftovers must not be chained
	 * into the new one's history. */
	struct spdk_uuid lvs_uuid;

	/* The LSN range this segment covers, inclusive at both ends. Must equal
	 * the range in the key; a mismatch is corruption. */
	uint64_t         first_lsn;
	uint64_t         last_lsn;

	/* CRC32C over the record array. Each record also carries its own CRC,
	 * which is checked as well; this one catches a truncated or reordered
	 * array, which per-record CRCs cannot. */
	uint32_t         records_crc;

	/* CRC32C over this header, itself counted as zero. */
	uint32_t         crc;

	uint8_t          reserved[8];
} __attribute__((packed));

SPDK_STATIC_ASSERT(sizeof(struct s3_jseg_header) == 64,
		   "journal segment header must stay 64 bytes");

struct s3_jship;

struct s3_jship_opts {
	/* Upload whatever has accumulated at least this often. 0 = default. */
	uint32_t interval_ms;

	/* Records per segment; reaching it ships immediately. 0 = default. */
	uint32_t max_records;
};

struct s3_jship_stats {
	/* Highest LSN S3 covers: the end of the segment chain, or the last
	 * checkpoint if that is further. */
	uint64_t s3_lsn;
	/* Highest LSN the local journal has resolved (durable or failed). */
	uint64_t resolved_lsn;
	/* LSN of the last checkpoint this module was told about. */
	uint64_t ckpt_lsn;

	uint64_t segments_live;
	uint64_t segments_uploaded;
	uint64_t segment_upload_failures;
	uint64_t segments_deleted;
	uint64_t records_uploaded;
	uint64_t records_pending;

	/* Superseded objects waiting for S3 to catch up, and how many have been
	 * released for deletion so far. */
	uint64_t retires_pending;
	uint64_t retires_released;
	/* Objects whose deletion was given up on at unload because S3 never
	 * caught up. They are orphans now. */
	uint64_t retires_dropped;
};

typedef void (*s3_jship_cb)(void *cb_arg, int status);

/**
 * \param prefix    the lvstore's key prefix (its name)
 * \param lvs_uuid  stamped into every segment and checked on replay
 */
int s3_jship_create(struct s3_client *client, const char *prefix,
		    const struct spdk_uuid *lvs_uuid,
		    const struct s3_jship_opts *opts, struct s3_jship **out);

/**
 * Stamp the lvstore UUID in once it is known.
 *
 * The create path needs this: blobstore assigns the UUID and will not accept
 * one from outside, so it does not exist yet when the journal -- and therefore
 * this -- has to be running. Segments written before it is set carry all-zeroes
 * and are accepted by any replay of this prefix; it is the prefix being reused
 * by a *different* lvstore that the UUID guards against, and that cannot have
 * happened yet for segments this process wrote.
 *
 * Returns -EEXIST when a different UUID is already set, which would cut the
 * segment chain in two.
 */
int s3_jship_set_lvs_uuid(struct s3_jship *jship,
			  const struct spdk_uuid *lvs_uuid);

/**
 * Free. The caller must have drained first (or never started); anything still in
 * flight would complete into freed memory, so this asserts and leaks instead.
 */
void s3_jship_destroy(struct s3_jship *jship);

/**
 * Rebuild the part of the chunk map that S3 holds above \c from_lsn.
 *
 * \c from_lsn is the checkpoint's LSN. Every segment chained from \c from_lsn+1
 * is downloaded and its records with LSN > from_lsn are passed to \c apply_fn,
 * in LSN order. \c done_fn receives the LSN the chain ends at (== from_lsn when
 * S3 has nothing beyond the checkpoint).
 *
 * A segment that fails validation fails the replay with -EILSEQ: an S3 PUT is
 * atomic, so there is no torn tail to tolerate, and stopping quietly at a
 * corrupt segment would discard mappings without anybody knowing.
 *
 * Must run before s3_jship_start(), at most once.
 */
typedef int (*s3_jship_apply_cb)(void *cb_arg,
				 const struct s3_journal_record *rec);
typedef void (*s3_jship_replay_cb)(void *cb_arg, uint64_t s3_lsn, int status);

void s3_jship_replay(struct s3_jship *jship, uint64_t from_lsn,
		     s3_jship_apply_cb apply_fn, void *apply_arg,
		     s3_jship_replay_cb done_fn, void *done_arg);

/**
 * Hand over a record the local journal replay found above S3's LSN:
 * it is durable locally but S3 does not have it yet. Order does not matter
 * (the local scan is physical, not LSN, order after a wrap). Before
 * s3_jship_start() only.
 */
int s3_jship_backfill(struct s3_jship *jship,
		      const struct s3_journal_record *rec);

/**
 * Start shipping. \c resolved_lsn is the highest LSN the local journal has
 * assigned so far (its next LSN minus one). Registers the poller when called on
 * an SPDK thread; without one (unit tests) the caller drives s3_jship_poll().
 */
int s3_jship_start(struct s3_jship *jship, uint64_t resolved_lsn);

/** s3_journal_durable_cb for s3_journal_set_durable_listener(). */
void s3_jship_on_durable(void *arg, const struct s3_journal_record *rec,
			 uint64_t resolved_lsn);

/**
 * The mapping that pointed at `<prefix>/data/<uuid>` has been replaced, and the
 * replacement is durable in the local journal. Delete the object once S3 has
 * the replacement too.
 *
 * Returns 0 when queued, or a negative errno, in which case the caller should
 * fall back to what it did before (delete right away) or leak it.
 */
int s3_jship_retire(struct s3_jship *jship, const struct spdk_uuid *uuid);

/**
 * A checkpoint covering \c lsn has been uploaded. Everything at or below it no
 * longer needs a segment: S3 has it through the snapshot.
 */
void s3_jship_checkpointed(struct s3_jship *jship, uint64_t lsn);

/**
 * Ship everything, release every retired object whose replacement is now in S3,
 * and call back once nothing is in flight any more. Used on unload. Gives up
 * after S3_JSHIP_DRAIN_MAX_FAILURES consecutive failed uploads (status
 * -EIO); the local journal still has everything in that case.
 */
void s3_jship_drain(struct s3_jship *jship, s3_jship_cb cb_fn, void *cb_arg);

void s3_jship_get_stats(const struct s3_jship *jship,
			struct s3_jship_stats *out);

/** One round of the poller's work. Exposed for tests; returns non-zero when
 *  something was started. */
int s3_jship_poll(struct s3_jship *jship);

/** `<prefix>/meta/journal/`, for callers that list or delete segments. */
int s3_jship_segment_prefix(const char *prefix, char *out, size_t out_len);

/**
 * \param found        a segment continues the chain past the LSN asked about
 * \param first, last  its range, when found
 */
typedef void (*s3_jship_extension_cb)(void *cb_arg, bool found, uint64_t first,
				      uint64_t last, int status);

/**
 * Does S3 hold a segment that continues the chain ending at \c lsn -- one with
 * first <= lsn + 1 and last > lsn, which is exactly what replay would pick
 * next?
 *
 * Lists the segment keys only; nothing is downloaded. Segments that start past
 * lsn + 1 do not count: replay can never reach them from \c lsn, and the next
 * attach deletes them as debris beyond a gap.
 *
 * For adopt_incarnation, which may only hand an lvstore back while the
 * generation that took it over has not extended the chain (s3_incarnation.h).
 *
 * Asynchronous; the callback may fire before this returns.
 */
void s3_jship_find_extension(struct s3_client *client, const char *prefix,
			     uint64_t lsn, s3_jship_extension_cb cb_fn,
			     void *cb_arg);

#ifdef __cplusplus
}
#endif

#endif /* S3LVOL_S3_JSHIP_H */
