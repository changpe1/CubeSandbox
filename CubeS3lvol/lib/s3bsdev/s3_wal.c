/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   s3_wal -- write-ahead log on the local bdev 
 *
 *   Design rationale, the disk format and the durability contract are in
 *   include/s3lvol/s3_wal.h. Things to keep in mind while reading this file:
 *
 *   1. *Two batch writes may be in flight.* The second write starts as soon as
 *      it is assembled, even while the first write is still outstanding. Both
 *      land at consecutive ring offsets, so recovery can still scan linearly.
 *      A single flush then covers every write that has completed, and callers
 *      are acknowledged in seq order. The old rule submitted the second write
 *      only after the first flush, which left the disk idle during fdatasync.
 *   2. *A batch is durable only after write plus flush.* The two are treated as
 *      one commit unit and callers are acknowledged from the flush completion,
 *      never from the write completion. On aio the flush is fsync(); on nvme it
 *      is a Flush command.
 *   3. *seq is assigned when an op is queued*, so queue order equals seq order.
 *      Same reasoning as the journal.
 *   4. Batch atomicity comes from S3_WAL_F_LAST_IN_BATCH plus the two CRCs.
 *      Recovery accepts a batch only when it is closed and fully verified, so a
 *      torn tail is discarded whole rather than half-applied (W4).
 */

#include "spdk/stdinc.h"
#include "spdk/bdev.h"
#include "spdk/crc32.h"
#include "spdk/env.h"
#include "spdk/log.h"
#include "spdk/queue.h"
#include "spdk/thread.h"
#include "spdk/util.h"

#include "s3lvol/s3_wal.h"
#include "s3lvol/s3_local_qos.h"

struct s3_wal_replay_range {
	uint64_t first;
	uint64_t last;
};

enum s3_wal_state {
	S3_WAL_RUNNING,
	S3_WAL_BACKPRESSURE,
	S3_WAL_CLOSING,
	S3_WAL_FAILED,
};

/* One queued append. The payload is copied into the batch buffer when the batch
 * is assembled. The caller keeps the bytes alive until the callback. */
struct s3_wal_op {
	struct s3_wal_entry_hdr      hdr;

	/* Borrowed caller data, or NULL for metadata-only entries. Not owned:
	 * the batch memcpy is the only copy, and it happens before the callback. */
	const void                  *payload;
	uint32_t                     payload_len;

	s3_wal_cb                    cb_fn;
	void                        *cb_arg;

	STAILQ_ENTRY(s3_wal_op)      link;
};

STAILQ_HEAD(s3_wal_ops, s3_wal_op);

struct s3_wal {
	struct spdk_bdev_desc       *desc;
	struct spdk_io_channel      *ch;
	struct s3_local_qos         *qos;

	/* Absolute byte offset of the WAL region on the bdev. */
	uint64_t     region_offset;
	uint64_t                     region_size;

	/* Absolute offset of segment 0, i.e. just past the A/B super slots. */
	uint64_t                     ring_offset;

	uint32_t                     seg_size;
	uint32_t                     seg_count;

	/* Highest seq written into each segment, indexed by segment number.
	 *
	 * Truncation needs it: the flusher reports "everything up to seq X is in
	 * S3", and a segment may only be released when *all* of its entries are
	 * below that. Without this the only safe answer is "release nothing",
	 * which is what the first version did.
	 *
	 * Not persisted. After a crash the ring is rescanned from ckpt_head
	 * anyway, and the scan rebuilds it. */
	uint64_t *seg_max_seq;

	/* Ring positions relative to ring_offset. */
	uint64_t                     head;
	uint64_t                     tail;

	uint64_t                     seq_next;
	uint64_t                     epoch;

	uint64_t                     ckpt_head;
	uint64_t                     ckpt_seq;
	struct s3_wal_replay_range  *replay_ranges;
	uint32_t                     replay_range_count;
	uint32_t                     replay_range_capacity;

	uint64_t                     batch_id_next;

	/* Which super slot to write next, and the generation stamped on it. */
	uint32_t                     super_slot;
	uint64_t                     slot_gen;

	/* Queued ops, the ops carried by the first unflushed batch, the ops
	 * carried by the second unflushed batch, and the ops already assembled
	 * into the idle buffer for the next write. */
	struct s3_wal_ops            pending;
	struct s3_wal_ops            writing;
	struct s3_wal_ops            writing2;
	struct s3_wal_ops            prepared;

	uint32_t                     pending_ops;
	uint64_t                     pending_bytes;
	uint64_t                     pending_since_tsc;

	/* 4 KiB aligned, DMA safe, allocated once (I5). Two buffers so the
	 * next batch can be assembled while the current one is in flight. */
	void                        *batch_buf[2];
	uint8_t                      batch_idx;

	/* Length of the batch in flight, needed to advance head on completion. */
	uint64_t                     batch_len;

	/* Highest seq carried by the batch in flight, recorded into
	 * seg_max_seq[] once it is durable. */
	uint64_t                     batch_max_seq;

	bool                         batch_in_flight;

	/* Second batch write, submitted while the first may still be in flight. */
	bool                         batch2_active;
	uint8_t                      batch2_idx;
	uint64_t                     batch2_len;
	uint64_t                     batch2_max_seq;

	uint32_t                     writes_in_flight;
	bool                         flush_in_flight;
	bool                         write_failed;

	/* The idle buffer already holds a complete next batch. */
	bool                         prepared_ready;
	uint64_t                     prepared_len;
	uint64_t                     prepared_max_seq;

	/* Drives the batch age trigger. */
	struct spdk_poller          *batch_poller;

	bool                         qos_hold;

	/* Scratch for super reads and writes. */
	void                        *super_buf;

	enum s3_wal_state            state;

	/* Set while formatting or replaying: appends are refused. */
	bool                         busy;

	struct s3_wal_stats          stats;
};

/* ==========================================================================
 * Geometry helpers
 * ========================================================================== */

/* Usable ring capacity. The trailing slack is excluded so that a batch never
 * has to straddle the end of the region. */
static uint64_t
wal_capacity(const struct s3_wal *wal)
{
	return (uint64_t)wal->seg_size * wal->seg_count;
}

static uint64_t
wal_used(const struct s3_wal *wal)
{
	/* head only ever moves forward and tail follows it, so the difference is
	 * the outstanding byte count even though both wrap. */
	return wal->head - wal->tail;
}

/* Absolute bdev offset for a logical ring position. */
static uint64_t
wal_disk_offset(const struct s3_wal *wal, uint64_t ring_pos)
{
	return wal->ring_offset + (ring_pos % wal_capacity(wal));
}

static uint64_t
wal_seg_of(const struct s3_wal *wal, uint64_t ring_pos)
{
	return (ring_pos % wal_capacity(wal)) / wal->seg_size;
}

/* Bytes left in the segment containing ring_pos. */
static uint64_t
wal_seg_remaining(const struct s3_wal *wal, uint64_t ring_pos)
{
	uint64_t off_in_seg = (ring_pos % wal_capacity(wal)) % wal->seg_size;

	return wal->seg_size - off_in_seg;
}

/* seq packs the epoch so a stale log cannot be mistaken for a current one. */
static uint64_t
wal_make_seq(const struct s3_wal *wal, uint64_t local)
{
	return (wal->epoch << 48) | (local & 0xFFFFFFFFFFFFULL);
}

/* Remember the highest seq landing in the segment that holds ring_pos.
 *
 * A batch never straddles a segment boundary (wal_kick() closes the segment out
 * first), so one call per batch is enough. */
static void
wal_record_seg_seq(struct s3_wal *wal, uint64_t ring_pos, uint64_t seq)
{
	uint64_t seg;

	if (!wal->seg_max_seq || seq == 0) {
		return;
	}

	seg = wal_seg_of(wal, ring_pos);
	if (seq > wal->seg_max_seq[seg]) {
		wal->seg_max_seq[seg] = seq;
	}
}

static uint32_t
wal_hdr_crc(const struct s3_wal_entry_hdr *hdr)
{
	struct s3_wal_entry_hdr tmp = *hdr;

	tmp.crc_hdr = 0;

	return spdk_crc32c_update(&tmp, sizeof(tmp), ~0u);
}

static uint32_t
wal_super_crc(const struct s3_wal_super *sb)
{
	struct s3_wal_super tmp = *sb;

	tmp.crc = 0;

	return spdk_crc32c_update(&tmp, sizeof(tmp), ~0u);
}

static void
wal_update_state(struct s3_wal *wal)
{
	uint64_t cap = wal_capacity(wal);
	uint64_t used = wal_used(wal);

	if (wal->state == S3_WAL_CLOSING || wal->state == S3_WAL_FAILED) {
		return;
	}

	if (wal->state == S3_WAL_RUNNING) {
		if (used * 100 >= cap * S3_WAL_BACKPRESSURE_ON_PCT) {
			wal->state = S3_WAL_BACKPRESSURE;
			wal->stats.backpressure_events++;
			SPDK_WARNLOG("WAL entering backpressure: %" PRIu64 "/%" PRIu64
				     " bytes used\n", used, cap);
		}
		return;
	}

	/* Hysteresis on the way out, so a log hovering at the threshold does not
	 * flap between states on every append. */
	if (used * 100 <= cap * S3_WAL_BACKPRESSURE_OFF_PCT) {
		wal->state = S3_WAL_RUNNING;
		SPDK_NOTICELOG("WAL leaving backpressure: %" PRIu64 "/%" PRIu64
			       " bytes used\n", used, cap);
	}
}

bool
s3_wal_should_force_flush(const struct s3_wal *wal)
{
	uint64_t cap;

	if (!wal) {
		return false;
	}
	cap = wal_capacity(wal);
	if (cap == 0) {
		return false;
	}
	return wal_used(wal) * 100 >= cap * S3_WAL_FLUSH_FORCE_PCT;
}

/* ==========================================================================
 * Batch assembly and submission
 * ========================================================================== */

static void wal_kick(struct s3_wal *wal);
static void wal_kick_locked(struct s3_wal *wal);

static void
wal_complete_ops(struct s3_wal_op *first, int status)
{
	struct s3_wal_op *op = first, *next;

	while (op) {
		next = STAILQ_NEXT(op, link);

		if (op->cb_fn) {
			op->cb_fn(op->cb_arg, status);
		}
		free(op);

		op = next;
	}
}

static void
wal_fail_pending(struct s3_wal *wal, int status)
{
	struct s3_wal_op *first = STAILQ_FIRST(&wal->pending);

	STAILQ_INIT(&wal->pending);
	wal->pending_ops = 0;
	wal->pending_bytes = 0;

	wal_complete_ops(first, status);
}

static void
wal_fail_prepared(struct s3_wal *wal, int status)
{
	struct s3_wal_op *first = STAILQ_FIRST(&wal->prepared);

	STAILQ_INIT(&wal->prepared);
	wal->prepared_ready = false;
	wal->prepared_len = 0;
	wal->prepared_max_seq = 0;

	wal_complete_ops(first, status);
}

static void
wal_move_ops(struct s3_wal_ops *dst, struct s3_wal_ops *src)
{
	struct s3_wal_op *op;

	while ((op = STAILQ_FIRST(src)) != NULL) {
		STAILQ_REMOVE_HEAD(src, link);
		STAILQ_INSERT_TAIL(dst, op, link);
	}
}

static void wal_kick(struct s3_wal *wal);
static void wal_kick_locked(struct s3_wal *wal);
static void wal_writes_maybe_flush(struct s3_wal *wal);

static void
wal_clear_unflushed(struct s3_wal *wal)
{
	wal->batch_len = 0;
	wal->batch_max_seq = 0;
	wal->batch2_active = false;
	wal->batch2_len = 0;
	wal->batch2_max_seq = 0;
	wal->batch_in_flight = false;
	wal->write_failed = false;
}

/* The flush completed, so every write it covered is durable: acknowledge in
 * seq order. */
static void
wal_flush_done(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	struct s3_wal *wal = cb_arg;
	struct s3_wal_op *batch;
	struct s3_wal_op *batch2;
	int status = success ? 0 : -EIO;

	spdk_bdev_free_io(bdev_io);
	wal->flush_in_flight = false;

	batch = STAILQ_FIRST(&wal->writing);
	STAILQ_INIT(&wal->writing);
	batch2 = STAILQ_FIRST(&wal->writing2);
	STAILQ_INIT(&wal->writing2);

	if (status == 0) {
		/* head advances only now. A batch that failed leaves head where
		 * it was so the space is reused rather than leaving a hole that
		 * recovery would stop at. */
		if (wal->batch_len) {
			wal_record_seg_seq(wal, wal->head, wal->batch_max_seq);
			wal->head += wal->batch_len;
			wal->stats.batches++;
			wal->stats.bytes_written += wal->batch_len;
		}
		if (wal->batch2_active) {
			wal_record_seg_seq(wal, wal->head, wal->batch2_max_seq);
			wal->head += wal->batch2_len;
			wal->stats.batches++;
			wal->stats.bytes_written += wal->batch2_len;
		}
	} else {
		SPDK_ERRLOG("WAL batch flush failed: %d\n", status);
		wal->state = S3_WAL_FAILED;
	}

	wal_clear_unflushed(wal);
	wal_update_state(wal);
	wal_complete_ops(batch, status);
	wal_complete_ops(batch2, status);

	/* Submit any WAL work that arrived with the completions before the
	 * scheduler is allowed to drain dest-cache fills. */
	wal_kick(wal);
	s3_local_qos_meta_end(wal->qos);
}

static void
wal_writes_maybe_flush(struct s3_wal *wal)
{
	struct s3_wal_op *batch;
	struct s3_wal_op *batch2;
	int rc;

	if (wal->writes_in_flight || wal->flush_in_flight) {
		return;
	}
	if (!wal->batch_len && !wal->batch2_active) {
		return;
	}

	if (wal->write_failed) {
		batch = STAILQ_FIRST(&wal->writing);
		STAILQ_INIT(&wal->writing);
		batch2 = STAILQ_FIRST(&wal->writing2);
		STAILQ_INIT(&wal->writing2);
		wal->state = S3_WAL_FAILED;
		wal_clear_unflushed(wal);
		wal_complete_ops(batch, -EIO);
		wal_complete_ops(batch2, -EIO);
		wal_kick(wal);
		return;
	}

	/* write + flush is one commit unit: nobody is acknowledged in between.
	 * One flush covers every write that has already completed. */
	wal->flush_in_flight = true;
	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_flush(wal->desc, wal->ch, 0, 0, wal_flush_done, wal);
	if (rc != 0) {
		batch = STAILQ_FIRST(&wal->writing);
		STAILQ_INIT(&wal->writing);
		batch2 = STAILQ_FIRST(&wal->writing2);
		STAILQ_INIT(&wal->writing2);
		wal->flush_in_flight = false;
		wal_clear_unflushed(wal);

		SPDK_ERRLOG("Failed to submit WAL flush: %d\n", rc);
		wal_complete_ops(batch, rc);
		wal_complete_ops(batch2, rc);
		wal_kick(wal);
		s3_local_qos_meta_end(wal->qos);
	}
}

/* The data reached the device but is not necessarily durable yet, so flush
 * before acknowledging anyone. */
static void
wal_write_done_common(struct s3_wal *wal, bool success, bool second)
{
	(void)second;
	assert(wal->writes_in_flight > 0);
	wal->writes_in_flight--;

	if (!success) {
		wal->write_failed = true;
		SPDK_ERRLOG("WAL batch write failed\n");
	}

	wal_writes_maybe_flush(wal);
	if (!wal->flush_in_flight) {
		wal_kick(wal);
	}
	s3_local_qos_meta_end(wal->qos);
}

static void
wal_write_done(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	spdk_bdev_free_io(bdev_io);
	wal_write_done_common(cb_arg, success, false);
}

static void
wal_write2_done(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	spdk_bdev_free_io(bdev_io);
	wal_write_done_common(cb_arg, success, true);
}

/* Write an END sentinel covering the rest of the current segment.
 *
 * Used when the next op does not fit: rather than splitting an entry across the
 * segment boundary, the remainder is closed off and the op starts the next
 * segment. Recovery treats END as "jump to the next segment". */
static uint64_t
wal_emit_end_sentinel(struct s3_wal *wal, void *buf, uint64_t remaining,
		      uint64_t *max_seq)
{
	struct s3_wal_entry_hdr *hdr = buf;

	assert(remaining >= sizeof(*hdr));
	assert(remaining <= S3_WAL_BATCH_BUF_SIZE);

	memset(buf, 0, remaining);

	hdr->magic       = S3_WAL_ENTRY_MAGIC;
	hdr->type        = S3_WAL_END;
	hdr->flags       = S3_WAL_F_LAST_IN_BATCH;
	hdr->hdr_len     = (uint16_t)sizeof(*hdr);
	hdr->seq         = wal_make_seq(wal, wal->seq_next++);
	hdr->batch_id    = wal->batch_id_next++;
	hdr->payload_len = 0;
	hdr->crc_hdr     = wal_hdr_crc(hdr);

	*max_seq = hdr->seq;

	return remaining;
}

/* Would writing \c len bytes at \c write_pos run into the region the flusher
 * has not released yet?
 *
 * Backpressure (85%) normally keeps this from ever being true, but it only gates
 * *new* appends: ops already queued still have to be written. Refusing here is
 * the last line of defence -- overwriting live entries loses acknowledged
 * writes, which is unrecoverable, whereas failing the batch merely fails I/O
 * that has not been acknowledged. */
static bool
wal_would_overrun_at(const struct s3_wal *wal, uint64_t write_pos, uint64_t len)
{
	return (write_pos - wal->tail) + len > wal_capacity(wal);
}

static uint64_t
wal_next_write_pos(const struct s3_wal *wal)
{
	uint64_t pos = wal->head;

	if (wal->batch_len) {
		pos += wal->batch_len;
	}
	if (wal->batch2_active) {
		pos += wal->batch2_len;
	}
	return pos;
}

static bool
wal_pipeline_busy(const struct s3_wal *wal)
{
	return wal->writes_in_flight || wal->flush_in_flight ||
	       wal->batch_len || wal->batch2_active;
}

static bool
wal_qos_busy(const struct s3_wal *wal)
{
	return wal->pending_ops > 0 || wal_pipeline_busy(wal) ||
	       wal->prepared_ready;
}

static void
wal_qos_refresh(struct s3_wal *wal)
{
	bool busy;

	if (!wal->qos) {
		return;
	}
	busy = wal_qos_busy(wal);
	if (busy == wal->qos_hold) {
		return;
	}
	wal->qos_hold = busy;
	s3_local_qos_set_meta_hold(wal->qos, busy);
}

static bool
wal_pending_ready(const struct s3_wal *wal)
{
	uint64_t age_us;

	if (STAILQ_EMPTY(&wal->pending)) {
		return false;
	}
	if (wal->pending_bytes >= S3_WAL_BATCH_TARGET_BYTES ||
	    wal->pending_ops >= S3_WAL_BATCH_MAX_OPS) {
		return true;
	}
	age_us = (spdk_get_ticks() - wal->pending_since_tsc) * 1000000 /
		 spdk_get_ticks_hz();
	return age_us >= S3_WAL_BATCH_MAX_US;
}

/* Assemble as many pending ops as fit into \c buf, moving them onto \c out.
 *
 * \c write_pos is the ring position this batch will occupy. Returns the padded
 * length, 0 when there is nothing to assemble, or a negative errno. A segment
 * close leaves \c out empty and still returns a positive length. */
static int64_t
wal_assemble(struct s3_wal *wal, void *buf, struct s3_wal_ops *out,
	     uint64_t write_pos, uint64_t *max_seq)
{
	uint64_t seg_left;
	uint64_t used = 0;
	uint8_t *cursor;
	struct s3_wal_op *op;

	if (STAILQ_EMPTY(&wal->pending)) {
		return 0;
	}

	seg_left = wal_seg_remaining(wal, write_pos);
	op = STAILQ_FIRST(&wal->pending);
	if (sizeof(op->hdr) + op->payload_len > seg_left) {
		if (seg_left < sizeof(struct s3_wal_entry_hdr)) {
			/* Not even room for a sentinel. Skip the remainder;
			 * recovery stops on the unreadable bytes and moves on
			 * via the segment jump. Only safe when this batch is
			 * the one about to be written: a prepared batch cannot
			 * advance head while another write is in flight. */
			return -EAGAIN;
		}
		if (wal_would_overrun_at(wal, write_pos, seg_left)) {
			SPDK_ERRLOG("WAL is full: cannot close the segment "
				    "(%" PRIu64 "/%" PRIu64 " bytes used); the "
				    "flusher is not keeping up\n",
				    write_pos - wal->tail, wal_capacity(wal));
			return -ENOSPC;
		}
		return (int64_t)wal_emit_end_sentinel(wal, buf, seg_left, max_seq);
	}

	cursor = buf;
	*max_seq = 0;

	while ((op = STAILQ_FIRST(&wal->pending)) != NULL) {
		uint64_t need = sizeof(op->hdr) + op->payload_len;

		/* Stop at the batch buffer limit, the segment boundary, or the
		 * op-count trigger. Whatever is left stays queued for the next
		 * batch.
		 *
		 * The limit is checked against the *padded* length: the batch is
		 * rounded up to a block before being written (I4), so comparing
		 * the unpadded length would let the padding run off the end of
		 * the buffer. */
		if (SPDK_ALIGN_CEIL(used + need, S3_WAL_BLOCK_SIZE) >
		    S3_WAL_BATCH_BUF_SIZE ||
		    used + need > seg_left) {
			break;
		}

		STAILQ_REMOVE_HEAD(&wal->pending, link);
		wal->pending_ops--;
		wal->pending_bytes -= op->payload_len;

		op->hdr.crc_payload = op->payload_len ?
			spdk_crc32c_update(op->payload, op->payload_len, ~0u) : 0;
		op->hdr.flags &= (uint8_t)~S3_WAL_F_LAST_IN_BATCH;
		op->hdr.crc_hdr = wal_hdr_crc(&op->hdr);

		memcpy(cursor, &op->hdr, sizeof(op->hdr));
		if (op->payload_len) {
			memcpy(cursor + sizeof(op->hdr), op->payload, op->payload_len);
		}

		cursor += need;
		used += need;

		if (op->hdr.seq > *max_seq) {
			*max_seq = op->hdr.seq;
		}

		STAILQ_INSERT_TAIL(out, op, link);
	}

	if (used == 0) {
		/* Nothing fit, which can only mean a single op larger than the
		 * batch buffer got queued. Rejected at submit time, so treat it
		 * as a bug rather than silently stalling. */
		SPDK_ERRLOG("WAL batch assembly made no progress; op too large\n");
		return -EINVAL;
	}

	/* Mark the final entry and recompute its header CRC. Recovery uses this
	 * flag to tell a complete batch from a torn tail (W4). */
	struct s3_wal_op *last = NULL, *iter;

	STAILQ_FOREACH(iter, out, link) {
		last = iter;
	}
	assert(last != NULL);

	last->hdr.flags |= S3_WAL_F_LAST_IN_BATCH;
	last->hdr.crc_hdr = wal_hdr_crc(&last->hdr);

	/* The copy already in the buffer has the old flags, so patch it
	 * in place rather than reassembling. */
	memcpy(cursor - (sizeof(last->hdr) + last->payload_len),
	       &last->hdr, sizeof(last->hdr));

	/* Pad up to a 4 KiB boundary (I4). The tail is zeroed so recovery reads
	 * a zero magic and stops there. */
	uint64_t padded = SPDK_ALIGN_CEIL(used, S3_WAL_BLOCK_SIZE);

	if (padded > used) {
		memset((uint8_t *)buf + used, 0, padded - used);
	}
	used = padded;

	if (wal_would_overrun_at(wal, write_pos, used)) {
		SPDK_ERRLOG("WAL is full: %" PRIu64 "/%" PRIu64 " bytes used, "
			    "batch of %" PRIu64 " bytes rejected; the flusher is "
			    "not keeping up\n", write_pos - wal->tail,
			    wal_capacity(wal), used);
		return -ENOSPC;
	}

	return (int64_t)used;
}

static void
wal_submit_assembled(struct s3_wal *wal)
{
	int rc;

	wal->batch_in_flight = true;
	wal->writes_in_flight++;
	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_write(wal->desc, wal->ch, wal->batch_buf[wal->batch_idx],
			     wal_disk_offset(wal, wal->head), wal->batch_len,
			     wal_write_done, wal);
	if (rc != 0) {
		struct s3_wal_op *batch = STAILQ_FIRST(&wal->writing);

		s3_local_qos_meta_end(wal->qos);
		STAILQ_INIT(&wal->writing);
		wal->writes_in_flight--;
		wal->batch_in_flight = false;
		wal->batch_len = 0;

		SPDK_ERRLOG("Failed to submit WAL batch write: %d\n", rc);
		wal_complete_ops(batch, rc);
	}
}

static void
wal_submit_second(struct s3_wal *wal)
{
	int rc;
	uint64_t write_pos = wal->head + wal->batch_len;

	wal->batch2_idx = wal->batch_idx ^ 1;
	wal->batch2_len = wal->prepared_len;
	wal->batch2_max_seq = wal->prepared_max_seq;
	wal_move_ops(&wal->writing2, &wal->prepared);
	wal->prepared_ready = false;
	wal->prepared_len = 0;
	wal->prepared_max_seq = 0;
	wal->batch2_active = true;
	wal->writes_in_flight++;
	wal->stats.pipelined_writes++;

	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_write(wal->desc, wal->ch, wal->batch_buf[wal->batch2_idx],
			     wal_disk_offset(wal, write_pos), wal->batch2_len,
			     wal_write2_done, wal);
	if (rc != 0) {
		struct s3_wal_op *batch = STAILQ_FIRST(&wal->writing2);

		s3_local_qos_meta_end(wal->qos);
		STAILQ_INIT(&wal->writing2);
		wal->writes_in_flight--;
		wal->batch2_active = false;
		wal->batch2_len = 0;
		wal->write_failed = true;

		SPDK_ERRLOG("Failed to submit second WAL batch write: %d\n", rc);
		wal_complete_ops(batch, rc);
		wal_writes_maybe_flush(wal);
	}
}

static void
wal_promote_prepared(struct s3_wal *wal)
{
	wal->batch_idx ^= 1;
	wal->batch_len = wal->prepared_len;
	wal->batch_max_seq = wal->prepared_max_seq;
	wal_move_ops(&wal->writing, &wal->prepared);
	wal->prepared_ready = false;
	wal->prepared_len = 0;
	wal->prepared_max_seq = 0;
}

static int64_t
wal_try_assemble_prepared(struct s3_wal *wal)
{
	int64_t assembled;
	uint8_t idle;

	if (wal->prepared_ready || !wal_pending_ready(wal)) {
		return 0;
	}
	idle = wal->batch_idx ^ 1;
	assembled = wal_assemble(wal, wal->batch_buf[idle], &wal->prepared,
				 wal_next_write_pos(wal),
				 &wal->prepared_max_seq);
	if (assembled == -EAGAIN) {
		/* Segment remainder too small for a sentinel. Leave the
		 * ops queued until the in-flight batch advances head. */
		return 0;
	}
	if (assembled < 0) {
		struct s3_wal_op *batch = STAILQ_FIRST(&wal->prepared);

		STAILQ_INIT(&wal->prepared);
		wal_complete_ops(batch, (int)assembled);
		if (assembled == -EINVAL ||
		    (assembled == -ENOSPC && batch == NULL)) {
			wal_fail_pending(wal, (int)assembled);
		}
		return assembled;
	}
	if (assembled > 0) {
		wal->prepared_len = (uint64_t)assembled;
		wal->prepared_ready = true;
	}
	return assembled;
}

/* Assemble as many pending ops as fit and submit up to two batch writes.
 *
 * The second write may start while the first is still in flight. Both stay
 * unacknowledged until one flush covers them. */
static void
wal_kick_locked(struct s3_wal *wal)
{
	int64_t assembled;

	assert(wal);
	if (wal->busy) {
		return;
	}
	if (wal->state == S3_WAL_FAILED) {
		wal_fail_pending(wal, -EIO);
		wal_fail_prepared(wal, -EIO);
		return;
	}
	if (wal->flush_in_flight) {
		return;
	}

	if (wal->batch_len || wal->writes_in_flight) {
		if (!wal->batch2_active && wal->writes_in_flight < 2) {
			if (wal_try_assemble_prepared(wal) < 0) {
				return;
			}
			if (wal->prepared_ready) {
				wal_submit_second(wal);
			}
		}
		return;
	}

	if (wal->prepared_ready) {
		wal_promote_prepared(wal);
		wal_submit_assembled(wal);
		return;
	}
	if (STAILQ_EMPTY(&wal->pending)) {
		return;
	}

	assembled = wal_assemble(wal, wal->batch_buf[wal->batch_idx], &wal->writing,
				 wal->head, &wal->batch_max_seq);
	if (assembled == -EAGAIN) {
		uint64_t seg_left = wal_seg_remaining(wal, wal->head);

		wal->head += seg_left;
		wal_kick_locked(wal);
		return;
	}
	if (assembled < 0) {
		struct s3_wal_op *batch = STAILQ_FIRST(&wal->writing);

		STAILQ_INIT(&wal->writing);
		wal_complete_ops(batch, (int)assembled);
		if (assembled == -EINVAL ||
		    (assembled == -ENOSPC && batch == NULL)) {
			wal_fail_pending(wal, (int)assembled);
		}
		return;
	}
	if (assembled == 0) {
		return;
	}

	wal->batch_len = (uint64_t)assembled;
	wal_submit_assembled(wal);
	wal_kick_locked(wal);
}

static void
wal_kick(struct s3_wal *wal)
{
	wal_kick_locked(wal);
	wal_qos_refresh(wal);
}

/* Fires the age trigger. Registered once; it does nothing unless ops have been
 * waiting longer than the target. */
static int
wal_batch_poller(void *arg)
{
	struct s3_wal *wal = arg;

	if (wal->busy) {
		return SPDK_POLLER_IDLE;
	}
	if (wal_pipeline_busy(wal)) {
		if (!wal->batch2_active && !wal->flush_in_flight &&
		    wal_pending_ready(wal)) {
			wal_kick(wal);
			return SPDK_POLLER_BUSY;
		}
		return SPDK_POLLER_IDLE;
	}
	if (wal->prepared_ready) {
		wal_kick(wal);
		return SPDK_POLLER_BUSY;
	}
	if (STAILQ_EMPTY(&wal->pending) || !wal_pending_ready(wal)) {
		return SPDK_POLLER_IDLE;
	}

	wal_kick(wal);
	return SPDK_POLLER_BUSY;
}

/* Queue an op and trigger a batch when any threshold is met. */
static void
wal_submit(struct s3_wal *wal, enum s3_wal_entry_type type, uint64_t lba,
	   uint32_t nblocks, const void *payload, uint32_t payload_len,
	   uint64_t chunk_index, uint64_t *out_seq, s3_wal_cb cb_fn, void *cb_arg)
{
	struct s3_wal_op *op;

	if (wal->busy) {
		SPDK_ERRLOG("WAL is busy (formatting or replaying); append rejected\n");
		if (cb_fn) {
			cb_fn(cb_arg, -EBUSY);
		}
		return;
	}
	if (wal->state == S3_WAL_FAILED) {
		if (cb_fn) {
			cb_fn(cb_arg, -EIO);
		}
		return;
	}
	if (wal->state == S3_WAL_CLOSING) {
		if (cb_fn) {
			cb_fn(cb_arg, -ESHUTDOWN);
		}
		return;
	}
	/* Backpressure is a retry signal, not a failure: blobstore will queue
	 * and resubmit. */
	if (wal->state == S3_WAL_BACKPRESSURE) {
		if (cb_fn) {
			cb_fn(cb_arg, -EAGAIN);
		}
		return;
	}
	if (payload_len > S3_WAL_MAX_PAYLOAD) {
		SPDK_ERRLOG("WAL op too large: %u bytes of payload, limit is %d "
			    "(the caller has to split)\n",
			    payload_len, S3_WAL_MAX_PAYLOAD);
		if (cb_fn) {
			cb_fn(cb_arg, -EINVAL);
		}
		return;
	}

	op = calloc(1, sizeof(*op));
	if (!op) {
		if (cb_fn) {
			cb_fn(cb_arg, -ENOMEM);
		}
		return;
	}

	if (payload_len) {
		/* Borrowed until the callback. The batch assembly copies the
		 * bytes into the DMA buffer, which happens before that callback. */
		op->payload = payload;
	}
	op->payload_len = payload_len;
	op->cb_fn       = cb_fn;
	op->cb_arg      = cb_arg;

	op->hdr.magic       = S3_WAL_ENTRY_MAGIC;
	op->hdr.type        = (uint8_t)type;
	op->hdr.hdr_len     = (uint16_t)sizeof(op->hdr);
	op->hdr.seq         = wal_make_seq(wal, wal->seq_next++);
	op->hdr.lba         = lba;
	op->hdr.nblocks     = nblocks;
	op->hdr.payload_len = payload_len;
	op->hdr.chunk_index = chunk_index;

	if (out_seq) {
		*out_seq = op->hdr.seq;
	}

	if (STAILQ_EMPTY(&wal->pending)) {
		wal->pending_since_tsc = spdk_get_ticks();
	}
	STAILQ_INSERT_TAIL(&wal->pending, op, link);
	wal->pending_ops++;
	wal->pending_bytes += payload_len;
	wal->stats.appends++;
	wal_qos_refresh(wal);

	if (wal->pending_bytes >= S3_WAL_BATCH_TARGET_BYTES ||
	    wal->pending_ops >= S3_WAL_BATCH_MAX_OPS) {
		wal_kick(wal);
	}
}

void
s3_wal_append_write(struct s3_wal *wal, uint64_t lba, uint32_t nblocks,
		    const void *payload, uint64_t chunk_index,
		    uint64_t *out_seq, s3_wal_cb cb_fn, void *cb_arg)
{
	if (!wal || !payload || nblocks == 0) {
		if (cb_fn) {
			cb_fn(cb_arg, -EINVAL);
		}
		return;
	}

	wal_submit(wal, S3_WAL_WRITE, lba, nblocks, payload,
		   nblocks * S3_WAL_BLOCK_SIZE, chunk_index, out_seq,
		   cb_fn, cb_arg);
}

void
s3_wal_append_zeroes(struct s3_wal *wal, uint64_t lba, uint32_t nblocks,
		     uint64_t chunk_index, uint64_t *out_seq,
		     s3_wal_cb cb_fn, void *cb_arg)
{
	if (!wal || nblocks == 0) {
		if (cb_fn) {
			cb_fn(cb_arg, -EINVAL);
		}
		return;
	}

	wal_submit(wal, S3_WAL_WRITE_ZEROES, lba, nblocks, NULL, 0, chunk_index,
		   out_seq, cb_fn, cb_arg);
}

void
s3_wal_append_unmap(struct s3_wal *wal, uint64_t lba, uint32_t nblocks,
		    uint64_t chunk_index, uint64_t *out_seq,
		    s3_wal_cb cb_fn, void *cb_arg)
{
	if (!wal || nblocks == 0) {
		if (cb_fn) {
			cb_fn(cb_arg, -EINVAL);
		}
		return;
	}

	wal_submit(wal, S3_WAL_UNMAP, lba, nblocks, NULL, 0, chunk_index,
		   out_seq, cb_fn, cb_arg);
}

/* ==========================================================================
 * Super block
 * ========================================================================== */

static void
wal_fill_super(const struct s3_wal *wal, struct s3_wal_super *sb, uint64_t ckpt_seq)
{
	memset(sb, 0, sizeof(*sb));

	sb->magic     = S3_WAL_SUPER_MAGIC;
	sb->version   = S3_WAL_SUPER_VERSION;
	sb->seg_size  = wal->seg_size;
	sb->seg_count = wal->seg_count;
	sb->epoch     = wal->epoch;
	sb->head      = wal->head;
	sb->tail      = wal->tail;
	sb->ckpt_head = wal->ckpt_head;
	sb->ckpt_seq  = ckpt_seq;
	sb->seq_next  = wal->seq_next;
	sb->slot_gen  = wal->slot_gen;
	sb->crc       = wal_super_crc(sb);
}

struct wal_super_ctx {
	struct s3_wal *wal;
	s3_wal_cb      cb_fn;
	void          *cb_arg;
};

static void
wal_super_written(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	struct wal_super_ctx *ctx = cb_arg;
	s3_wal_cb cb_fn = ctx->cb_fn;
	void *user_arg = ctx->cb_arg;

	spdk_bdev_free_io(bdev_io);
	s3_local_qos_meta_end(ctx->wal->qos);
	free(ctx);

	if (!success) {
		SPDK_ERRLOG("Failed to persist the WAL super block\n");
	}

	if (cb_fn) {
		cb_fn(user_arg, success ? 0 : -EIO);
	}
}

void
s3_wal_sync_super(struct s3_wal *wal, uint64_t ckpt_seq, s3_wal_cb cb_fn,
		  void *cb_arg)
{
	struct wal_super_ctx *ctx;
	struct s3_wal_super sb;
	uint64_t off;
	int rc;

	if (!wal) {
		if (cb_fn) {
			cb_fn(cb_arg, -EINVAL);
		}
		return;
	}

	ctx = calloc(1, sizeof(*ctx));
	if (!ctx) {
		if (cb_fn) {
			cb_fn(cb_arg, -ENOMEM);
		}
		return;
	}
	ctx->wal    = wal;
	ctx->cb_fn  = cb_fn;
	ctx->cb_arg = cb_arg;

	/* Alternate slots so a crash mid-update still leaves the previous copy
	 * intact. slot_gen is what identifies the newer one on open. */
	wal->slot_gen++;
	wal->ckpt_seq = ckpt_seq;
	wal_fill_super(wal, &sb, ckpt_seq);

	off = wal->region_offset + wal->super_slot * S3_WAL_SUPER_SLOT_SIZE;
	wal->super_slot ^= 1;

	memset(wal->super_buf, 0, S3_WAL_SUPER_SLOT_SIZE);
	memcpy(wal->super_buf, &sb, sizeof(sb));

	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_write(wal->desc, wal->ch, wal->super_buf, off,
			     S3_WAL_SUPER_SLOT_SIZE, wal_super_written, ctx);
	if (rc != 0) {
		s3_local_qos_meta_end(wal->qos);
		SPDK_ERRLOG("Failed to submit WAL super write: %d\n", rc);
		free(ctx);
		if (cb_fn) {
			cb_fn(cb_arg, rc);
		}
	}
}

/* ==========================================================================
 * Allocation, create and open
 * ========================================================================== */

/* Derive and validate the ring geometry.
 *
 * Kept separate from wal_alloc() because of a chicken-and-egg problem: on open
 * the real seg_size lives in the super block, which cannot be read until the
 * descriptor and a buffer exist. Deriving geometry from the default first and
 * fixing it up later does not work either, because the default may not even fit
 * the region -- which is exactly how this was found. A 16 MiB WAL region holding
 * a log formatted with 2 MiB segments failed to open, because open assumed the
 * 16 MiB default and concluded the region could not hold three segments. */
static int
wal_setup_geometry(struct s3_wal *wal, uint32_t seg_size)
{
	uint64_t ring_bytes;

	if (seg_size == 0) {
		seg_size = S3_WAL_DEFAULT_SEG_SIZE;
	}
	/* I2. Without this every derived offset would drift out of alignment. */
	if (seg_size % S3_WAL_BLOCK_SIZE != 0) {
		SPDK_ERRLOG("WAL seg_size %u is not a multiple of %d\n",
			    seg_size, S3_WAL_BLOCK_SIZE);
		return -EINVAL;
	}
	ring_bytes = wal->region_size - S3_WAL_SUPER_SIZE;

	/* Reserve two segments of slack so a batch never straddles the end. */
	if (ring_bytes < (uint64_t)seg_size * 3) {
		SPDK_ERRLOG("WAL region %" PRIu64 " bytes cannot hold 3 segments of "
			    "%u bytes\n", wal->region_size, seg_size);
		return -ENOSPC;
	}

	wal->seg_size  = seg_size;
	wal->seg_count = (uint32_t)(ring_bytes / seg_size) - 2;

	/* Sized here rather than in wal_alloc() because seg_count is only known
	 * now. */
	wal->seg_max_seq = calloc(wal->seg_count, sizeof(*wal->seg_max_seq));
	if (!wal->seg_max_seq) {
		return -ENOMEM;
	}

	return 0;
}

static int
wal_alloc(struct s3_local_dev *local_dev, struct s3_wal **out)
{
	const struct s3_region *region;
	struct s3_wal *wal;

	region = s3_local_dev_get_region(local_dev, S3_REGION_WAL);
	if (!region || !region->valid) {
		SPDK_ERRLOG("No WAL region in the local layout\n");
		return -EINVAL;
	}
	if (region->size <= S3_WAL_SUPER_SIZE) {
		SPDK_ERRLOG("WAL region too small: %" PRIu64 " bytes\n", region->size);
		return -ENOSPC;
	}

	wal = calloc(1, sizeof(*wal));
	if (!wal) {
		return -ENOMEM;
	}

	wal->desc           = s3_local_dev_get_desc(local_dev, S3_REGION_WAL);
	wal->ch             = s3_local_dev_get_channel(local_dev, S3_REGION_WAL);
	wal->qos            = s3_local_dev_get_qos(local_dev);
	wal->region_offset  = region->offset;
	wal->region_size    = region->size;
	wal->ring_offset    = region->offset + S3_WAL_SUPER_SIZE;

	wal->state          = S3_WAL_RUNNING;

	STAILQ_INIT(&wal->pending);
	STAILQ_INIT(&wal->writing);
	STAILQ_INIT(&wal->writing2);
	STAILQ_INIT(&wal->prepared);

	/* I5: DMA safe and 4 KiB aligned. Plain malloc would not satisfy
	 * O_DIRECT on every kernel path, nor NVMe PRP construction. */
	wal->batch_buf[0] = spdk_dma_zmalloc(S3_WAL_BATCH_BUF_SIZE, S3_WAL_BLOCK_SIZE,
					     NULL);
	wal->batch_buf[1] = spdk_dma_zmalloc(S3_WAL_BATCH_BUF_SIZE, S3_WAL_BLOCK_SIZE,
					     NULL);
	if (!wal->batch_buf[0] || !wal->batch_buf[1]) {
		spdk_dma_free(wal->batch_buf[0]);
		spdk_dma_free(wal->batch_buf[1]);
		free(wal);
		return -ENOMEM;
	}

	wal->super_buf = spdk_dma_zmalloc(S3_WAL_SUPER_SLOT_SIZE, S3_WAL_BLOCK_SIZE,
					  NULL);
	if (!wal->super_buf) {
		spdk_dma_free(wal->batch_buf[0]);
		spdk_dma_free(wal->batch_buf[1]);
		free(wal);
		return -ENOMEM;
	}

	*out = wal;
	return 0;
}

static void
wal_free(struct s3_wal *wal)
{
	if (!wal) {
		return;
	}
	if (wal->batch_poller) {
		spdk_poller_unregister(&wal->batch_poller);
	}
	if (wal->qos_hold) {
		wal->qos_hold = false;
		s3_local_qos_set_meta_hold(wal->qos, false);
	}
	spdk_dma_free(wal->batch_buf[0]);
	spdk_dma_free(wal->batch_buf[1]);
	if (wal->super_buf) {
		spdk_dma_free(wal->super_buf);
	}
	free(wal->seg_max_seq);
	free(wal->replay_ranges);
	free(wal);
}

static void
wal_start_poller(struct s3_wal *wal)
{
	/* Polled at a quarter of the age target so the trigger is reasonably
	 * accurate without spinning. */
	wal->batch_poller = SPDK_POLLER_REGISTER(wal_batch_poller, wal,
						 S3_WAL_BATCH_MAX_US / 4);
}

struct wal_open_ctx {
	struct s3_wal   *wal;
	s3_wal_open_cb   cb_fn;
	void            *cb_arg;
	void            *buf;
};

static void
wal_open_finish(struct wal_open_ctx *ctx, int status)
{
	struct s3_wal *wal = ctx->wal;
	s3_wal_open_cb cb_fn = ctx->cb_fn;
	void *cb_arg = ctx->cb_arg;

	if (ctx->buf) {
		spdk_dma_free(ctx->buf);
	}
	free(ctx);

	if (status != 0) {
		wal_free(wal);
		cb_fn(cb_arg, NULL, status);
		return;
	}

	wal_start_poller(wal);
	cb_fn(cb_arg, wal, 0);
}

static void
wal_create_head_cleared(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	struct wal_open_ctx *ctx = cb_arg;
	struct s3_wal *wal = ctx->wal;

	spdk_bdev_free_io(bdev_io);
	s3_local_qos_meta_end(wal->qos);

	if (!success) {
		SPDK_ERRLOG("Failed to clear the WAL head\n");
		wal_open_finish(ctx, -EIO);
		return;
	}

	SPDK_NOTICELOG("WAL created: %u segments x %u MiB = %" PRIu64 " MiB usable, "
		       "epoch %" PRIu64 "\n",
		       wal->seg_count, wal->seg_size / (1024 * 1024),
		       wal_capacity(wal) / (1024 * 1024), wal->epoch);

	wal_open_finish(ctx, 0);
}

static void
wal_create_super_written(void *cb_arg, int status)
{
	struct wal_open_ctx *ctx = cb_arg;
	struct s3_wal *wal = ctx->wal;
	int rc;

	if (status != 0) {
		wal_open_finish(ctx, status);
		return;
	}

	/* Zero the first block of segment 0. A zero header ends the log, so
	 * stale bytes further on are not replayed and do not need to be
	 * erased. A non-zero damaged header is still corruption when a later
	 * entry from this same epoch is present. */
	memset(wal->super_buf, 0, S3_WAL_BLOCK_SIZE);

	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_write(wal->desc, wal->ch, wal->super_buf, wal->ring_offset,
			     S3_WAL_BLOCK_SIZE, wal_create_head_cleared, ctx);
	if (rc != 0) {
		s3_local_qos_meta_end(wal->qos);
		SPDK_ERRLOG("Failed to submit WAL head clear: %d\n", rc);
		wal_open_finish(ctx, rc);
	}
}

void
s3_wal_create(struct s3_local_dev *local_dev, const struct s3_wal_opts *opts,
	      s3_wal_open_cb cb_fn, void *cb_arg)
{
	struct wal_open_ctx *ctx;
	struct s3_wal *wal = NULL;
	uint32_t seg_size = opts ? opts->seg_size : 0;
	int rc;

	assert(cb_fn != NULL);

	if (!local_dev) {
		cb_fn(cb_arg, NULL, -EINVAL);
		return;
	}

	rc = wal_alloc(local_dev, &wal);
	if (rc != 0) {
		cb_fn(cb_arg, NULL, rc);
		return;
	}

	rc = wal_setup_geometry(wal, seg_size);
	if (rc != 0) {
		wal_free(wal);
		cb_fn(cb_arg, NULL, rc);
		return;
	}

	/* A fresh log starts at epoch 1: epoch 0 would make the top bits of seq
	 * zero, which is indistinguishable from an unwritten entry. */
	wal->epoch         = 1;
	wal->seq_next      = 1;
	wal->head          = 0;
	wal->tail          = 0;
	wal->ckpt_head     = 0;
	wal->ckpt_seq      = 0;
	wal->super_slot    = 0;
	wal->slot_gen      = 0;

	ctx = calloc(1, sizeof(*ctx));
	if (!ctx) {
		wal_free(wal);
		cb_fn(cb_arg, NULL, -ENOMEM);
		return;
	}
	ctx->wal        = wal;
	ctx->cb_fn      = cb_fn;
	ctx->cb_arg     = cb_arg;

	s3_wal_sync_super(wal, 0, wal_create_super_written, ctx);
}

static void
wal_open_super_read(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	struct wal_open_ctx *ctx = cb_arg;
	struct s3_wal *wal = ctx->wal;
	struct s3_wal_super *slots = ctx->buf;
	struct s3_wal_super *best = NULL;
	int best_idx = -1;

	spdk_bdev_free_io(bdev_io);
	s3_local_qos_meta_end(wal->qos);

	if (!success) {
		SPDK_ERRLOG("Failed to read the WAL super block\n");
		wal_open_finish(ctx, -EIO);
		return;
	}

	/* Pick the newer valid slot. Both are checked because a crash during an
	 * update can leave one of them torn. */
	for (int i = 0; i < 2; i++) {
		struct s3_wal_super *sb =
			(struct s3_wal_super *)((uint8_t *)slots +
						i * S3_WAL_SUPER_SLOT_SIZE);

		if (sb->magic != S3_WAL_SUPER_MAGIC) {
			continue;
		}
		if (wal_super_crc(sb) != sb->crc) {
			SPDK_WARNLOG("WAL super slot %d has a bad CRC; ignoring\n", i);
			continue;
		}
		if (!best || sb->slot_gen > best->slot_gen) {
			best = sb;
			best_idx = i;
		}
	}

	if (!best) {
		SPDK_ERRLOG("No valid WAL super block; format it first\n");
		wal_open_finish(ctx, -EILSEQ);
		return;
	}
	if (best->version != S3_WAL_SUPER_VERSION) {
		SPDK_ERRLOG("Unsupported WAL version %u (this build understands %d)\n",
			    best->version, S3_WAL_SUPER_VERSION);
		wal_open_finish(ctx, -EPROTO);
		return;
	}
	/* Adopt the on-disk seg_size, then re-derive seg_count and check it
	 * agrees. A disagreement means the WAL region was resized underneath an
	 * existing log, and every offset derived from seg_count would then point
	 * somewhere else, so refuse rather than silently misread the log. */
	if (wal_setup_geometry(wal, best->seg_size) != 0) {
		wal_open_finish(ctx, -EPROTO);
		return;
	}
	if (best->seg_count != wal->seg_count) {
		SPDK_ERRLOG("WAL segment count mismatch: on disk %u, the region now "
			    "yields %u -- was the WAL region resized?\n",
			    best->seg_count, wal->seg_count);
		wal_open_finish(ctx, -EPROTO);
		return;
	}

	wal->head       = best->head;
	wal->tail       = best->tail;
	wal->ckpt_head  = best->ckpt_head;
	wal->ckpt_seq   = best->ckpt_seq;
	wal->seq_next   = best->seq_next;
	wal->slot_gen   = best->slot_gen;
	/* Write to the slot that is not the current newest. */
	wal->super_slot = (uint32_t)(best_idx ^ 1);

	/* Bump the epoch so entries written from now on cannot be confused with
	 * anything left over from the previous run (step 6). */
	wal->epoch      = best->epoch + 1;

	SPDK_NOTICELOG("WAL opened: epoch %" PRIu64 " -> %" PRIu64
		       ", head=%" PRIu64 ", tail=%" PRIu64 ", ckpt_seq=%" PRIu64 "\n",
		       best->epoch, wal->epoch, wal->head, wal->tail, wal->ckpt_seq);

	wal_open_finish(ctx, 0);
}

void
s3_wal_open(struct s3_local_dev *local_dev, s3_wal_open_cb cb_fn, void *cb_arg)
{
	struct wal_open_ctx *ctx;
	struct s3_wal *wal = NULL;
	int rc;

	assert(cb_fn != NULL);

	if (!local_dev) {
		cb_fn(cb_arg, NULL, -EINVAL);
		return;
	}

	/* Geometry is deliberately left unset here: the real seg_size lives in the
	 * super block, so wal_setup_geometry() runs in the read completion. */
	rc = wal_alloc(local_dev, &wal);
	if (rc != 0) {
		cb_fn(cb_arg, NULL, rc);
		return;
	}

	ctx = calloc(1, sizeof(*ctx));
	if (!ctx) {
		wal_free(wal);
		cb_fn(cb_arg, NULL, -ENOMEM);
		return;
	}
	ctx->wal    = wal;
	ctx->cb_fn  = cb_fn;
	ctx->cb_arg = cb_arg;

	ctx->buf = spdk_dma_zmalloc(S3_WAL_SUPER_SIZE, S3_WAL_BLOCK_SIZE, NULL);
	if (!ctx->buf) {
		wal_open_finish(ctx, -ENOMEM);
		return;
	}

	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_read(wal->desc, wal->ch, ctx->buf, wal->region_offset,
			    S3_WAL_SUPER_SIZE, wal_open_super_read, ctx);
	if (rc != 0) {
		s3_local_qos_meta_end(wal->qos);
		SPDK_ERRLOG("Failed to submit WAL super read: %d\n", rc);
		wal_open_finish(ctx, rc);
	}
}

/* ==========================================================================
 * Close
 * ========================================================================== */

struct wal_close_ctx {
	struct s3_wal *wal;
	s3_wal_cb      cb_fn;
	void          *cb_arg;
};

static void
wal_close_super_done(void *cb_arg, int status)
{
	struct wal_close_ctx *ctx = cb_arg;
	struct s3_wal *wal = ctx->wal;
	s3_wal_cb cb_fn = ctx->cb_fn;
	void *user_arg = ctx->cb_arg;

	free(ctx);
	wal_free(wal);

	if (cb_fn) {
		cb_fn(user_arg, status);
	}
}

void
s3_wal_close(struct s3_wal *wal, s3_wal_cb cb_fn, void *cb_arg)
{
	struct wal_close_ctx *ctx;

	if (!wal) {
		if (cb_fn) {
			cb_fn(cb_arg, 0);
		}
		return;
	}

	/* Releasing with work outstanding means a bdev completion would touch
	 * freed memory. Same reasoning as s3_journal_destroy(). */
	assert(!wal->batch_in_flight);
	assert(!wal->prepared_ready);
	assert(!wal->batch2_active);
	assert(wal->writes_in_flight == 0);
	assert(!wal->flush_in_flight);
	assert(STAILQ_EMPTY(&wal->pending));
	assert(STAILQ_EMPTY(&wal->writing));
	assert(STAILQ_EMPTY(&wal->writing2));
	assert(STAILQ_EMPTY(&wal->prepared));

	if (wal->batch_in_flight || wal->prepared_ready || wal->batch2_active ||
	    wal->writes_in_flight || wal->flush_in_flight ||
	    !STAILQ_EMPTY(&wal->pending) ||
	    !STAILQ_EMPTY(&wal->writing) ||
	    !STAILQ_EMPTY(&wal->writing2) ||
	    !STAILQ_EMPTY(&wal->prepared)) {
		SPDK_ERRLOG("s3_wal_close() called with work still outstanding; "
			    "leaking the WAL to avoid use-after-free\n");
		if (cb_fn) {
			cb_fn(cb_arg, -EBUSY);
		}
		return;
	}

	wal->state = S3_WAL_CLOSING;

	ctx = calloc(1, sizeof(*ctx));
	if (!ctx) {
		wal_free(wal);
		if (cb_fn) {
			cb_fn(cb_arg, -ENOMEM);
		}
		return;
	}
	ctx->wal    = wal;
	ctx->cb_fn  = cb_fn;
	ctx->cb_arg = cb_arg;

	/* Persist the final positions so the next open does not rescan from an
	 * old checkpoint. */
	s3_wal_sync_super(wal, wal->ckpt_seq, wal_close_super_done, ctx);
}

/* ==========================================================================
 * Replay
 *
 * Scans forward from ckpt_head. Entries are buffered per batch_id and only
 * applied once the batch is closed, which is what makes a torn tail vanish
 * whole instead of half-applying (W4).
 * ========================================================================== */

struct wal_replay_ctx {
	struct s3_wal      *wal;

	s3_wal_replay_cb    apply_fn;
	void               *apply_arg;
	s3_wal_cb           done_fn;
	void               *done_arg;

	/* One segment is read at a time: entries may straddle blocks, so a
	 * whole segment in memory removes all the boundary special cases. */
	void               *buf;

	uint64_t            scan_pos;      /* logical ring position being read */
	uint64_t            scanned_bytes;
	uint64_t            max_seq;

	/* Entries of the batch currently being collected. */
	struct s3_wal_entry_hdr *batch_hdrs;
	void                **batch_payloads;
	uint32_t                 batch_count;
	uint32_t                 batch_cap;
	uint64_t                 batch_id;
	uint64_t                 batch_start;
	/* Highest seq belonging to a closed batch. An open tail must not advance
	 * the durable cursor past this. */
	uint64_t                 sealed_seq;

	uint64_t            applied;
	uint64_t            dropped;

	bool                stop;
	/* The bytes that stopped the scan are not a zero header, and this log has
	 * already produced a same-epoch entry. The next segment's first header is
	 * checked before those bytes are accepted as a torn tail. */
	bool                confirm_tail;
	bool                tail_check;
	/* scan_pos is moved to the next segment only for the confirmation read. */
	uint64_t            tail_pos;
};

static void wal_replay_read_segment(struct wal_replay_ctx *rctx);

static void
wal_replay_reset_batch(struct wal_replay_ctx *rctx)
{
	rctx->batch_count = 0;
	rctx->batch_id = 0;
	rctx->batch_start = 0;
}

static void
wal_replay_done(struct wal_replay_ctx *rctx, int status)
{
	struct s3_wal *wal = rctx->wal;
	s3_wal_cb done_fn = rctx->done_fn;
	void *done_arg = rctx->done_arg;

	uint64_t next_local;

	/* A crash may leave only the final, not-yet-committed batch open. An open
	 * batch that starts before the super block's durable head is corruption:
	 * that region was already committed when the super was written. */
	if (status == 0 && rctx->batch_count > 0 &&
	    rctx->batch_start < wal->head) {
		SPDK_ERRLOG("WAL replay found an unclosed batch inside the "
			    "committed region at %" PRIu64 "\n",
			    rctx->batch_start);
		status = -EILSEQ;
	}
	if (status == 0 && rctx->batch_count > 0) {
		SPDK_NOTICELOG("WAL replay dropping an unclosed trailing batch of "
			       "%u entries\n", rctx->batch_count);
		rctx->dropped++;
		/* scan_pos has moved past the complete entries of this batch. Those
		 * entries are not durable: leaving head there makes the next open
		 * treat the same bytes as committed corruption. */
		rctx->scan_pos = rctx->batch_start;
		rctx->max_seq = rctx->sealed_seq;
	}

	if (status == 0) {
		wal->head     = rctx->scan_pos;
		next_local    = (rctx->max_seq & 0xFFFFFFFFFFFFULL) + 1;
		if (next_local > wal->seq_next) {
			wal->seq_next = next_local;
		}
		wal->stats.replayed_entries += rctx->applied;
		wal->stats.dropped_batches  += rctx->dropped;

		SPDK_NOTICELOG("WAL replay done: %" PRIu64 " entries applied, %"
			       PRIu64 " batches dropped, head=%" PRIu64
			       ", seq_next=%" PRIu64 "\n",
			       rctx->applied, rctx->dropped, wal->head,
			       wal->seq_next);
	}

	free(rctx->batch_hdrs);
	free(rctx->batch_payloads);
	spdk_dma_free(rctx->buf);
	free(rctx);

	wal->busy = false;
	wal_update_state(wal);

	if (done_fn) {
		done_fn(done_arg, status);
	}
}

static int
wal_record_replay_range(struct s3_wal *wal, uint64_t first, uint64_t last)
{
	struct s3_wal_replay_range *ranges;
	uint32_t capacity;

	if (first == 0 || last < first) {
		return -EINVAL;
	}
	if (wal->replay_range_count != 0) {
		struct s3_wal_replay_range *prev =
			&wal->replay_ranges[wal->replay_range_count - 1];

		if (first <= prev->last ||
		    (prev->last != UINT64_MAX && first == prev->last + 1)) {
			if (last > prev->last) {
				prev->last = last;
			}
			return 0;
		}
	}
	if (wal->replay_range_count == wal->replay_range_capacity) {
		capacity = wal->replay_range_capacity ?
			   wal->replay_range_capacity * 2 : 16;
		ranges = realloc(wal->replay_ranges,
				 (size_t)capacity * sizeof(*ranges));
		if (!ranges) {
			return -ENOMEM;
		}
		wal->replay_ranges = ranges;
		wal->replay_range_capacity = capacity;
	}
	wal->replay_ranges[wal->replay_range_count++] =
		(struct s3_wal_replay_range){.first = first, .last = last};
	return 0;
}

/* Apply a closed batch in seq order. */
static int
wal_replay_flush_batch(struct wal_replay_ctx *rctx)
{
	int rc = 0;
	uint64_t batch_max_seq = 0;
	uint64_t batch_first_seq;

	if (rctx->batch_count == 0) {
		return 0;
	}
	batch_first_seq = rctx->batch_hdrs[0].seq;

	for (uint32_t i = 0; i < rctx->batch_count; i++) {
		if (rctx->batch_hdrs[i].seq > batch_max_seq) {
			batch_max_seq = rctx->batch_hdrs[i].seq;
		}
		/* Already uploaded on a previous run. Applying it again puts the
		 * same bytes back in the overlay, and the flusher publishes a new
		 * object and deletes the one an export manifest still names. */
		if (rctx->batch_hdrs[i].seq <= rctx->wal->ckpt_seq) {
			continue;
		}
		rc = rctx->apply_fn(rctx->apply_arg, &rctx->batch_hdrs[i],
				    rctx->batch_payloads[i]);
		if (rc != 0) {
			SPDK_ERRLOG("WAL replay stopped: apply failed with %d at "
				    "seq %" PRIu64 "\n", rc, rctx->batch_hdrs[i].seq);
			break;
		}
		rctx->applied++;
	}
	if (rc == 0 && batch_max_seq > rctx->sealed_seq) {
		rctx->sealed_seq = batch_max_seq;
	}
	if (rc == 0) {
		rc = wal_record_replay_range(rctx->wal, batch_first_seq,
					     batch_max_seq);
	}

	wal_replay_reset_batch(rctx);
	return rc;
}

static int
wal_replay_stash(struct wal_replay_ctx *rctx, const struct s3_wal_entry_hdr *hdr,
		 void *payload)
{
	if (rctx->batch_count == rctx->batch_cap) {
		uint32_t cap = rctx->batch_cap ? rctx->batch_cap * 2 : 64;
		struct s3_wal_entry_hdr *h;
		void **p;

		h = realloc(rctx->batch_hdrs, cap * sizeof(*h));
		if (!h) {
			return -ENOMEM;
		}
		rctx->batch_hdrs = h;

		p = realloc(rctx->batch_payloads, cap * sizeof(*p));
		if (!p) {
			return -ENOMEM;
		}
		rctx->batch_payloads = p;

		rctx->batch_cap = cap;
	}

	rctx->batch_hdrs[rctx->batch_count] = *hdr;
	rctx->batch_payloads[rctx->batch_count] = payload;
	rctx->batch_count++;

	return 0;
}

/* Records written before this open belong to the previous epoch: open() bumps
 * the epoch before replay. A checkpoint seq, when present, names that epoch
 * directly and wins over the bump. */
static uint64_t
wal_replay_entry_epoch(const struct wal_replay_ctx *rctx)
{
	if (rctx->max_seq != 0) {
		return rctx->max_seq >> 48;
	}
	return rctx->wal->epoch > 0 ? rctx->wal->epoch - 1 : 0;
}

static bool
wal_replay_entry_continues(const struct wal_replay_ctx *rctx,
			   const struct s3_wal_entry_hdr *hdr)
{
	uint64_t epoch = wal_replay_entry_epoch(rctx);

	return epoch != 0 &&
	       hdr->magic == S3_WAL_ENTRY_MAGIC &&
	       hdr->hdr_len == sizeof(*hdr) &&
	       wal_hdr_crc(hdr) == hdr->crc_hdr &&
	       hdr->batch_id != 0 &&
	       hdr->seq > rctx->max_seq &&
	       (hdr->seq >> 48) == epoch;
}

/* A batch always starts on a block boundary. A later header counts only when it
 * belongs to this log's write epoch. Format clears one block and leaves the
 * rest of a dirty device untouched, so an older epoch must not turn a torn tail
 * into -EILSEQ. A zero header is not passed here: it is the end of the log. */
static bool
wal_replay_has_later_entry(const struct wal_replay_ctx *rctx,
			   const uint8_t *base, uint64_t off_in_seg)
{
	uint64_t probe = SPDK_ALIGN_CEIL(off_in_seg + 1, S3_WAL_BLOCK_SIZE);

	for (; probe + sizeof(struct s3_wal_entry_hdr) <= rctx->wal->seg_size;
	     probe += S3_WAL_BLOCK_SIZE) {
		const struct s3_wal_entry_hdr *hdr =
			(const struct s3_wal_entry_hdr *)(base + probe);

		if (wal_replay_entry_continues(rctx, hdr)) {
			return true;
		}
	}
	return false;
}

static void
wal_replay_note_tail(struct wal_replay_ctx *rctx,
		     const struct s3_wal_entry_hdr *hdr)
{
	rctx->stop = true;
	/* Confirm a non-zero tear against the next segment only after this log
	 * has produced an entry. An empty log's later segments are pre-format
	 * bytes; a zero header is the format end and is not confirmed. */
	rctx->confirm_tail = hdr->magic != 0 && rctx->max_seq != 0;
}

static void
wal_replay_segment_read(struct spdk_bdev_io *bdev_io, bool success, void *cb_arg)
{
	struct wal_replay_ctx *rctx = cb_arg;
	struct s3_wal *wal = rctx->wal;
	uint8_t *base = rctx->buf;
	uint64_t off_in_seg;
	uint64_t seg_start;

	spdk_bdev_free_io(bdev_io);
	s3_local_qos_meta_end(wal->qos);

	if (!success) {
		SPDK_ERRLOG("Failed to read a WAL segment during replay\n");
		wal_replay_done(rctx, -EIO);
		return;
	}

	seg_start = rctx->scan_pos - (rctx->scan_pos % wal->seg_size);
	off_in_seg = rctx->scan_pos - seg_start;

	if (rctx->tail_check) {
		const struct s3_wal_entry_hdr *next =
			(const struct s3_wal_entry_hdr *)base;

		/* Only the first header. A continuation after END starts there;
		 * scanning the rest of an unused segment would read pre-format
		 * bytes left behind because format does not wipe the ring. */
		if (wal_replay_entry_continues(rctx, next)) {
			SPDK_ERRLOG("WAL torn bytes are followed by a later entry "
				    "at the next segment\n");
			wal_replay_done(rctx, -EILSEQ);
			return;
		}
		rctx->scan_pos = rctx->tail_pos;
		wal_replay_done(rctx, 0);
		return;
	}

	while (off_in_seg + sizeof(struct s3_wal_entry_hdr) <= wal->seg_size) {
		struct s3_wal_entry_hdr *hdr =
			(struct s3_wal_entry_hdr *)(base + off_in_seg);
		void *payload = NULL;
		uint64_t total;

		if (hdr->magic != S3_WAL_ENTRY_MAGIC) {
			/* A zero header is the format end. Format clears one block
			 * and leaves any older bytes in place, so those bytes are
			 * not evidence that this header is middle corruption. */
			if (rctx->scan_pos < wal->head ||
			    (hdr->magic != 0 &&
			     wal_replay_has_later_entry(rctx, base, off_in_seg))) {
				SPDK_ERRLOG("WAL magic corruption inside the committed/"
					    "live region at %" PRIu64 "\n",
					    rctx->scan_pos);
				wal_replay_done(rctx, -EILSEQ);
				return;
			}
			wal_replay_note_tail(rctx, hdr);
			break;
		}
		if (wal_hdr_crc(hdr) != hdr->crc_hdr) {
			if (rctx->scan_pos < wal->head ||
			    wal_replay_has_later_entry(rctx, base, off_in_seg)) {
				SPDK_ERRLOG("WAL header CRC corruption inside the "
					    "committed/live region at %" PRIu64 "\n",
					    rctx->scan_pos);
				wal_replay_done(rctx, -EILSEQ);
				return;
			}
			SPDK_NOTICELOG("WAL replay reached a torn tail with a bad "
				       "header CRC\n");
			wal_replay_note_tail(rctx, hdr);
			break;
		}
		if (hdr->hdr_len != sizeof(*hdr)) {
			if (rctx->scan_pos < wal->head ||
			    wal_replay_has_later_entry(rctx, base, off_in_seg)) {
				SPDK_ERRLOG("WAL header length corruption inside the "
					    "committed/live region at %" PRIu64 "\n",
					    rctx->scan_pos);
				wal_replay_done(rctx, -EILSEQ);
				return;
			}
			wal_replay_note_tail(rctx, hdr);
			break;
		}

		if (hdr->type == S3_WAL_END) {
			if (hdr->payload_len != 0 ||
			    !(hdr->flags & S3_WAL_F_LAST_IN_BATCH) ||
			    rctx->batch_count > 0) {
				SPDK_ERRLOG("Malformed WAL END sentinel at %" PRIu64
					    "\n", rctx->scan_pos);
				wal_replay_done(rctx, -EILSEQ);
				return;
			}
			/* Segment closed early: jump to the next one. */
			rctx->scan_pos = seg_start + wal->seg_size;
			rctx->scanned_bytes += wal->seg_size - off_in_seg;
			if (hdr->seq > rctx->max_seq) {
				rctx->max_seq = hdr->seq;
			}
			wal_record_seg_seq(wal, seg_start, hdr->seq);
			wal_replay_read_segment(rctx);
			return;
		}

		total = sizeof(*hdr) + hdr->payload_len;
		if (off_in_seg + total > wal->seg_size) {
			if (rctx->scan_pos < wal->head ||
			    wal_replay_has_later_entry(rctx, base, off_in_seg)) {
				SPDK_ERRLOG("WAL length corruption inside the committed/"
					    "live region at %" PRIu64 "\n",
					    rctx->scan_pos);
				wal_replay_done(rctx, -EILSEQ);
				return;
			}
			SPDK_NOTICELOG("WAL replay reached a torn tail whose entry "
				       "overruns its segment\n");
			wal_replay_note_tail(rctx, hdr);
			break;
		}

		if (hdr->payload_len) {
			payload = base + off_in_seg + sizeof(*hdr);
			if (spdk_crc32c_update(payload, hdr->payload_len, ~0u) !=
			    hdr->crc_payload) {
				if (rctx->scan_pos < wal->head ||
				    wal_replay_has_later_entry(rctx, base,
							       off_in_seg)) {
					SPDK_ERRLOG("WAL payload CRC corruption inside "
						    "the committed/live region at %"
						    PRIu64 "\n", rctx->scan_pos);
					wal_replay_done(rctx, -EILSEQ);
					return;
				}
				SPDK_NOTICELOG("WAL replay reached a torn tail with a "
					       "bad payload CRC\n");
				wal_replay_note_tail(rctx, hdr);
				break;
			}
		}

		/* Only the final crash batch may be unclosed. Seeing another batch
		 * after it proves the hole is in the middle of the live log. */
		if (rctx->batch_count > 0 && hdr->batch_id != rctx->batch_id) {
			SPDK_ERRLOG("WAL batch %" PRIu64 " is unclosed before batch %"
				    PRIu64 "\n", rctx->batch_id, hdr->batch_id);
			wal_replay_done(rctx, -EILSEQ);
			return;
		}
		if (rctx->batch_count == 0) {
			rctx->batch_start = rctx->scan_pos;
		}
		rctx->batch_id = hdr->batch_id;

		if (wal_replay_stash(rctx, hdr, payload) != 0) {
			wal_replay_done(rctx, -ENOMEM);
			return;
		}

		if (hdr->seq > rctx->max_seq) {
			rctx->max_seq = hdr->seq;
		}

		/* Rebuild what truncation needs. The scan is the only place this
		 * can come from -- seg_max_seq[] is not persisted. */
		wal_record_seg_seq(wal, seg_start, hdr->seq);

		off_in_seg += total;
		rctx->scan_pos = seg_start + off_in_seg;

		if (hdr->flags & S3_WAL_F_LAST_IN_BATCH) {
			int rc = wal_replay_flush_batch(rctx);

			if (rc != 0) {
				wal_replay_done(rctx, rc);
				return;
			}
			/* head must land on a block boundary, matching how the
			 * batch was padded on the way out (I3). */
			off_in_seg = SPDK_ALIGN_CEIL(off_in_seg, S3_WAL_BLOCK_SIZE);
			rctx->scan_pos = seg_start + off_in_seg;
		}
	}

	if (rctx->stop || off_in_seg >= wal->seg_size) {
		if (rctx->stop) {
			if (rctx->confirm_tail &&
			    seg_start + wal->seg_size < wal_capacity(wal)) {
				rctx->confirm_tail = false;
				rctx->tail_check = true;
				rctx->stop = false;
				rctx->tail_pos = rctx->scan_pos;
				rctx->scan_pos = seg_start + wal->seg_size;
				wal_replay_read_segment(rctx);
				return;
			}
			wal_replay_done(rctx, 0);
			return;
		}
		rctx->scan_pos = seg_start + wal->seg_size;
		wal_replay_read_segment(rctx);
		return;
	}

	wal_replay_done(rctx, 0);
}

static void
wal_replay_read_segment(struct wal_replay_ctx *rctx)
{
	struct s3_wal *wal = rctx->wal;
	uint64_t seg_start;
	int rc;

	/* Stop after a full lap: without this aring whose entries are all valid
	 * would loop forever. */
	if (rctx->scanned_bytes >= wal_capacity(wal)) {
		SPDK_NOTICELOG("WAL replay scanned the whole ring\n");
		wal_replay_done(rctx, 0);
		return;
	}

	seg_start = rctx->scan_pos - (rctx->scan_pos % wal->seg_size);
	rctx->scanned_bytes += wal->seg_size;

	s3_local_qos_meta_begin(wal->qos);
	rc = spdk_bdev_read(wal->desc, wal->ch, rctx->buf,
			    wal_disk_offset(wal, seg_start), wal->seg_size,
			    wal_replay_segment_read, rctx);
	if (rc != 0) {
		s3_local_qos_meta_end(wal->qos);
		SPDK_ERRLOG("Failed to submit a WAL segment read: %d\n", rc);
		wal_replay_done(rctx, rc);
	}
}

void
s3_wal_replay(struct s3_wal *wal, s3_wal_replay_cb apply_fn, void *apply_arg,
	      s3_wal_cb done_fn, void *done_arg)
{
	struct wal_replay_ctx *rctx;

	if (!wal || !apply_fn) {
		if (done_fn) {
			done_fn(done_arg, -EINVAL);
		}
		return;
	}

	rctx = calloc(1, sizeof(*rctx));
	if (!rctx) {
		if (done_fn) {
			done_fn(done_arg, -ENOMEM);
		}
		return;
	}

	/* A whole segment at a time, so an entry never straddles the buffer. */
	rctx->buf = spdk_dma_zmalloc(wal->seg_size, S3_WAL_BLOCK_SIZE, NULL);
	if (!rctx->buf) {
		free(rctx);
		if (done_fn) {
			done_fn(done_arg, -ENOMEM);
		}
		return;
	}

	rctx->wal       = wal;
	rctx->apply_fn  = apply_fn;
	rctx->apply_arg = apply_arg;
	rctx->done_fn   = done_fn;
	rctx->done_arg  = done_arg;
	rctx->scan_pos   = wal->ckpt_head;
	rctx->max_seq    = wal->ckpt_seq;
	rctx->sealed_seq = wal->ckpt_seq;
	free(wal->replay_ranges);
	wal->replay_ranges = NULL;
	wal->replay_range_count = 0;
	wal->replay_range_capacity = 0;

	/* No appends while head and the scan cursor are both moving. */
	wal->busy = true;

	wal_replay_read_segment(rctx);
}

/* ==========================================================================
 * Truncation
 * ========================================================================== */

bool
s3_wal_truncate_to_seq(struct s3_wal *wal, uint64_t safe_seq)
{
	uint32_t released = 0;

	if (!wal || !wal->seg_max_seq) {
		return false;
	}

	/* Never truncate during a replay.
	 *
	 * This is not caution, it is required. seg_max_seq[] is not persisted --
	 * it is rebuilt *by* the replay -- so while the replay is running it still
	 * reads as zero for every segment not yet scanned. The test below would
	 * therefore accept every closed segment and tail would run past data that
	 * has not been applied yet, taking ckpt_head with it. Nothing is
	 * physically overwritten (appends are refused while busy), but a crash in
	 * that window would lose acknowledged writes, because recovery would
	 * restart from the advanced ckpt_head.
	 *
	 * This is a normal-path race, not a corner: s3_bs_dev_attach_wal() has to
	 * precede the replay so the overlay exists, so the flusher is live for the
	 * whole of it and calls here on every tick. The lvstore only takes its
	 * scheduling hold after the replay, for the blobstore load, so the flusher
	 * draining the backlog while the replay fills it is exactly what keeps peak
	 * overlay occupancy bounded.
	 *
	 * A caller that memos what it asked for must go by the return value, not by
	 * what it passed: this early exit releases nothing, and a memo written from
	 * the argument would record a truncation that never happened.
	 */
	if (wal->busy) {
		return false;
	}

	/* Segment granularity is the whole point: a segment is either entirely
	 * consumed or it is not, so reuse never has to reason about a partially
	 * live segment.
	 *
	 * Two conditions have to hold before tail may pass a segment:
	 *
	 *   1. the segment is closed, i.e. head has moved past its end. The
	 *      segment head currently sits in is still being appended to.
	 *   2. every entry in it is at or below safe_seq, which the flusher
	 *      defines as "already in S3".
	 *
	 * Getting this wrong in the optimistic direction overwrites acknowledged
	 * writes and is unrecoverable; getting it wrong the other way only wastes
	 * space. Hence the conservative pair of checks and the early exit on the
	 * first segment that fails either. */
	while (wal->tail + wal->seg_size <= wal->head) {
		uint64_t seg = wal_seg_of(wal, wal->tail);

		if (wal->seg_max_seq[seg] > safe_seq) {
			break;
		}

		wal->seg_max_seq[seg] = 0;
		wal->tail += wal->seg_size;
		released++;
	}

	if (released == 0) {
		return false;
	}

	/* Replay must start where the live data now starts. Leaving ckpt_head
	 * behind would make recovery scan segments that have since been reused,
	 * i.e. bytes from a later lap of the ring. */
	wal->ckpt_head = wal->tail;
	wal->stats.segments_released += released;
	wal_update_state(wal);
	return true;
}

bool
s3_wal_ckpt_behind(const struct s3_wal *wal, uint64_t safe_seq)
{
	if (!wal || wal->busy || safe_seq == 0) {
		return false;
	}
	return safe_seq > wal->ckpt_seq;
}

/* ==========================================================================
 * Accessors
 * ========================================================================== */

uint64_t
s3_wal_get_next_seq(const struct s3_wal *wal)
{
	return wal ? wal_make_seq(wal, wal->seq_next) : 0;
}

void
s3_wal_get_stats(const struct s3_wal *wal, struct s3_wal_stats *out)
{
	if (!wal || !out) {
		return;
	}
	*out = wal->stats;
}

SPDK_LOG_REGISTER_COMPONENT(s3_wal)
