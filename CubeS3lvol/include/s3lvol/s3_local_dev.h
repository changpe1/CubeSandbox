/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   s3_local_dev -- super block and region layout on the local bdev 
 *
 *   === Layout ===
 *
 *   Single bdev (WAL and cache share one device):
 *
 *     offset      region
 *     0           super (4 KiB)
 *     4K          metadata journal
 *     +256MWAL ring
 *     +...        chunk cache (whatever capacity is left)
 *
 *   Dual bdev (caller explicitly passes --wal-bdev + --cache-bdev):
 *
 *     WAL bdev:    super | metadata journal | WAL ring
 *     Cache bdev:  chunk cache
 *
 *   The super block *always records each region's offset/size explicitly*
 *   rather than deriving them from compile-time constants. That way changing
 *   the layout or a region size does not silently invalidate existing disks --
 *   the old layout is still readable and can be recognized.
 *
 *   === Why this is a separate file ===
 *
 *   The journal (s3_journal.c), the WAL (s3_wal.c) and the cache
 *   (s3_chunk_cache.c) all read and write some region of the local bdev, and
 *   all of them need to know "where does my region start and how big is it".
 *   Keeping the layout and the super block I/O here means each of them just
 *   takes a region descriptor and never has to parse the super block itself.
 */

#ifndef S3LVOL_LOCAL_DEV_H
#define S3LVOL_LOCAL_DEV_H

#include "spdk/stdinc.h"
#include "spdk/bdev.h"
#include "spdk/assert.h"
#include "spdk/uuid.h"

/* Super block magic "S3LVOLSB", used to tell whether a disk already carries
 * our layout. */
#define S3_SUPER_MAGIC          0x53334C564F4C5342ULL

/* Version 2 added capacity_bytes and lvs_name, both of which the attach path
 * needs: the geometry it hands to blobstore has to be the geometry the lvstore
 * was created with, and the name is what proves this disk belongs to the
 * lvstore being attached. A v1 disk carries neither, so it is rejected with
 * -EPROTO rather than guessed at. */
#define S3_SUPER_VERSION        2
#define S3_SUPER_SIZE           4096

/* Room for the lvstore name in the super block. Matches SPDK_LVS_NAME_MAX, but
 * spelled out here because lib/ must not depend on the lvol library. */
#define S3_LVS_NAME_MAX         64

/* ==========================================================================
 * The incarnation (generation) record
 *
 * === What it is for ===
 *
 * `rebuild_from_s3` lets a replacement node take an lvstore over from the
 * bucket alone. Nothing stops the original node from coming back afterwards
 * with its old disk still in place, and every identity check that existed
 * before this record answers only "is this the same lvstore" -- which it is.
 * The old disk then passes, replays the writes that never reached S3, and
 * silently overwrites newer data while forking the segment chain.
 *
 * So a second question has to be answerable *before* anything is replayed: "is
 * this disk the current generation of that lvstore". `<lvs>/meta/incarnation`
 * in S3 holds the authoritative counter and this record holds the disk's copy
 * of it. A takeover bumps the one in S3, which is what retires every disk that
 * still carries the older number.
 *
 * === Why it is not a field in the super block ===
 *
 * Because the super block is a shipped on-disk format and growing it would
 * mean S3_SUPER_VERSION 3, i.e. every existing disk rejected with -EPROTO by
 * s3_local_dev_open(). A separate self-describing record in the *unused tail of
 * the same 4 KiB block* costs nothing and leaves v2 disks readable: an absent
 * or unrecognised record simply means "this disk does not know its generation",
 * which is the honest state for a disk formatted by an older build.
 *
 * S3_GEN_OFFSET sits far past the current end of struct s3_super_block (204
 * bytes) on purpose, so the super block keeps the room to grow by appending
 * that its own comment promises. Both bounds are asserted below.
 *
 * === The one thing to know before touching super block I/O ===
 *
 * This record shares a block with the super block, so *every write of that
 * block must carry both*. s3_local_dev.c keeps a shadow copy of the whole 4 KiB
 * block and writes that, rather than a freshly zeroed buffer with only the
 * super block in it -- which is what it used to do, and which would erase this
 * record on every checkpoint.
 * ========================================================================== */

/* "S3LVOLGE" */
#define S3_GEN_MAGIC            0x53334C564F4C4745ULL
#define S3_GEN_VERSION          1
#define S3_GEN_OFFSET           2048

/* Upper bound for the recorded host name. Same size as the owner marker's, but
 * spelled out separately: this header must not depend on s3_owner.h, which
 * pulls in the S3 client. */
#define S3_GEN_NODE_MAX         64

/* On-disk incarnation record. Same rule as the super block: append at the tail
 * and bump S3_GEN_VERSION, never reorder. */
struct s3_lvs_generation {
	uint64_t         magic;
	uint32_t         version;
	uint32_t         reserved0;

	/* Which lvstore this generation belongs to.
	 *
	 * Recorded so that a record left behind by a *different* lvstore -- a
	 * disk reformatted by an older build, which does not know to clear this
	 * area -- cannot be mistaken for this one's generation. Zero means
	 * unknown, exactly as in the super block. */
	struct spdk_uuid lvs_uuid;

	/* Monotonically increasing. Bumped in S3 by a takeover (create or
	 * rebuild_from_s3); an ordinary attach and a clean unload never move it,
	 * so re-attaching the same disk repeatedly cannot fence itself. */
	uint64_t         incarnation;

	/* Who wrote it and when. **Diagnostics only** -- no decision reads
	 * these, in the same spirit as the owner marker's timestamp. */
	uint64_t         written_unix_sec;
	char             node[S3_GEN_NODE_MAX];

	/* CRC32C over every field above, computed with this field zeroed.
	 *
	 * Its own, not the super block's: the two are written together but a
	 * torn write must not make a valid super block look corrupt, nor the
	 * other way round. */
	uint32_t         crc;
} __attribute__((packed));

/* Default metadata journal size.
 *
 * NOTE: 256 MiB was chosen against the checkpoint threshold ("journal >= 128
 * MiB triggers a checkpoint"), leaving 2x headroom so the journal does not fill
 * up before a checkpoint completes. The threshold should probably become a
 * percentage of capacity instead of an absolute value, otherwise a smaller
 * journal configured by the caller wraps before the absolute threshold is ever
 * reached. */
#define S3_JOURNAL_DEFAULT_SIZE (256ULL * 1024 * 1024)

/* Default WAL ring size. The design suggests 1-4 GiB. */
#define S3_WAL_DEFAULT_SIZE     (1024ULL * 1024 * 1024)

enum s3_region_id {
	S3_REGION_SUPER = 0,
	S3_REGION_JOURNAL,
	S3_REGION_WAL,
	S3_REGION_CACHE,
	S3_REGION_COUNT,
};

/* Where a region lives on some bdev. All I/O is expressed relative to this,
 * so a component never needs to know what precedes it on the device. */
struct s3_region {
	uint64_t         offset;    /* byte offset within the bdev */
	uint64_t         size;      /* byte length */
	bool             valid;
};

/* On-disk super block. *Once this layout ships, field order must not change*;
 * only append at the tail and bump the version. */
struct s3_super_block {
	uint64_t         magic;
	uint32_t         version;
	uint32_t         block_size;        /* always 4096 (P4); recorded so it can be validated */

	/* uuid of the lvstore this disk belongs to.
	 *
	 * All zeroes until the lvstore has actually been created: blobstore
	 * generates the uuid itself and will not accept one from outside, so it
	 * is only known once spdk_lvs_init() has completed and is written back
	 * then (s3_local_dev_set_lvs_uuid). The attach path treats all-zeroes as
	 * "unknown, do not check" -- a create that crashed between formatting the
	 * disk and initialising the lvstore leaves exactly that state. */
	struct spdk_uuid lvs_uuid;

	uint32_t         chunk_size;
	uint32_t         reserved0;

	/* Explicit per-region layout, indexed by enum s3_region_id.
	 * In the dual-bdev case CACHE's offset/size refer to the cache bdev. */
	struct {
		uint64_t offset;
		uint64_t size;
	} regions[S3_REGION_COUNT];

	/* Generation of the most recent checkpoint and the journal LSN it
	 * covers. Recovery uses this to decide where replay starts. */
	uint64_t         checkpoint_gen;
	uint64_t         checkpoint_lsn;

	/* Logical provisioning capacity of the lvstore, in bytes.
	 *
	 * Recorded because the attach path has to hand blobstore the *same*
	 * geometry it was created with. blobstore rejects a device smaller than
	 * the size in its own super block (blobstore.c:1855), and a device that
	 * is larger silently invites a grow. Asking the operator to repeat the
	 * capacity on every attach would make a typo look like corruption. */
	uint64_t         capacity_bytes;

	/* Name of the lvstore, NUL terminated.
	 *
	 * This is the one identity check the attach path can make *before* it
	 * replays anything, which is why it exists: the S3 key prefix is derived
	 * from the name, so a mismatch means the local device belongs to a
	 * different lvstore and replaying its log would write foreign data into
	 * this one. */
	char             lvs_name[S3_LVS_NAME_MAX];

	/* Dual-bdev marker. When single, the cache shares the journal/WAL
	 * device. */
	uint8_t          dual_bdev;
	uint8_t          reserved1[7];

	/* CRC32C over every field above. Kept last, and treated as zero while
	 * computing itself. */
	uint32_t         crc;
} __attribute__((packed));

SPDK_STATIC_ASSERT(sizeof(struct s3_super_block) <= S3_SUPER_SIZE,
		   "super block must fit in one 4 KiB block");

/* The super block must not have grown into the generation record, and the
 * record must still end inside the block. Both are the reason S3_GEN_OFFSET is
 * a round number far from either end. */
SPDK_STATIC_ASSERT(sizeof(struct s3_super_block) <= S3_GEN_OFFSET,
		   "the super block has grown into the incarnation record");
SPDK_STATIC_ASSERT(S3_GEN_OFFSET + sizeof(struct s3_lvs_generation) <=
		   S3_SUPER_SIZE,
		   "the incarnation record must fit in the super block's block");

struct s3_local_dev;
struct s3_local_qos;

typedef void (*s3_local_dev_cb)(void *cb_arg, int status);

typedef void (*s3_local_dev_open_cb)(void *cb_arg, struct s3_local_dev *dev,
				     int status);

/**
 * What to record when formatting a fresh layout.
 *
 * A struct rather than a parameter list because most of these end up verbatim in
 * the super block, and a call with seven positional arguments of which four are
 * integers is one transposition away from a silently wrong disk.
 */
struct s3_local_dev_format_opts {
	/* bdev holding super + journal + WAL. Required. */
	const char *wal_bdev_name;

	/* bdev holding the chunk cache; NULL means it shares the WAL device
	 * (single-bdev layout). */
	const char *cache_bdev_name;

	/* Which lvstore this disk belongs to. Required: the attach path has
	 * nothing else to check before it starts replaying. */
	const char *lvs_name;

	/* Logical provisioning capacity of the lvstore. Required, because the
	 * attach path reads it back instead of asking the operator again. */
	uint64_t    capacity_bytes;

	uint32_t    chunk_size;

	uint64_t    journal_size;   /* 0 for the default */
	uint64_t    wal_size;       /* 0 for the default */
};

/**
 * Open the local bdev(s) and *format* a fresh layout (used when creating a
 * new lvstore).
 *
 * Writes the super block and zeroes the journal head. *This overwrites
 * whatever was on the disk.*
 *
 * lvs_uuid is left all-zeroes: blobstore assigns it and will not take one from
 * outside, so it is written back with s3_local_dev_set_lvs_uuid() once
 * spdk_lvs_init() has completed.
 *
 * Asynchronous: when the callback fires the super block is durable and
 * \c dev is usable (NULL on failure). The callback *may run before this
 * function returns* (argument validation or submission failure).
 */
void s3_local_dev_format(const struct s3_local_dev_format_opts *opts,
			 s3_local_dev_open_cb cb_fn, void *cb_arg);

/**
 * Would s3_local_dev_format() with these options get past its own checks?
 *
 * Same validation, same layout arithmetic, nothing written: the bdevs are
 * opened for write (so a device already claimed by another lvstore is refused
 * here too) and closed again before this returns. For a caller that has
 * to commit to something irreversible *before* the format -- a rebuild publishes
 * the generation that retires the disk it takes over from -- and would rather
 * learn that the device is missing, busy or too small while that is still undone.
 *
 * Synchronous. 0, or the errno format would have failed with (-ENODEV for a
 * bdev that does not exist, -ENOSPC for one too small, -EINVAL, ...). Not a
 * promise: the device can still fail the write itself.
 */
int s3_local_dev_format_check(const struct s3_local_dev_format_opts *opts);

/**
 * Open the local bdev(s) and *read* the existing layout (used when attaching
 * an existing lvstore).
 *
 * Asynchronous. status: -ENODEV bdev not found; -EILSEQ bad super block magic
 * or CRC; -EPROTO unsupported version.
 */
void s3_local_dev_open(const char *wal_bdev_name, const char *cache_bdev_name,
		       s3_local_dev_open_cb cb_fn, void *cb_arg);

void s3_local_dev_close(struct s3_local_dev *dev);

/**
 * Look up where a region lives.
 */
const struct s3_region *s3_local_dev_get_region(struct s3_local_dev *dev,
						enum s3_region_id id);

/**
 * Get the bdev descriptor / channel backing a region.
 *
 * In a single-bdev layout every region returns the same one; in a dual-bdev
 * layout the CACHE region returns the cache bdev.
 *
 * Channels are per-thread, so this must be called on the thread that will use
 * them.
 */
struct spdk_bdev_desc *s3_local_dev_get_desc(struct s3_local_dev *dev,
					     enum s3_region_id id);
struct spdk_io_channel *s3_local_dev_get_channel(struct s3_local_dev *dev,
						 enum s3_region_id id);

struct s3_local_qos *s3_local_dev_get_qos(struct s3_local_dev *dev);

/* True when WAL and cache share one bdev. QoS only gates the cache in that
 * layout; a separate cache bdev does not contend with WAL commits. */
bool s3_local_dev_cache_shares_wal(struct s3_local_dev *dev);

const struct s3_super_block *s3_local_dev_get_super(struct s3_local_dev *dev);

/**
 * Record the lvstore uuid in the super block and persist it.
 *
 * Called once on the create path, right after spdk_lvs_init() has handed out the
 * uuid. Nothing on the write path depends on it; it exists so that a later
 * attach can refuse a local device that belongs to a *different incarnation* of
 * an lvstore with the same name -- the case where the lvstore was destroyed and
 * recreated while this disk was kept. Without it that pairing looks valid and
 * replay writes stale data into the new lvstore.
 *
 * A failure here is not fatal to the create: the lvstore works, only the attach
 * check degrades to name-only. The caller should log it and carry on rather than
 * unwind a working lvstore.
 */
void s3_local_dev_set_lvs_uuid(struct s3_local_dev *dev,
			       const struct spdk_uuid *lvs_uuid,
			       s3_local_dev_cb cb_fn, void *cb_arg);

/**
 * Update the checkpoint pointer in the super block and persist it.
 *
 * Called once a checkpoint completes. It doubles as the proof that "the
 * journal may be truncated up to lsn", so the caller must wait for this
 * callback (i.e. for durability) before truncating the journal. Otherwise a
 * crash would leave an old checkpoint paired with an already-truncated
 * journal, which loses metadata.
 */
void s3_local_dev_update_checkpoint(struct s3_local_dev *dev,
				    uint64_t gen, uint64_t lsn,
				    s3_local_dev_cb cb_fn, void *cb_arg);

/**
 * Read the incarnation this disk belongs to.
 *
 * \param out_uuid        may be NULL; the lvstore uuid the record names, which
 *                        is all-zeroes when it was written before the uuid was
 *                        known
 * \param out_incarnation the generation counter; never 0 on success, so a
 *                        caller may use 0 as "none"
 *
 * \return 0; -ENOENT when the disk carries no record this build can use --
 * absent, written by a build that did not know about it, or of an unrecognised
 * version -- which the caller answers by stamping the value S3 holds; or
 * -EILSEQ when a record of this version is there but damaged (CRC mismatch, or
 * holding 0). The last is deliberately not folded into -ENOENT: stamping over
 * it would let a disk whose record said "superseded" through because the
 * record is unreadable.
 */
int s3_local_dev_get_incarnation(struct s3_local_dev *dev,
				 struct spdk_uuid *out_uuid,
				 uint64_t *out_incarnation);

/**
 * Record the incarnation on this disk and persist it.
 *
 * **The copy in S3 must be durable first.** This value is what makes a disk
 * usable, so writing it before `<lvs>/meta/incarnation` agrees would, on a
 * crash in between, leave a disk claiming a generation that the authority never
 * issued -- and an operator with no way to tell which of the two is ahead.
 * Every caller in this tree follows that order.
 *
 * \param incarnation must be non-zero; 0 is reserved for "none" by
 *                    s3_local_dev_get_incarnation()
 */
void s3_local_dev_set_incarnation(struct s3_local_dev *dev,
				  const struct spdk_uuid *lvs_uuid,
				  uint64_t incarnation,
				  s3_local_dev_cb cb_fn, void *cb_arg);

#endif /* S3LVOL_LOCAL_DEV_H */
