/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   s3lvol common type definitions
 */

#ifndef S3LVOL_TYPES_H
#define S3LVOL_TYPES_H

#include "spdk/stdinc.h"
#include "spdk/uuid.h"

/* ==========================================================================
 * Fixed constants (design principle P4: a single block granularity end to end)
 * ========================================================================== */

/* The block size is fixed at 4 KiB and is not configurable.
 * It runs through blobstore page / s3_bs_dev block / NVMe LBA size / user I/O
 * boundaries alike. */
#define S3LVOL_BLOCK_SIZE       4096
#define S3LVOL_BLOCK_SHIFT      12

/* Defaults; each can be overridden through the create_lvstore RPC */
#define S3LVOL_DEFAULT_CHUNK_SIZE    (1024 * 1024)   /* 1 MiB, the LBA range one S3 object carries */
#define S3LVOL_DEFAULT_CLUSTER_SIZE  (1024 * 1024)   /* 1 MiB, blobstore CoW granularity */

/* Snapshot chain depth limits.
 *
 * MAX is a hard consequence rather than a policy: export_build_chain() walks the
 * chain into a stack array of this size, and a chain deeper than it makes
 * export_snapshot fall back to copying the whole volume. That fallback is correct
 * but expensive and, because a copied (dense) export is never reaped, permanent.
 *
 * SOFT is where that becomes worth saying out loud. Nothing enforces it -- a
 * snapshot is the user's to keep, and refusing to create one because a chain is
 * long would break an ordinary workflow to avoid a cost the user may be happy to
 * pay. So it warns, once per lvol per crossing, and the depth is reported by
 * rcow_get_lvstores so a control plane can act before the cliff rather than
 * discover it afterwards.
 *
 * The gap between the two is the room to act in: eight snapshots' worth. */
#define S3LVOL_DEFAULT_MAX_CHAIN_DEPTH   32
#define S3LVOL_DEFAULT_SOFT_CHAIN_DEPTH  24

/* ==========================================================================
 * S3 target
 * The bucket is an lvstore-level property, bound at create/attach time and
 * immutable for the lifetime of the lvstore.
 * ========================================================================== */

enum s3_auth_mode {
	S3_AUTH_STATIC = 0,   /* access_key + secret_key passed explicitly */
	S3_AUTH_ENV,          /* AWS_* environment variables */
	S3_AUTH_IAM,          /* EC2/EKS IAM role, auto-refreshed by CRT */
	S3_AUTH_STS,          /* AssumeRole */
	S3_AUTH_FILE,         /* ~/.aws/credentials */
};

struct s3_target {
	char                *endpoint;
	char                *region;
	char                *bucket;
	char                *prefix;

	enum s3_auth_mode    auth_mode;
	char                *access_key;
	char                *secret_key;
	char                *session_token;
	char                *profile;
	char                *role_arn;

	bool                 use_path_style;
	bool                 verify_tls;
	char                *ca_bundle_path;

	bool                 enable_sse;
	char                *sse_kms_key_id;
};

/* ==========================================================================
 * lvstore create/attach options
 * ========================================================================== */

struct s3_lvs_opts {
	struct s3_target     target;

	/* Namespace this lvstore lives in; resolved to \c target by the caller
	 * through rcow_namespace_to_target(). Not named "namespace" because this
	 * header is reachable from C++ translation units, where that is a keyword. */
	const char          *ns_name;
	const char          *lvs_name;

	/* The local bdev that carries WAL / chunk cache.
	 * When wal_bdev is NULL it shares the device with cache_bdev
	 * (single-bdev layout). */
	const char          *wal_bdev_name;
	const char          *cache_bdev_name;

	uint64_t             capacity_bytes;   /* logical provisioned capacity; required on create, read back from metadata on attach */
	uint32_t             chunk_size;
	uint32_t             cluster_size;

	uint32_t             wal_size_mb;
	uint32_t             journal_size_mb;
	uint32_t             cache_size_mb;
	/* Process-shared write-back payload budget for this lvstore. Zero selects
	 * 4096 MiB. It is runtime policy and may change on a clean attach. */
	uint32_t             writeback_size_mb;
	/* Whole-object DRAM cache entries. Process policy: not persisted, and an
	 * attach may choose a different value. Zero disables the RAM tier. */
	uint32_t             cache_hot_bufs;
	uint32_t             uploader_threads;

	/* Longest a committed mapping may stay only in the journal, in seconds.
	 * 0 selects the built-in default (S3_CKPT_DEFAULT_INTERVAL_SEC).
	 *
	 * This is a recovery-time bound, not a space bound: the usage-based
	 * trigger already keeps the journal from filling, but under a light write
	 * load it can take days to reach, and a crash then has to replay all of
	 * it. Not persisted -- it is a policy of the running process, so an
	 * attach may legitimately pick a different one from the create. */
	uint32_t             checkpoint_interval_sec;

	bool                 enable_compression;
	bool                 auto_create_bucket;

	/* Ignore an existing owner marker on S3 and take over forcibly.
	 *
	 * It exists because of crash residue: the marker **deliberately does not
	 * expire**, so it is still there after a process is killed, and it is the
	 * normal starting point of the recovery flow. The semantics are "I have
	 * confirmed the other side is really gone" -- if it is actually still
	 * alive, two processes will write to the same keys at once. */
	bool                 force;

	/* Attach onto a local device that does not hold this lvstore: format it
	 * and rebuild the chunk map from the checkpoint and the shipped journal
	 * segments in S3 instead of reading it back from the device's journal.
	 *
	 * For a replacement node, where the bucket survived and the disk did
	 * not. An ordinary attach cannot start there: the geometry, the
	 * checkpoint LSN and the identity all come out of the local super block,
	 * and there is none.
	 *
	 * *The named wal_bdev is overwritten.* Asking for a rebuild asserts that
	 * nothing on it is worth keeping, and no attempt is made to read it
	 * first -- see s3lvol_lvstore_attach().
	 *
	 * capacity_bytes becomes mandatory with this set: it is the only field
	 * with no copy anywhere in the bucket. A value at or above the original
	 * is safe; too small fails the replay with -ERANGE rather than silently
	 * truncating.
	 *
	 * journal_size_mb and wal_size_mb are also read on this path, and are
	 * optional. They describe the *device's* layout rather than the
	 * lvstore's, so the replacement disk need not repeat the original's
	 * choice -- and must not, when it is a different size. Zero takes the
	 * same defaults as create.
	 *
	 * New fields go at the tail of this struct -- see the note in
	 * mk/s3lvol.common.mk about a field inserted in the middle. */
	bool                 rebuild_from_s3;

	/* Attach a disk whose generation does not match `<lvs>/meta/incarnation`
	 * anyway, publishing a new generation so that this disk becomes the
	 * current one.
	 *
	 * This is the way *back* from a takeover that should not have happened
	 * -- typically a rebuild_from_s3 that published its generation and then
	 * failed. The takeover retires the original disk, which is the point;
	 * nothing else can un-retire it -- a second rebuild would format it,
	 * and an ordinary attach refuses it.
	 *
	 * Only possible while the generation that took over has not changed S3:
	 * the checkpoint is still the one it found, and no segment extends the
	 * chain past where it found it ended (see s3_incarnation.h). Then S3 is
	 * what this disk last saw and the attach is an ordinary one; nothing
	 * that reached S3 is lost. Otherwise -ESTALE: the two histories have
	 * diverged in S3 and cannot be combined, so the newer generation is the
	 * only one left. Also refused for a disk superseded more than once, or
	 * ahead of the bucket.
	 *
	 * Deliberately **not** folded into force. force means "I have confirmed
	 * the other holder is gone", which an operator says routinely after a
	 * crash; this means "I want this older disk back", which abandons
	 * whatever the newer generation wrote that never reached S3. A flag
	 * people pass by habit must not also be able to do that. For the same
	 * reason it is refused together with rebuild_from_s3, which publishes a
	 * new generation on its own. The newer generation must be stopped
	 * first: the check holds only for as long as nothing else writes.
	 *
	 * Rejected, not ignored, when there is nothing to adopt: an operator
	 * who passes it has a mismatch in mind, and silently accepting it on a
	 * healthy pair would teach them it is harmless. */
	bool                 adopt_incarnation;

	/* Let a rebuild_from_s3 throw away this node's shared write-back ring
	 * when it still holds records that never reached S3.
	 *
	 * A rebuild refuses to start in that situation, because the ring is the
	 * sole copy of those writes and nothing else can replay them: the ring
	 * carries no generation, so the incarnation gate cannot see it, and the
	 * rebuilt lvstore has the same uuid the ring was bound to, so the
	 * write-back layer's own -EXDEV check matches and lets it through. The
	 * records would be recovered into the rebuilt lvstore as if they had
	 * been in S3 all along -- which contradicts what rebuild_from_s3 means,
	 * since the caller has already declared the local device not to be the
	 * authority.
	 *
	 * Mirrors what create has always done (it refuses on -ENOTEMPTY rather
	 * than formatting over the only recovery source), with this flag as the
	 * deliberate way past it.
	 *
	 * Separate from force for the same reason adopt_incarnation is: force
	 * asserts that another holder is gone, which operators say routinely
	 * after a crash, while this one destroys local data that nothing else
	 * holds a copy of. The ring is still checked against the lvstore uuid
	 * before being discarded, so this cannot throw away a ring belonging to
	 * a different lvstore that happens to share the name. */
	bool                 discard_writeback;
};

/* ==========================================================================
 * chunk_map entry
 * The chunk_index -> chunk_uuid mapping, the only level of the three-level
 * mapping chain that needs a table lookup.
 * ========================================================================== */

enum s3_chunk_flags {
	S3_CHUNK_IN_S3       = 1u << 1,   /* confirmed to exist on S3 */
};

struct s3_chunk_map_entry {
	struct spdk_uuid     uuid;
	uint64_t             gen;
	uint16_t             flags;
};

#endif /* S3LVOL_TYPES_H */
