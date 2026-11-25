/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */

/**
 * \file
 * s3_incarnation -- which generation of an lvstore is the current one
 *
 * `<lvs_name>/meta/incarnation` holds a counter. The disk that may serve the
 * lvstore is the one whose own record (see struct s3_lvs_generation in
 * s3_local_dev.h) carries the same number. Taking the lvstore over bumps it,
 * which retires every other disk in one write.
 *
 * === The hole this fills ===
 *
 * The owner marker answers "is somebody serving this lvstore right now". It
 * cannot answer "did somebody serve it while I was away", because a clean
 * unload leaves no marker and a `--force` takeover leaves one belonging to the
 * new owner. Neither tells a returning node that its disk has been superseded.
 *
 * That is not hypothetical. `rebuild_from_s3` exists precisely to move an
 * lvstore to a replacement node, and the failed node's disk does not disappear
 * when it does. If that node is repaired and started again, every check that
 * existed before this one passes -- the lvstore name matches, the lvstore uuid
 * matches, the checkpoint is readable -- because it really is the same
 * lvstore. The disk then replays the writes that had not reached S3 when it
 * died, overwriting newer data and forking the segment chain, and nothing in
 * the logs says anything is wrong.
 *
 * === Why this is not the lease that was rejected ===
 *
 * It makes no judgement about liveness and has no timeout. It records an event
 * that has already happened -- "this lvstore was taken over" -- and a
 * superseded node reads a fact, not an inference. Nobody is ever declared dead
 * for being slow.
 *
 * === The order that matters ===
 *
 * **S3 first, the disk second.** This object is the authority; the disk's copy
 * is a cache of it. A crash between the two therefore leaves a disk that does
 * not know its generation, which the attach path resolves by reading this
 * object and stamping it. The reverse order would leave a disk claiming a
 * generation that was never issued, with no way to tell which side is ahead.
 *
 * === What it does not do ===
 *
 * It does not arbitrate between two nodes starting at the same instant -- that
 * is the owner marker's job, and it cannot do it either (see s3_owner.h). The
 * two cover different mistakes: the marker catches a holder that is still
 * there, this catches a holder that has been replaced.
 *
 * === Handing a takeover back (adopt_incarnation) ===
 *
 * Adopting the superseded disk means: S3 as it stood at the takeover, plus that
 * disk's own unshipped tail. That is only a well-defined state while the
 * generation that took over has changed nothing in S3 -- the moment it writes
 * a checkpoint (one key, overwritten), ships a segment (LSNs that overlap the
 * old disk's tail) or releases a superseded object, there is no way back short
 * of a per-generation history S3 does not keep.
 *
 * So every takeover records a baseline in this document -- the checkpoint gen
 * and LSN it found, and where the segment chain ended -- and adopt is allowed
 * only while S3 still matches it: same checkpoint, and no segment extending
 * the chain past that end. Then there is nothing to discard, and the old disk
 * attaches exactly as it would have before the takeover. Otherwise adopt is
 * refused, and the only way forward is to keep the new generation.
 *
 * The chain end is recorded in a second write, after the new generation has
 * replayed the chain and before it starts shipping or checkpointing; any
 * attach of that generation that finds it missing writes it at the same
 * point. Until it is there, the generation provably has not shipped anything.
 */

#ifndef S3LVOL_S3_INCARNATION_H
#define S3LVOL_S3_INCARNATION_H

#include "spdk/stdinc.h"
#include "spdk/uuid.h"

#include "s3lvol/s3_client.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Upper bound for the document, and the length of the fixed-size range GET used
 * to read it. The real content is around 150 bytes. */
#define S3_INCARNATION_DOC_MAX  512

/* Upper bound for the recorded host name, matching struct s3_lvs_generation. */
#define S3_INCARNATION_NODE_MAX 64

struct s3_incarnation_info {
	/* Never 0 in a valid document: 0 is how every caller spells "none". */
	uint64_t         incarnation;

	/* The lvstore this generation belongs to, or all-zeroes when it was
	 * published before blobstore had generated one. Used for an early
	 * identity check, and only when both sides have a real value. */
	struct spdk_uuid lvs_uuid;

	/* Diagnostics only, like the owner marker's equivalents. */
	char             node_id[S3_INCARNATION_NODE_MAX];
	uint64_t         written_ts;

	/* The takeover baseline: what S3 held at the moment this generation
	 * took the lvstore over from the previous one, by rebuild_from_s3 or by
	 * adopt_incarnation. Absent on a generation that was merely established
	 * (create, or the first attach of a pre-upgrade lvstore), which has no
	 * predecessor to hand back to. See "Handing a takeover back" above. */
	bool             has_takeover;
	uint64_t         takeover_ckpt_gen;
	uint64_t         takeover_ckpt_lsn;

	/* Where the segment chain ended at the takeover. Not known when the
	 * generation is published -- it takes the segment replay to find out --
	 * so it is recorded by a second write, before the new generation ships
	 * anything. has_takeover_s3_lsn is false in between, and that is itself
	 * information: no segment of this generation can exist yet. */
	bool             has_takeover_s3_lsn;
	uint64_t         takeover_s3_lsn;
};

typedef void (*s3_incarnation_get_cb)(void *cb_arg,
				      const struct s3_incarnation_info *info,
				      int status);

typedef void (*s3_incarnation_cb)(void *cb_arg, int status);

/**
 * Read the current generation of \c lvs_name.
 *
 * status: 0 with \c info populated; -ENOENT when the object does not exist,
 * which is an lvstore created before this mechanism existed; -EIO when it
 * exists but cannot be parsed.
 *
 * An unparseable document is **not** softened into -ENOENT, unlike the owner
 * marker's. The marker is read to find out whether somebody is there, so an
 * unreadable one still answers the question; this is read to decide whether a
 * disk may be replayed, and "I could not tell" must not be answered with "go
 * ahead".
 *
 * Asynchronous. The callback **may fire before this function returns** (param
 * validation or submission failure).
 */
void s3_incarnation_get(struct s3_client *client, const char *lvs_name,
			s3_incarnation_get_cb cb_fn, void *cb_arg);

/**
 * Publish \c info as the current generation of \c lvs_name.
 *
 * The caller must already hold the owner marker. Publishing retires every disk
 * carrying an older number, so doing it on the way to an ownership check that
 * then fails would fence a node that is legitimately running.
 *
 * Publishes every field of \c info that the caller sets: incarnation (non-zero),
 * lvs_uuid and the takeover baseline. node_id and written_ts are filled in here
 * and ignored on input.
 */
void s3_incarnation_put_info(struct s3_client *client, const char *lvs_name,
			     const struct s3_incarnation_info *info,
			     s3_incarnation_cb cb_fn, void *cb_arg);

#ifdef __cplusplus
}
#endif

#endif /* S3LVOL_S3_INCARNATION_H */
