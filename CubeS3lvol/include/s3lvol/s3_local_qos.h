/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   s3_local_qos -- priority scheduling for the shared local bdev
 *
 *   WAL, journal and the chunk cache share one local device in the default
 *   layout. Dest-cache fills are 1 MiB writes; left ungated they sit in the
 *   same disk queue as WAL commits and stretch those commits from a few
 *   milliseconds to tens of milliseconds.
 *
 *   Priority, highest first:
 *     1. WAL / journal / super  (meta)
 *     2. cache reads
 *     3. cache writes
 *
 *   Meta I/O is never queued. Cache reads wait while any meta I/O is in
 *   flight or the WAL hold is set. Cache writes wait while any meta I/O or
 *   cache read is in flight or queued, while the WAL hold is set, while a
 *   host write or unmap is outstanding, and at most
 *   S3_LOCAL_QOS_CACHE_WRITE_MAX fills run at once. The lvol bdev counts a
 *   guest write from submit until completion. bs_dev also counts writes that
 *   never pass through the lvol bdev. When the cache lives on a different
 *   bdev from the WAL, the cache is left ungated.
 */

#ifndef S3LVOL_LOCAL_QOS_H
#define S3LVOL_LOCAL_QOS_H

#include "spdk/stdinc.h"
#include "spdk/thread.h"

#define S3_LOCAL_QOS_CACHE_WRITE_MAX 2

struct s3_local_qos;

typedef void (*s3_local_qos_issue_cb)(void *cb_arg);

int s3_local_qos_create(struct s3_local_qos **out);
void s3_local_qos_destroy(struct s3_local_qos *qos);

/* Meta I/O is submitted by the caller immediately. These only account for it
 * so lower classes can wait. NULL qos is a no-op, for unit tests that open a
 * cache without a local_dev. */
void s3_local_qos_meta_begin(struct s3_local_qos *qos);
void s3_local_qos_meta_end(struct s3_local_qos *qos);

/* WAL sets this while it still has queued or in-flight work. Cache reads and
 * cache writes stay queued for the whole hold. */
void s3_local_qos_set_meta_hold(struct s3_local_qos *qos, bool hold);

/* A host write or unmap is outstanding. The lvol bdev counts it from submit
 * until completion, which covers blobstore cluster allocation before the
 * request reaches bs_dev. bs_dev also counts writes that never pass through
 * the lvol bdev, such as blobstore metadata. Cache writes wait while any of
 * these are in flight. */
void s3_local_qos_fg_write_begin(struct s3_local_qos *qos);
void s3_local_qos_fg_write_end(struct s3_local_qos *qos);

/* Queue or issue a cache read/write. issue_cb runs on \c thread, either now
 * or after higher-priority I/O drains. The matching complete() must run from
 * the bdev completion, including the submit-failure path after issue_cb has
 * already been invoked. */
/* If the disk can take a cache read now, account for it and return true.
 * The caller then submits the bdev I/O itself. Otherwise queue issue_cb. */
bool s3_local_qos_cache_read_try_begin(struct s3_local_qos *qos);
void s3_local_qos_cache_read_queue(struct s3_local_qos *qos,
				   struct spdk_thread *thread,
				   s3_local_qos_issue_cb issue_cb, void *cb_arg);
void s3_local_qos_cache_read_complete(struct s3_local_qos *qos);

bool s3_local_qos_cache_write_try_begin(struct s3_local_qos *qos);
void s3_local_qos_cache_write_queue(struct s3_local_qos *qos,
				    struct spdk_thread *thread,
				    s3_local_qos_issue_cb issue_cb, void *cb_arg);
void s3_local_qos_cache_write_complete(struct s3_local_qos *qos);

#endif /* S3LVOL_LOCAL_QOS_H */
