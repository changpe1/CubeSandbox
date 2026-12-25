/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   Shared-disk QoS. Design notes are in include/s3lvol/s3_local_qos.h.
 */

#include "spdk/stdinc.h"
#include "spdk/log.h"
#include "spdk/queue.h"
#include "spdk/thread.h"

#include "s3lvol/s3_local_qos.h"

struct qos_waiter {
	struct spdk_thread         *thread;
	s3_local_qos_issue_cb       issue_cb;
	void                       *cb_arg;
	TAILQ_ENTRY(qos_waiter)     link;
};

TAILQ_HEAD(qos_waiters, qos_waiter);

struct s3_local_qos {
	pthread_mutex_t     lock;
	uint32_t            meta_inflight;
	bool                meta_hold;
	uint32_t            fg_write_inflight;
	uint32_t            cache_read_inflight;
	uint32_t            cache_write_inflight;
	struct qos_waiters  cache_reads;
	struct qos_waiters  cache_writes;
};

static void
qos_issue_on_thread(void *arg)
{
	struct qos_waiter *w = arg;

	w->issue_cb(w->cb_arg);
	free(w);
}

/* Returns false if the waiter was put back because it could not be bounced
 * onto its own thread. The caller must stop draining in that case. */
static bool
qos_issue(struct s3_local_qos *qos, struct qos_waiter *w, bool is_read)
{
	if (w->thread == NULL || w->thread == spdk_get_thread()) {
		w->issue_cb(w->cb_arg);
		free(w);
		return true;
	}
	if (spdk_thread_send_msg(w->thread, qos_issue_on_thread, w) == 0) {
		return true;
	}

	SPDK_ERRLOG("Failed to bounce a QoS cache I/O issue\n");
	pthread_mutex_lock(&qos->lock);
	if (is_read) {
		assert(qos->cache_read_inflight > 0);
		qos->cache_read_inflight--;
		TAILQ_INSERT_HEAD(&qos->cache_reads, w, link);
	} else {
		assert(qos->cache_write_inflight > 0);
		qos->cache_write_inflight--;
		TAILQ_INSERT_HEAD(&qos->cache_writes, w, link);
	}
	pthread_mutex_unlock(&qos->lock);
	return false;
}

static bool
qos_can_issue_read(const struct s3_local_qos *qos)
{
	return qos->meta_inflight == 0 && !qos->meta_hold;
}

static bool
qos_can_issue_write(const struct s3_local_qos *qos)
{
	return qos->meta_inflight == 0 &&
	       !qos->meta_hold &&
	       qos->fg_write_inflight == 0 &&
	       qos->cache_read_inflight == 0 &&
	       TAILQ_EMPTY(&qos->cache_reads) &&
	       qos->cache_write_inflight < S3_LOCAL_QOS_CACHE_WRITE_MAX;
}

/* Caller holds the lock. Issues every waiter that the current inflight
 * counts allow, and drops the lock while running issue callbacks so a
 * completion that arrives inline can re-enter. */
static void
qos_drain_locked(struct s3_local_qos *qos)
{
	struct qos_waiter *w;

	while (qos_can_issue_read(qos) &&
	       (w = TAILQ_FIRST(&qos->cache_reads)) != NULL) {
		TAILQ_REMOVE(&qos->cache_reads, w, link);
		qos->cache_read_inflight++;
		pthread_mutex_unlock(&qos->lock);
		if (!qos_issue(qos, w, true)) {
			pthread_mutex_lock(&qos->lock);
			break;
		}
		pthread_mutex_lock(&qos->lock);
	}

	while (qos_can_issue_write(qos) &&
	       (w = TAILQ_FIRST(&qos->cache_writes)) != NULL) {
		TAILQ_REMOVE(&qos->cache_writes, w, link);
		qos->cache_write_inflight++;
		pthread_mutex_unlock(&qos->lock);
		if (!qos_issue(qos, w, false)) {
			pthread_mutex_lock(&qos->lock);
			break;
		}
		pthread_mutex_lock(&qos->lock);
	}
}

int
s3_local_qos_create(struct s3_local_qos **out)
{
	struct s3_local_qos *qos;

	if (!out) {
		return -EINVAL;
	}
	qos = calloc(1, sizeof(*qos));
	if (!qos) {
		return -ENOMEM;
	}
	if (pthread_mutex_init(&qos->lock, NULL) != 0) {
		free(qos);
		return -ENOMEM;
	}
	TAILQ_INIT(&qos->cache_reads);
	TAILQ_INIT(&qos->cache_writes);
	*out = qos;
	return 0;
}

void
s3_local_qos_destroy(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	assert(qos->meta_inflight == 0);
	assert(qos->fg_write_inflight == 0);
	assert(qos->cache_read_inflight == 0);
	assert(qos->cache_write_inflight == 0);
	assert(TAILQ_EMPTY(&qos->cache_reads));
	assert(TAILQ_EMPTY(&qos->cache_writes));
	pthread_mutex_destroy(&qos->lock);
	free(qos);
}

void
s3_local_qos_meta_begin(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	qos->meta_inflight++;
	pthread_mutex_unlock(&qos->lock);
}

void
s3_local_qos_meta_end(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	assert(qos->meta_inflight > 0);
	qos->meta_inflight--;
	qos_drain_locked(qos);
	pthread_mutex_unlock(&qos->lock);
}

void
s3_local_qos_set_meta_hold(struct s3_local_qos *qos, bool hold)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	qos->meta_hold = hold;
	if (!hold) {
		qos_drain_locked(qos);
	}
	pthread_mutex_unlock(&qos->lock);
}

void
s3_local_qos_fg_write_begin(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	qos->fg_write_inflight++;
	pthread_mutex_unlock(&qos->lock);
}

void
s3_local_qos_fg_write_end(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	assert(qos->fg_write_inflight > 0);
	qos->fg_write_inflight--;
	qos_drain_locked(qos);
	pthread_mutex_unlock(&qos->lock);
}

static bool
qos_try_begin(struct s3_local_qos *qos, bool is_read)
{
	bool ok;

	if (!qos) {
		return true;
	}
	pthread_mutex_lock(&qos->lock);
	ok = is_read ? qos_can_issue_read(qos) : qos_can_issue_write(qos);
	if (ok) {
		if (is_read) {
			qos->cache_read_inflight++;
		} else {
			qos->cache_write_inflight++;
		}
	}
	pthread_mutex_unlock(&qos->lock);
	return ok;
}

static void
qos_queue(struct s3_local_qos *qos, struct spdk_thread *thread,
	  s3_local_qos_issue_cb issue_cb, void *cb_arg, bool is_read)
{
	struct qos_waiter *w;

	assert(qos != NULL);
	assert(issue_cb != NULL);

	w = calloc(1, sizeof(*w));
	if (!w) {
		/* No waiter memory: issue anyway rather than drop a cache I/O
		 * that the caller already accounted for. */
		pthread_mutex_lock(&qos->lock);
		if (is_read) {
			qos->cache_read_inflight++;
		} else {
			qos->cache_write_inflight++;
		}
		pthread_mutex_unlock(&qos->lock);
		issue_cb(cb_arg);
		return;
	}
	w->thread = thread;
	w->issue_cb = issue_cb;
	w->cb_arg = cb_arg;

	pthread_mutex_lock(&qos->lock);
	if (is_read ? qos_can_issue_read(qos) : qos_can_issue_write(qos)) {
		if (is_read) {
			qos->cache_read_inflight++;
		} else {
			qos->cache_write_inflight++;
		}
		pthread_mutex_unlock(&qos->lock);
		free(w);
		issue_cb(cb_arg);
		return;
	}
	if (is_read) {
		TAILQ_INSERT_TAIL(&qos->cache_reads, w, link);
	} else {
		TAILQ_INSERT_TAIL(&qos->cache_writes, w, link);
	}
	pthread_mutex_unlock(&qos->lock);
}

bool
s3_local_qos_cache_read_try_begin(struct s3_local_qos *qos)
{
	return qos_try_begin(qos, true);
}

void
s3_local_qos_cache_read_queue(struct s3_local_qos *qos,
			      struct spdk_thread *thread,
			      s3_local_qos_issue_cb issue_cb, void *cb_arg)
{
	if (!qos) {
		issue_cb(cb_arg);
		return;
	}
	qos_queue(qos, thread, issue_cb, cb_arg, true);
}

void
s3_local_qos_cache_read_complete(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	assert(qos->cache_read_inflight > 0);
	qos->cache_read_inflight--;
	qos_drain_locked(qos);
	pthread_mutex_unlock(&qos->lock);
}

bool
s3_local_qos_cache_write_try_begin(struct s3_local_qos *qos)
{
	return qos_try_begin(qos, false);
}

void
s3_local_qos_cache_write_queue(struct s3_local_qos *qos,
			       struct spdk_thread *thread,
			       s3_local_qos_issue_cb issue_cb, void *cb_arg)
{
	if (!qos) {
		issue_cb(cb_arg);
		return;
	}
	qos_queue(qos, thread, issue_cb, cb_arg, false);
}

void
s3_local_qos_cache_write_complete(struct s3_local_qos *qos)
{
	if (!qos) {
		return;
	}
	pthread_mutex_lock(&qos->lock);
	assert(qos->cache_write_inflight > 0);
	qos->cache_write_inflight--;
	qos_drain_locked(qos);
	pthread_mutex_unlock(&qos->lock);
}
