/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   Shared-disk QoS ordering: WAL/journal, then cache reads, then cache writes.
 *
 *   Usage:
 *     ./s3_local_qos_test
 */

#include "spdk/stdinc.h"
#include "spdk/env.h"
#include "spdk/log.h"
#include "spdk/thread.h"

#include "s3lvol/s3_local_qos.h"

static int g_pass;
static int g_fail;
static int g_seq;
static int g_read_at;
static int g_write_at;
static int g_write2_at;

static void
check_true(const char *what, bool ok)
{
	if (ok) {
		printf("  [PASS] %s\n", what);
		g_pass++;
	} else {
		printf("  [FAIL] %s\n", what);
		g_fail++;
	}
}

static void
issue_read(void *arg)
{
	(void)arg;
	g_read_at = ++g_seq;
}

static void
issue_write(void *arg)
{
	(void)arg;
	if (g_write_at == 0) {
		g_write_at = ++g_seq;
	} else {
		g_write2_at = ++g_seq;
	}
}

int
main(void)
{
	struct spdk_env_opts opts;
	struct spdk_thread *thread;
	struct s3_local_qos *qos = NULL;
	int rc;

	opts.opts_size = sizeof(opts);
	spdk_env_opts_init(&opts);
	opts.name = "s3_local_qos_test";
	opts.no_huge = true;
	opts.mem_size = 64;
	if (spdk_env_init(&opts) < 0) {
		fprintf(stderr, "spdk_env_init failed\n");
		return 1;
	}
	if (spdk_thread_lib_init(NULL, 0) != 0) {
		fprintf(stderr, "spdk_thread_lib_init failed\n");
		return 1;
	}
	thread = spdk_thread_create("qos", NULL);
	spdk_set_thread(thread);

	rc = s3_local_qos_create(&qos);
	check_true("qos create", rc == 0 && qos != NULL);

	printf("\n[1] cache write waits for meta\n");
	s3_local_qos_meta_begin(qos);
	check_true("write does not start while meta is in flight",
		   !s3_local_qos_cache_write_try_begin(qos));
	s3_local_qos_cache_write_queue(qos, thread, issue_write, NULL);
	check_true("queued write has not issued", g_write_at == 0);
	s3_local_qos_meta_end(qos);
	check_true("write issues after meta completes", g_write_at == 1);
	s3_local_qos_cache_write_complete(qos);

	printf("\n[2] cache read waits for meta, write waits for read\n");
	g_seq = 0;
	g_read_at = 0;
	g_write_at = 0;
	s3_local_qos_meta_begin(qos);
	check_true("read does not start while meta is in flight",
		   !s3_local_qos_cache_read_try_begin(qos));
	s3_local_qos_cache_read_queue(qos, thread, issue_read, NULL);
	s3_local_qos_cache_write_queue(qos, thread, issue_write, NULL);
	s3_local_qos_meta_end(qos);
	check_true("read issues before write", g_read_at == 1 && g_write_at == 0);
	s3_local_qos_cache_read_complete(qos);
	check_true("write issues after read completes", g_write_at == 2);
	s3_local_qos_cache_write_complete(qos);

	printf("\n[3] WAL hold keeps cache writes queued across commit gaps\n");
	g_seq = 0;
	g_read_at = 0;
	g_write_at = 0;
	g_write2_at = 0;
	s3_local_qos_set_meta_hold(qos, true);
	check_true("write does not start while WAL still has work",
		   !s3_local_qos_cache_write_try_begin(qos));
	s3_local_qos_cache_write_queue(qos, thread, issue_write, NULL);
	check_true("held write has not issued", g_write_at == 0);
	check_true("read does not start while WAL still has work",
		   !s3_local_qos_cache_read_try_begin(qos));
	s3_local_qos_cache_read_queue(qos, thread, issue_read, NULL);
	check_true("held read has not issued", g_read_at == 0);
	s3_local_qos_set_meta_hold(qos, false);
	check_true("read issues before write after WAL hold drops",
		   g_read_at == 1 && g_write_at == 0);
	s3_local_qos_cache_read_complete(qos);
	check_true("write issues after the held read completes", g_write_at == 2);
	s3_local_qos_cache_write_complete(qos);

	printf("\n[4] host write inside bs_dev keeps cache writes queued\n");
	g_seq = 0;
	g_write_at = 0;
	s3_local_qos_fg_write_begin(qos);
	check_true("write does not start while a host write is in bs_dev",
		   !s3_local_qos_cache_write_try_begin(qos));
	s3_local_qos_cache_write_queue(qos, thread, issue_write, NULL);
	check_true("queued write has not issued", g_write_at == 0);
	s3_local_qos_fg_write_end(qos);
	check_true("write issues after the host write leaves bs_dev",
		   g_write_at == 1);
	s3_local_qos_cache_write_complete(qos);

	printf("\n[5] idle disk admits a cache read immediately\n");
	check_true("read try_begin succeeds when idle",
		   s3_local_qos_cache_read_try_begin(qos));
	s3_local_qos_cache_read_complete(qos);

	printf("\n[6] at most two cache writes run at once\n");
	g_seq = 0;
	g_write_at = 0;
	g_write2_at = 0;
	check_true("first cache write starts",
		   s3_local_qos_cache_write_try_begin(qos));
	check_true("second cache write starts",
		   s3_local_qos_cache_write_try_begin(qos));
	check_true("third cache write stays queued",
		   !s3_local_qos_cache_write_try_begin(qos));
	s3_local_qos_cache_write_queue(qos, thread, issue_write, NULL);
	check_true("third write has not issued", g_write_at == 0);
	s3_local_qos_cache_write_complete(qos);
	check_true("third write issues after one slot frees", g_write_at == 1);
	s3_local_qos_cache_write_complete(qos);
	s3_local_qos_cache_write_complete(qos);

	s3_local_qos_destroy(qos);
	spdk_thread_exit(thread);
	while (!spdk_thread_is_exited(thread)) {
		spdk_thread_poll(thread, 0, 0);
	}
	spdk_thread_destroy(thread);
	spdk_thread_lib_fini();
	spdk_env_fini();

	printf("\n%d passed, %d failed\n", g_pass, g_fail);
	return g_fail ? 1 : 0;
}
