/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 *   s3_incarnation -- the lvstore generation counter in S3
 *
 *   Design notes live in include/s3lvol/s3_incarnation.h.
 */

#include "spdk/stdinc.h"
#include "spdk/json.h"
#include "spdk/log.h"
#include "spdk/string.h"
#include "spdk/util.h"
#include "spdk/uuid.h"

#include "s3lvol/s3_incarnation.h"

/* Same layout rule as the other metadata objects: the prefix is the lvstore
 * name. */
#define INCARNATION_KEY_FMT     "%s/meta/incarnation"
#define INCARNATION_KEY_MAX     256

struct incarnation_ctx {
	struct s3_client           *client;
	char                        key[INCARNATION_KEY_MAX];

	/* Both buffers have to outlive the submitting call, so neither can be a
	 * local in the function that starts the request. */
	char                       *buf;
	char                       *doc;
	struct iovec                iov;

	struct s3_incarnation_info  info;

	s3_incarnation_get_cb       get_cb;
	s3_incarnation_cb           put_cb;
	void                       *cb_arg;
};

static int
incarnation_key(const char *lvs_name, char *out, size_t out_len)
{
	int rc;

	if (!lvs_name || lvs_name[0] == '\0' || !out) {
		return -EINVAL;
	}

	rc = snprintf(out, out_len, INCARNATION_KEY_FMT, lvs_name);
	return rc < 0 || (size_t)rc >= out_len ? -ENAMETOOLONG : 0;
}

/* Restrict the host name to an obviously safe set rather than escaping it.
 * Same reasoning as the owner marker's: it is the only field that comes from
 * the OS instead of from us, and a mangled hostname in a diagnostic field costs
 * nothing next to a document that no longer parses. */
static void
sanitise_ident(const char *in, char *out, size_t out_len)
{
	size_t i;

	if (out_len == 0) {
		return;
	}

	for (i = 0; i + 1 < out_len && in && in[i] != '\0'; i++) {
		unsigned char c = (unsigned char)in[i];

		if (isalnum(c) || c == '.' || c == '-' || c == '_') {
			out[i] = (char)c;
		} else {
			out[i] = '_';
		}
	}
	out[i] = '\0';
}

static int
incarnation_encode(const struct s3_incarnation_info *info, char **out_doc)
{
	char uuid_str[SPDK_UUID_STRING_LEN];
	char takeover[160] = "";
	char chain_end[48] = "";
	char *doc;
	int len;

	spdk_uuid_fmt_lower(uuid_str, sizeof(uuid_str), &info->lvs_uuid);

	if (info->has_takeover) {
		if (info->has_takeover_s3_lsn) {
			snprintf(chain_end, sizeof(chain_end),
				 ",\"takeover_s3_lsn\":%" PRIu64,
				 info->takeover_s3_lsn);
		}
		snprintf(takeover, sizeof(takeover),
			 ",\"takeover_ckpt_gen\":%" PRIu64
			 ",\"takeover_ckpt_lsn\":%" PRIu64 "%s",
			 info->takeover_ckpt_gen, info->takeover_ckpt_lsn,
			 chain_end);
	}

	doc = calloc(1, S3_INCARNATION_DOC_MAX);
	if (!doc) {
		return -ENOMEM;
	}

	len = snprintf(doc, S3_INCARNATION_DOC_MAX,
		       "{\"incarnation\":%" PRIu64 ",\"lvs_uuid\":\"%s\","
		       "\"node_id\":\"%s\",\"written_ts\":%" PRIu64 "%s}",
		       info->incarnation, uuid_str, info->node_id,
		       info->written_ts, takeover);
	if (len < 0 || len >= S3_INCARNATION_DOC_MAX) {
		free(doc);
		return -ENAMETOOLONG;
	}

	*out_doc = doc;
	return len;
}

/* Absent optional numbers are left at this; no real LSN or gen gets there. */
#define INCARNATION_ABSENT      UINT64_MAX

struct incarnation_decoded {
	uint64_t  incarnation;
	char     *lvs_uuid;
	char     *node_id;
	uint64_t  written_ts;
	uint64_t  takeover_ckpt_gen;
	uint64_t  takeover_ckpt_lsn;
	uint64_t  takeover_s3_lsn;
};

/* incarnation is the only required field: it is the only one every reader
 * decides on. The rest are optional because an older writer did not write
 * them, and the decode is relaxed because a newer writer may add more. */
static const struct spdk_json_object_decoder incarnation_decoders[] = {
	{
		"incarnation", offsetof(struct incarnation_decoded, incarnation),
		spdk_json_decode_uint64, false
	},
	{
		"lvs_uuid", offsetof(struct incarnation_decoded, lvs_uuid),
		spdk_json_decode_string, true
	},
	{
		"node_id", offsetof(struct incarnation_decoded, node_id),
		spdk_json_decode_string, true
	},
	{
		"written_ts", offsetof(struct incarnation_decoded, written_ts),
		spdk_json_decode_uint64, true
	},
	{
		"takeover_ckpt_gen",
		offsetof(struct incarnation_decoded, takeover_ckpt_gen),
		spdk_json_decode_uint64, true
	},
	{
		"takeover_ckpt_lsn",
		offsetof(struct incarnation_decoded, takeover_ckpt_lsn),
		spdk_json_decode_uint64, true
	},
	{
		"takeover_s3_lsn",
		offsetof(struct incarnation_decoded, takeover_s3_lsn),
		spdk_json_decode_uint64, true
	},
};

static int
incarnation_decode(const char *buf, size_t len,
		   struct s3_incarnation_info *out)
{
	struct incarnation_decoded dec = {
		.takeover_ckpt_gen = INCARNATION_ABSENT,
		.takeover_ckpt_lsn = INCARNATION_ABSENT,
		.takeover_s3_lsn   = INCARNATION_ABSENT,
	};
	struct spdk_json_val *values = NULL;
	char *copy;
	ssize_t nvals;
	int rc = -EINVAL;

	memset(out, 0, sizeof(*out));

	/* spdk_json_parse rewrites the buffer in place (it unescapes strings),
	 * so it must not see the caller's. */
	copy = malloc(len + 1);
	if (!copy) {
		return -ENOMEM;
	}
	memcpy(copy, buf, len);
	copy[len] = '\0';

	nvals = spdk_json_parse(copy, len, NULL, 0, NULL,
				SPDK_JSON_PARSE_FLAG_DECODE_IN_PLACE);
	if (nvals <= 0) {
		goto out;
	}

	values = calloc((size_t)nvals, sizeof(*values));
	if (!values) {
		rc = -ENOMEM;
		goto out;
	}

	nvals = spdk_json_parse(copy, len, values, (size_t)nvals, NULL,
				SPDK_JSON_PARSE_FLAG_DECODE_IN_PLACE);
	if (nvals <= 0) {
		goto out;
	}

	if (spdk_json_decode_object_relaxed(values, incarnation_decoders,
					    SPDK_COUNTOF(incarnation_decoders),
					    &dec) != 0) {
		goto out;
	}
	if (dec.incarnation == 0) {
		/* 0 is "none" to every caller, so a document saying 0 is a
		 * document that cannot be acted on. */
		goto out;
	}
	/* The baseline is all or nothing: half of one cannot be checked
	 * against, and guessing the other half would let adopt through on a
	 * comparison that was never made. */
	if ((dec.takeover_ckpt_gen == INCARNATION_ABSENT) !=
	    (dec.takeover_ckpt_lsn == INCARNATION_ABSENT)) {
		goto out;
	}
	if (dec.takeover_s3_lsn != INCARNATION_ABSENT &&
	    dec.takeover_ckpt_gen == INCARNATION_ABSENT) {
		goto out;
	}

	out->incarnation = dec.incarnation;
	out->written_ts  = dec.written_ts;
	if (dec.lvs_uuid && spdk_uuid_parse(&out->lvs_uuid, dec.lvs_uuid) != 0) {
		/* The uuid feeds an identity check; a value that does not
		 * parse must not silently turn that check off. */
		goto out;
	}
	if (dec.node_id) {
		snprintf(out->node_id, sizeof(out->node_id), "%s", dec.node_id);
	}
	if (dec.takeover_ckpt_gen != INCARNATION_ABSENT) {
		out->has_takeover      = true;
		out->takeover_ckpt_gen = dec.takeover_ckpt_gen;
		out->takeover_ckpt_lsn = dec.takeover_ckpt_lsn;
	}
	if (dec.takeover_s3_lsn != INCARNATION_ABSENT) {
		out->has_takeover_s3_lsn = true;
		out->takeover_s3_lsn     = dec.takeover_s3_lsn;
	}
	rc = 0;

out:
	if (rc != 0) {
		memset(out, 0, sizeof(*out));
	}
	free(dec.lvs_uuid);
	free(dec.node_id);
	free(values);
	free(copy);
	return rc;
}

/* ==========================================================================
 * get
 * ========================================================================== */

static void
incarnation_get_finish(struct incarnation_ctx *ctx, int status)
{
	s3_incarnation_get_cb cb_fn = ctx->get_cb;
	void *cb_arg = ctx->cb_arg;
	struct s3_incarnation_info info = ctx->info;

	free(ctx->buf);
	free(ctx->doc);
	free(ctx);

	if (cb_fn) {
		cb_fn(cb_arg, status == 0 ? &info : NULL, status);
	}
}

static void
incarnation_read_done(void *cb_arg, uint64_t bytes_read, int status)
{
	struct incarnation_ctx *ctx = cb_arg;

	if (status == -ENOENT) {
		/* No object. The caller decides what that means -- for an
		 * lvstore created before this existed it is normal. */
		incarnation_get_finish(ctx, -ENOENT);
		return;
	}
	if (status != 0) {
		SPDK_ERRLOG("Failed to read '%s': %s\n", ctx->key,
			    spdk_strerror(-status));
		incarnation_get_finish(ctx, status);
		return;
	}
	if (bytes_read == 0 || bytes_read > S3_INCARNATION_DOC_MAX) {
		SPDK_ERRLOG("'%s' has an implausible size %" PRIu64 "\n",
			    ctx->key, bytes_read);
		incarnation_get_finish(ctx, -EIO);
		return;
	}
	if (incarnation_decode(ctx->buf, bytes_read, &ctx->info) != 0) {
		SPDK_ERRLOG("'%s' exists but cannot be parsed. It says which "
			    "disk may serve this lvstore, so this is reported as "
			    "an error rather than as 'no generation': treating it "
			    "as absent would let a superseded disk through\n",
			    ctx->key);
		incarnation_get_finish(ctx, -EIO);
		return;
	}

	incarnation_get_finish(ctx, 0);
}

static struct incarnation_ctx *
incarnation_ctx_alloc(struct s3_client *client, const char *lvs_name)
{
	struct incarnation_ctx *ctx;

	ctx = calloc(1, sizeof(*ctx));
	if (!ctx) {
		return NULL;
	}
	ctx->client = client;

	if (incarnation_key(lvs_name, ctx->key, sizeof(ctx->key)) != 0) {
		free(ctx);
		return NULL;
	}

	return ctx;
}

void
s3_incarnation_get(struct s3_client *client, const char *lvs_name,
		   s3_incarnation_get_cb cb_fn, void *cb_arg)
{
	struct incarnation_ctx *ctx;
	int rc;

	assert(cb_fn != NULL);

	if (!client || !lvs_name || lvs_name[0] == '\0') {
		cb_fn(cb_arg, NULL, -EINVAL);
		return;
	}

	ctx = incarnation_ctx_alloc(client, lvs_name);
	if (!ctx) {
		cb_fn(cb_arg, NULL, -ENOMEM);
		return;
	}
	ctx->buf = calloc(1, S3_INCARNATION_DOC_MAX);
	if (!ctx->buf) {
		free(ctx);
		cb_fn(cb_arg, NULL, -ENOMEM);
		return;
	}
	ctx->get_cb = cb_fn;
	ctx->cb_arg = cb_arg;

	/* A fixed-length range read rather than HEAD-then-GET: S3 truncates a
	 * range that runs past the end of the object instead of failing, so one
	 * round trip answers both "does it exist" and "what does it say". */
	rc = s3_get_range(ctx->client, ctx->key, 0, S3_INCARNATION_DOC_MAX,
			  ctx->buf, incarnation_read_done, ctx);
	if (rc != 0) {
		SPDK_ERRLOG("Failed to submit the read of '%s': %d\n",
			    ctx->key, rc);
		incarnation_get_finish(ctx, rc);
	}
}

/* ==========================================================================
 * put
 * ========================================================================== */

static void
incarnation_put_finish(struct incarnation_ctx *ctx, int status)
{
	s3_incarnation_cb cb_fn = ctx->put_cb;
	void *cb_arg = ctx->cb_arg;

	free(ctx->buf);
	free(ctx->doc);
	free(ctx);

	if (cb_fn) {
		cb_fn(cb_arg, status);
	}
}

static void
incarnation_put_done(void *cb_arg, int status)
{
	struct incarnation_ctx *ctx = cb_arg;

	if (status != 0) {
		SPDK_ERRLOG("Failed to publish '%s': %s\n", ctx->key,
			    spdk_strerror(-status));
	} else {
		SPDK_NOTICELOG("'%s' now reads %" PRIu64 "; any disk carrying an "
			       "earlier generation is retired\n", ctx->key,
			       ctx->info.incarnation);
	}

	incarnation_put_finish(ctx, status);
}

void
s3_incarnation_put_info(struct s3_client *client, const char *lvs_name,
			const struct s3_incarnation_info *info,
			s3_incarnation_cb cb_fn, void *cb_arg)
{
	struct incarnation_ctx *ctx;
	char host[S3_INCARNATION_NODE_MAX] = {0};
	int len, rc;

	if (!client || !lvs_name || lvs_name[0] == '\0' || !info ||
	    info->incarnation == 0 ||
	    (info->has_takeover_s3_lsn && !info->has_takeover)) {
		if (cb_fn) {
			cb_fn(cb_arg, -EINVAL);
		}
		return;
	}

	ctx = incarnation_ctx_alloc(client, lvs_name);
	if (!ctx) {
		if (cb_fn) {
			cb_fn(cb_arg, -ENOMEM);
		}
		return;
	}
	ctx->put_cb = cb_fn;
	ctx->cb_arg = cb_arg;

	ctx->info = *info;
	ctx->info.written_ts = (uint64_t)time(NULL);
	if (gethostname(host, sizeof(host) - 1) != 0) {
		snprintf(host, sizeof(host), "unknown");
	}
	sanitise_ident(host, ctx->info.node_id, sizeof(ctx->info.node_id));

	len = incarnation_encode(&ctx->info, &ctx->doc);
	if (len < 0) {
		incarnation_put_finish(ctx, len);
		return;
	}
	ctx->iov.iov_base = ctx->doc;
	ctx->iov.iov_len  = (size_t)len;

	/* if_none_match stays false: this key is *meant* to be overwritten, and
	 * COS ignores the header anyway (see s3_put). */
	rc = s3_put(ctx->client, ctx->key, &ctx->iov, 1, false,
		    incarnation_put_done, ctx);
	if (rc != 0) {
		SPDK_ERRLOG("Failed to submit the write of '%s': %d\n",
			    ctx->key, rc);
		incarnation_put_finish(ctx, rc);
	}
}
