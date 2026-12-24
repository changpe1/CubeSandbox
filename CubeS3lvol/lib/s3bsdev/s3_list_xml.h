/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 * ListObjectsV2 response parsing, and the query-string encoding the request
 * needs.
 *
 * Kept out of s3_client_aws.c for the same reason as s3_copy_xml.h: the
 * delimiter and escaping arithmetic can then be tested without CRT, SPDK or a
 * bucket.
 *
 * === What is parsed, and what deliberately is not ===
 *
 * Only three things matter to the callers: every <Key>, <IsTruncated>, and
 * <NextContinuationToken>. A full XML parser would be the honest tool, but the
 * document shape is fixed by the S3 API and none of these elements nest, so a
 * scan for the opening and closing tag of each is exact. <Key> only appears
 * inside <Contents> in a ListObjectsV2 result (<CommonPrefixes> uses <Prefix>),
 * so collecting every <Key> is collecting every object.
 *
 * Values are XML-escaped on the wire. The five predefined entities and numeric
 * character references are decoded; anything else is rejected rather than passed
 * through, because a key that comes back different from what was stored would
 * make a later GET or DELETE target the wrong object.
 */

#ifndef S3_LIST_XML_H
#define S3_LIST_XML_H

#include <errno.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Ceiling on one page of XML. 1000 keys of up to 1024 bytes plus per-object
 * metadata stays well under this; reaching it means the reply is not what was
 * asked for. */
#define S3_LIST_XML_MAX (8u * 1024 * 1024)

struct s3_list_page {
	char      **keys;
	uint32_t    n_keys;
	bool        truncated;
	char       *next_token;   /* NULL unless truncated */
};

static inline void
s3_list_page_free(struct s3_list_page *page)
{
	uint32_t i;

	if (!page) {
		return;
	}
	for (i = 0; i < page->n_keys; i++) {
		free(page->keys[i]);
	}
	free(page->keys);
	free(page->next_token);
	memset(page, 0, sizeof(*page));
}

/* Find "<name>" at or after \c from. Returns the offset just past the tag, or
 * SIZE_MAX. Only the exact form without attributes is accepted, which is the
 * only form S3 emits for these elements. */
static inline size_t
s3_list_xml_find_open(const char *xml, size_t len, size_t from, const char *name)
{
	size_t nlen = strlen(name);
	size_t i;

	for (i = from; i + nlen + 2 <= len; i++) {
		if (xml[i] == '<' && memcmp(xml + i + 1, name, nlen) == 0 &&
		    xml[i + 1 + nlen] == '>') {
			return i + nlen + 2;
		}
	}
	return SIZE_MAX;
}

static inline size_t
s3_list_xml_find_close(const char *xml, size_t len, size_t from, const char *name)
{
	size_t nlen = strlen(name);
	size_t i;

	for (i = from; i + nlen + 3 <= len; i++) {
		if (xml[i] == '<' && xml[i + 1] == '/' &&
		    memcmp(xml + i + 2, name, nlen) == 0 &&
		    xml[i + 2 + nlen] == '>') {
			return i;
		}
	}
	return SIZE_MAX;
}

/* Decode XML character data into a fresh NUL-terminated string. */
static inline int
s3_list_xml_unescape(const char *src, size_t n, char **out)
{
	static const struct {
		const char *ent;
		char        ch;
	} ents[] = {
		{ "&amp;", '&' }, { "&lt;", '<' }, { "&gt;", '>' },
		{ "&quot;", '"' }, { "&apos;", '\'' },
	};
	char *dst;
	size_t i = 0, o = 0;

	dst = malloc(n + 1);
	if (!dst) {
		return -ENOMEM;
	}

	while (i < n) {
		bool matched = false;
		size_t k;

		if (src[i] != '&') {
			dst[o++] = src[i++];
			continue;
		}
		for (k = 0; k < sizeof(ents) / sizeof(ents[0]); k++) {
			size_t el = strlen(ents[k].ent);

			if (i + el <= n && memcmp(src + i, ents[k].ent, el) == 0) {
				dst[o++] = ents[k].ch;
				i += el;
				matched = true;
				break;
			}
		}
		if (matched) {
			continue;
		}
		/* &#NN; or &#xNN; -- only ASCII is accepted, since keys this
		 * code writes are ASCII and anything else would need UTF-8
		 * encoding that nothing here does. */
		if (i + 3 < n && src[i + 1] == '#') {
			size_t j = i + 2;
			unsigned long v = 0;
			bool hex = false;
			bool digits = false;

			if (src[j] == 'x' || src[j] == 'X') {
				hex = true;
				j++;
			}
			for (; j < n && src[j] != ';'; j++) {
				char c = src[j];
				int d;

				if (c >= '0' && c <= '9') {
					d = c - '0';
				} else if (hex && c >= 'a' && c <= 'f') {
					d = c - 'a' + 10;
				} else if (hex && c >= 'A' && c <= 'F') {
					d = c - 'A' + 10;
				} else {
					break;
				}
				v = v * (hex ? 16 : 10) + (unsigned long)d;
				digits = true;
				if (v > 0x7f) {
					break;
				}
			}
			if (digits && j < n && src[j] == ';' && v > 0 && v <= 0x7f) {
				dst[o++] = (char)v;
				i = j + 1;
				continue;
			}
		}
		free(dst);
		return -EILSEQ;
	}

	dst[o] = '\0';
	*out = dst;
	return 0;
}

/* Text of the first <name>...</name>, or -ENOENT when absent. */
static inline int
s3_list_xml_get_text(const char *xml, size_t len, const char *name, char **out)
{
	size_t start = s3_list_xml_find_open(xml, len, 0, name);
	size_t end;

	if (start == SIZE_MAX) {
		return -ENOENT;
	}
	end = s3_list_xml_find_close(xml, len, start, name);
	if (end == SIZE_MAX) {
		return -EILSEQ;
	}
	return s3_list_xml_unescape(xml + start, end - start, out);
}

/*
 * Parse one ListObjectsV2 page.
 *
 * Returns 0 and fills \c page (caller frees with s3_list_page_free()), -EIO when
 * the body is an <Error> or not a ListBucketResult at all, -EILSEQ for a
 * malformed one, -ENOMEM.
 *
 * A truncated page without a continuation token is malformed: following it is
 * impossible, and treating it as the last page would silently drop the rest of
 * the listing.
 */
static inline int
s3_list_xml_parse(const char *xml, size_t len, struct s3_list_page *page)
{
	size_t pos = 0;
	uint32_t cap = 0;
	char *trunc = NULL;
	int rc;

	memset(page, 0, sizeof(*page));

	if (!xml || s3_list_xml_find_open(xml, len, 0, "Error") != SIZE_MAX) {
		return -EIO;
	}
	/* The root carries an xmlns attribute, so look for the bare name. */
	{
		static const char root[] = "<ListBucketResult";
		size_t rl = sizeof(root) - 1, i;
		bool found = false;

		for (i = 0; i + rl <= len; i++) {
			if (memcmp(xml + i, root, rl) == 0) {
				found = true;
				break;
			}
		}
		if (!found) {
			return -EIO;
		}
	}

	for (;;) {
		size_t start = s3_list_xml_find_open(xml, len, pos, "Key");
		size_t end;
		char *key;

		if (start == SIZE_MAX) {
			break;
		}
		end = s3_list_xml_find_close(xml, len, start, "Key");
		if (end == SIZE_MAX) {
			rc = -EILSEQ;
			goto fail;
		}
		rc = s3_list_xml_unescape(xml + start, end - start, &key);
		if (rc != 0) {
			goto fail;
		}
		if (page->n_keys == cap) {
			uint32_t ncap = cap ? cap * 2 : 64;
			char **grown = realloc(page->keys, ncap * sizeof(*grown));

			if (!grown) {
				free(key);
				rc = -ENOMEM;
				goto fail;
			}
			page->keys = grown;
			cap = ncap;
		}
		page->keys[page->n_keys++] = key;
		pos = end;
	}

	rc = s3_list_xml_get_text(xml, len, "IsTruncated", &trunc);
	if (rc == 0) {
		page->truncated = strcmp(trunc, "true") == 0;
		free(trunc);
	} else if (rc != -ENOENT) {
		goto fail;
	}

	if (page->truncated) {
		rc = s3_list_xml_get_text(xml, len, "NextContinuationToken",
					  &page->next_token);
		if (rc != 0 || page->next_token[0] == '\0') {
			rc = rc == 0 || rc == -ENOENT ? -EILSEQ : rc;
			goto fail;
		}
	}
	return 0;

fail:
	s3_list_page_free(page);
	return rc;
}

/* Append \c s percent-encoded as a query-string value (RFC 3986 unreserved
 * characters pass through, everything else including '/' is %XX). Returns the
 * new length, or SIZE_MAX if it does not fit. */
static inline size_t
s3_list_query_append(char *buf, size_t cap, size_t used, const char *s)
{
	static const char hex[] = "0123456789ABCDEF";

	for (; *s; s++) {
		unsigned char c = (unsigned char)*s;
		bool plain = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			     (c >= '0' && c <= '9') || c == '-' || c == '_' ||
			     c == '.' || c == '~';

		if (plain) {
			if (used + 1 >= cap) {
				return SIZE_MAX;
			}
			buf[used++] = (char)c;
		} else {
			if (used + 3 >= cap) {
				return SIZE_MAX;
			}
			buf[used++] = '%';
			buf[used++] = hex[c >> 4];
			buf[used++] = hex[c & 0xf];
		}
	}
	buf[used] = '\0';
	return used;
}

#endif /* S3_LIST_XML_H */
