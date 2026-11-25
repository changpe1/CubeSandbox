/* Copyright (c) 2026 Tencent Inc.
 * SPDX-License-Identifier: Apache-2.0 */
/*
 * ListObjectsV2 response parsing and query-string encoding. No S3, no SPDK --
 * what breaks here is the string arithmetic.
 *
 * Why each group matters:
 *
 *   [1] Keys. A listing that silently drops one makes the journal segment chain
 *       look like it has a gap, and a replay then stops early -- losing exactly
 *       the mappings the chain existed to carry.
 *   [2] Truncation. A page that claims to be truncated but hands back no
 *       continuation token cannot be followed; treating it as the last page
 *       would drop the rest of the listing without any error.
 *   [3] Escaping. A key that comes back decoded differently from what was
 *       stored sends the next GET or DELETE at the wrong object.
 *   [4] Errors. <Error> arriving with HTTP 200 is normal for S3; so is being
 *       handed somebody else's XML.
 *   [5] Query encoding. The signer decodes the query and re-encodes it
 *       canonically, so an unencoded value does not merely look wrong, it
 *       signs differently and the request is rejected with 403.
 */

#include "s3_list_xml.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int g_pass, g_fail;

static void
check_true(const char *what, bool ok)
{
	if (ok) {
		g_pass++;
		printf("\t[PASS] %s\n", what);
	} else {
		g_fail++;
		printf("\t[FAIL] %s\n", what);
	}
}

static void
check_int(const char *what, int got, int want)
{
	if (got == want) {
		g_pass++;
		printf("\t[PASS] %s (got %d, want %d)\n", what, got, want);
	} else {
		g_fail++;
		printf("\t[FAIL] %s (got %d, want %d)\n", what, got, want);
	}
}

static void
check_str(const char *what, const char *got, const char *want)
{
	if (got && strcmp(got, want) == 0) {
		g_pass++;
		printf("\t[PASS] %s (\"%s\")\n", what, got);
	} else {
		g_fail++;
		printf("\t[FAIL] %s (got \"%s\", want \"%s\")\n", what,
		       got ? got : "(null)", want);
	}
}

static int
parse(const char *xml, struct s3_list_page *page)
{
	return s3_list_xml_parse(xml, strlen(xml), page);
}

int
main(void)
{
	struct s3_list_page page;
	char buf[512];
	size_t used;
	int rc;

	printf("[1] keys\n");
	rc = parse("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
		   "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
		   "<Name>b</Name><Prefix>lvs/meta/journal/</Prefix>"
		   "<KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys>"
		   "<IsTruncated>false</IsTruncated>"
		   "<Contents><Key>lvs/meta/journal/0000000000000001-0000000000000010</Key>"
		   "<Size>128</Size></Contents>"
		   "<Contents><Key>lvs/meta/journal/0000000000000011-0000000000000020</Key>"
		   "<Size>128</Size></Contents>"
		   "</ListBucketResult>", &page);
	check_int("two keys parse", rc, 0);
	check_int("key count", (int)page.n_keys, 2);
	check_str("first key", page.keys[0],
		  "lvs/meta/journal/0000000000000001-0000000000000010");
	check_str("second key", page.keys[1],
		  "lvs/meta/journal/0000000000000011-0000000000000020");
	check_true("not truncated", !page.truncated);
	check_true("no token", page.next_token == NULL);
	s3_list_page_free(&page);

	rc = parse("<ListBucketResult><KeyCount>0</KeyCount>"
		   "<IsTruncated>false</IsTruncated></ListBucketResult>", &page);
	check_int("empty listing parses", rc, 0);
	check_int("no keys", (int)page.n_keys, 0);
	s3_list_page_free(&page);

	/* <CommonPrefixes> uses <Prefix>, never <Key>, so a delimiter listing
	 * must not contribute phantom keys. */
	rc = parse("<ListBucketResult><IsTruncated>false</IsTruncated>"
		   "<CommonPrefixes><Prefix>lvs/data/</Prefix></CommonPrefixes>"
		   "</ListBucketResult>", &page);
	check_int("common prefixes parse", rc, 0);
	check_int("common prefixes yield no keys", (int)page.n_keys, 0);
	s3_list_page_free(&page);

	printf("[2] truncation and the continuation token\n");
	rc = parse("<ListBucketResult><IsTruncated>true</IsTruncated>"
		   "<NextContinuationToken>1ueGcx0</NextContinuationToken>"
		   "<Contents><Key>a</Key></Contents></ListBucketResult>", &page);
	check_int("truncated page parses", rc, 0);
	check_true("marked truncated", page.truncated);
	check_str("token", page.next_token, "1ueGcx0");
	s3_list_page_free(&page);

	rc = parse("<ListBucketResult><IsTruncated>true</IsTruncated>"
		   "<Contents><Key>a</Key></Contents></ListBucketResult>", &page);
	check_int("truncated without a token is rejected", rc, -EILSEQ);

	rc = parse("<ListBucketResult><IsTruncated>true</IsTruncated>"
		   "<NextContinuationToken></NextContinuationToken>"
		   "</ListBucketResult>", &page);
	check_int("truncated with an empty token is rejected", rc, -EILSEQ);

	printf("[3] XML escaping in keys\n");
	rc = parse("<ListBucketResult><IsTruncated>false</IsTruncated>"
		   "<Contents><Key>a&amp;b&lt;c&gt;d&quot;e&apos;f</Key></Contents>"
		   "</ListBucketResult>", &page);
	check_int("predefined entities parse", rc, 0);
	check_str("entities decoded", page.keys[0], "a&b<c>d\"e'f");
	s3_list_page_free(&page);

	rc = parse("<ListBucketResult><IsTruncated>false</IsTruncated>"
		   "<Contents><Key>a&#45;b&#x2D;c</Key></Contents>"
		   "</ListBucketResult>", &page);
	check_int("numeric references parse", rc, 0);
	check_str("numeric references decoded", page.keys[0], "a-b-c");
	s3_list_page_free(&page);

	/* An entity this code cannot decode has to fail rather than be passed
	 * through: a key that differs from the stored one by a single byte
	 * targets a different object. */
	rc = parse("<ListBucketResult><IsTruncated>false</IsTruncated>"
		   "<Contents><Key>a&nbsp;b</Key></Contents>"
		   "</ListBucketResult>", &page);
	check_int("unknown entity is rejected", rc, -EILSEQ);

	rc = parse("<ListBucketResult><IsTruncated>false</IsTruncated>"
		   "<Contents><Key>a&#xD800;b</Key></Contents>"
		   "</ListBucketResult>", &page);
	check_int("non-ASCII reference is rejected", rc, -EILSEQ);

	printf("[4] error and foreign bodies\n");
	rc = parse("<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code>"
		   "</Error>", &page);
	check_int("<Error> body", rc, -EIO);

	rc = parse("<CopyObjectResult><ETag>\"x\"</ETag></CopyObjectResult>",
		   &page);
	check_int("some other document", rc, -EIO);

	rc = s3_list_xml_parse("", 0, &page);
	check_int("empty body", rc, -EIO);

	/* A key whose closing tag never arrived: the body was cut, so the key is
	 * incomplete and must not be used. */
	rc = parse("<ListBucketResult><Contents><Key>lvs/meta/journal/0000",
		   &page);
	check_int("unterminated key", rc, -EILSEQ);

	printf("[5] query-string encoding\n");
	used = 0;
	buf[0] = '\0';
	used = s3_list_query_append(buf, sizeof(buf), used,
				    "lvs-1/meta/journal/");
	check_true("prefix encoded", used != SIZE_MAX);
	check_str("slashes are percent-encoded", buf,
		  "lvs-1%2Fmeta%2Fjournal%2F");

	used = s3_list_query_append(buf, sizeof(buf), 0, "a~b_c.d-e09");
	check_str("unreserved characters pass through", buf, "a~b_c.d-e09");
	check_int("unreserved length", (int)used, 11);

	/* Continuation tokens are base64 and routinely contain '+', '/' and
	 * '='. Sending them raw is the classic 403. */
	used = s3_list_query_append(buf, sizeof(buf), 0, "1ueG+x0/A==");
	check_str("base64 token encoded", buf, "1ueG%2Bx0%2FA%3D%3D");

	used = s3_list_query_append(buf, 8, 0, "abcdefghij");
	check_true("overflow reported", used == SIZE_MAX);

	used = s3_list_query_append(buf, 4, 0, "ab");
	check_true("exact fit with a terminator", used == 2);

	printf("\n%d passed, %d failed\n", g_pass, g_fail);
	return g_fail == 0 ? 0 : 1;
}
