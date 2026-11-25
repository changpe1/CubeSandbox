#!/usr/bin/env python3
# Copyright (c) 2026 Tencent Inc.
# SPDX-License-Identifier: Apache-2.0
#
#  Does every object the chunk map in S3 points at actually exist?
#
#  === Why this exists ===
#
#  The write path used to delete a superseded object as soon as the *local*
#  journal record replacing it was durable. If the node died after that and
#  before S3 learned the new mapping, the checkpoint in the bucket still pointed
#  at objects that were already gone -- and an attach elsewhere then hit a wall
#  of 404s. Measured on one 50-second run: about half the objects the checkpoint
#  referenced were missing.
#
#  That is a silent condition. Nothing in the bucket says it happened; the
#  checkpoint parses, the keys look sane, and the damage only shows up when
#  somebody tries to read. So it needs a tool that goes and looks.
#
#  This reads `<prefix>/meta/checkpoint`, parses the mappings out of it, replays
#  the shipped journal segments under `<prefix>/meta/journal/` on top (so the
#  answer reflects the newest state S3 can describe, not just the last
#  snapshot), and HEADs every referenced object.
#
#  Exit status is 0 only when nothing is missing, so it can be asserted on
#  directly from a test script.
#
#  === Usage ===
#
#    export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
#    test/tools/s3_ckpt_audit.py -e cos.ap-nanjing.myqcloud.com \
#                                -b my-bucket -r ap-nanjing -p rcvs
#    test/tools/s3_ckpt_audit.py ... --quiet      # just the verdict
#
#  -p takes the lvstore name, i.e. the key prefix without a trailing slash.

import argparse
import os
import struct
import sys
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from s3_prefix_rm import Client  # noqa: E402  (same directory, by design)

# struct s3_ckpt_header, include/s3lvol/s3_checkpoint.h. Packed, little-endian,
# 64 bytes: magic, version, chunk_size, lvs_uuid[16], checkpoint_lsn, gen,
# num_entries, entries_crc, crc.
CKPT_HDR = "<QII16sQQQII"
CKPT_HDR_LEN = 64
CKPT_MAGIC = 0x53334C56434B5054

# struct s3_ckpt_entry, 40 bytes: chunk_index, uuid[16], valid_bytes, flags, gen.
CKPT_ENTRY = "<Q16sIIQ"
CKPT_ENTRY_LEN = 40

# struct s3_jseg_header, include/s3lvol/s3_jship.h. Packed, 64 bytes: magic,
# version, num_records, lvs_uuid[16], first_lsn, last_lsn, records_crc, crc,
# reserved[8]. Note the uuid comes *before* the LSN range.
JSEG_HDR = "<QII16sQQII8x"
JSEG_HDR_LEN = 64
JSEG_MAGIC = 0x53334C564A534547

# struct s3_journal_record, include/s3lvol/s3_journal.h. Packed, 64 bytes:
# lsn, op, valid_bytes, chunk_index, gen, uuid[16], flags, crc, pad[8]. The
# first 48 bytes carry everything needed here.
JREC = "<QIIQQ16s"
JREC_PARSE_LEN = 48
JREC_LEN = 64

# enum s3_journal_op. CHECKPOINT (3) changes no mapping and is ignored.
JOP_CHUNK_UPDATE = 1
JOP_CHUNK_REMOVE = 2


def uuid_str(raw):
    """Format a struct spdk_uuid the way the target names its objects.

    spdk_uuid is a 16-byte big-endian RFC 4122 layout, and
    spdk_uuid_fmt_lower() prints it in the canonical grouping.
    """
    h = raw.hex()
    return "%s-%s-%s-%s-%s" % (h[0:8], h[8:12], h[12:16], h[16:20], h[20:32])


def parse_checkpoint(body):
    if len(body) < CKPT_HDR_LEN:
        raise RuntimeError("checkpoint is %d bytes, too short for a header"
                           % len(body))
    (magic, version, chunk_size, lvs_uuid, lsn, gen, num_entries,
     _ecrc, _crc) = struct.unpack(CKPT_HDR, body[:CKPT_HDR_LEN])
    if magic != CKPT_MAGIC:
        raise RuntimeError("checkpoint magic is 0x%016x, not 0x%016x"
                           % (magic, CKPT_MAGIC))

    want = CKPT_HDR_LEN + num_entries * CKPT_ENTRY_LEN
    if len(body) < want:
        raise RuntimeError("checkpoint claims %d entries (%d bytes) but is %d"
                           % (num_entries, want, len(body)))

    mapping = {}
    off = CKPT_HDR_LEN
    for _ in range(num_entries):
        idx, raw, _valid, _flags, _gen = struct.unpack(
            CKPT_ENTRY, body[off:off + CKPT_ENTRY_LEN])
        mapping[idx] = uuid_str(raw)
        off += CKPT_ENTRY_LEN
    return mapping, lvs_uuid, lsn, gen, chunk_size, version


def segment_range(key):
    """The LSN range a segment key encodes, or None if it is not one.

    Keys are `<prefix>/meta/journal/%016llx-%016llx`, so the range is readable
    without fetching the object -- which is what makes the chain checkable by a
    LIST alone.
    """
    name = key.rsplit("/", 1)[-1]
    parts = name.split("-")
    if len(parts) != 2:
        return None
    try:
        return int(parts[0], 16), int(parts[1], 16)
    except ValueError:
        return None


ZERO_UUID = b"\x00" * 16


def apply_segment(body, key, mapping, from_lsn, expect_uuid):
    """Fold one segment's records into mapping. Returns (first, last) or None if foreign."""
    if len(body) < JSEG_HDR_LEN:
        raise RuntimeError("%s is %d bytes, too short for a header"
                           % (key, len(body)))
    (magic, _version, num_records, seg_uuid, first_lsn, last_lsn,
     _rcrc, _crc) = struct.unpack(JSEG_HDR, body[:JSEG_HDR_LEN])
    if magic != JSEG_MAGIC:
        raise RuntimeError("%s magic is 0x%016x, not 0x%016x"
                           % (key, magic, JSEG_MAGIC))
    if (expect_uuid != ZERO_UUID and seg_uuid != ZERO_UUID and
            seg_uuid != expect_uuid):
        return None

    want = JSEG_HDR_LEN + num_records * JREC_LEN
    if len(body) < want:
        raise RuntimeError("%s claims %d records (%d bytes) but is %d"
                           % (key, num_records, want, len(body)))

    off = JSEG_HDR_LEN
    for _ in range(num_records):
        lsn, op, _valid, chunk_index, _gen, raw = struct.unpack(
            JREC, body[off:off + JREC_PARSE_LEN])
        off += JREC_LEN
        if lsn <= from_lsn:
            # Already covered by the snapshot or earlier segments.
            continue
        if op == JOP_CHUNK_UPDATE:
            mapping[chunk_index] = uuid_str(raw)
        elif op == JOP_CHUNK_REMOVE:
            mapping.pop(chunk_index, None)
    return first_lsn, last_lsn


def main():
    p = argparse.ArgumentParser(
        description="verify every object the chunk map in S3 references exists")
    p.add_argument("-e", "--endpoint", required=True)
    p.add_argument("-b", "--bucket", required=True)
    p.add_argument("-r", "--region", default="us-east-1")
    p.add_argument("-p", "--prefix", required=True,
                   help="lvstore name, i.e. the key prefix with no trailing /")
    p.add_argument("--path-style", action="store_true")
    p.add_argument("--no-tls", action="store_true")
    p.add_argument("-q", "--quiet", action="store_true")
    p.add_argument("--max-report", type=int, default=10,
                   help="how many missing keys to name (default: 10)")
    args = p.parse_args()

    ak = os.environ.get("AWS_ACCESS_KEY_ID")
    sk = os.environ.get("AWS_SECRET_ACCESS_KEY")
    if not ak or not sk:
        print("AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY must be set",
              file=sys.stderr)
        return 2

    lvs = args.prefix.rstrip("/")
    c = Client(args.endpoint, args.bucket, args.region, args.path_style,
               ak, sk, args.no_tls)

    def say(*a):
        if not args.quiet:
            print(*a)

    # ---- the snapshot
    ckpt_key = "%s/meta/checkpoint" % lvs
    status, body = c.request("GET", c._base_path() + "/" +
                             urllib.parse.quote(ckpt_key))
    if status == 404:
        print("no checkpoint at '%s': nothing to audit" % ckpt_key,
              file=sys.stderr)
        return 2
    if status != 200:
        print("GET %s failed with HTTP %d" % (ckpt_key, status),
              file=sys.stderr)
        return 2

    mapping, ckpt_uuid, ckpt_lsn, gen, chunk_size, version = parse_checkpoint(body)
    say("checkpoint gen=%d v%d covers LSN %d: %d mapping(s), %d-byte chunks"
        % (gen, version, ckpt_lsn, len(mapping), chunk_size))

    # ---- the shipped segments above it
    #
    # Follow the chain greedily from ckpt_lsn + 1 (picking the segment covering
    # next that reaches furthest and skipping foreign uuids), matching s3_jship.
    segs = []
    for key in c.list_keys("%s/meta/journal/" % lvs):
        rng = segment_range(key)
        if rng:
            segs.append([rng[0], rng[1], key, False])

    applied = 0
    chain_lsn = ckpt_lsn
    while True:
        next_lsn = chain_lsn + 1
        best = None
        for seg in segs:
            if seg[3] or seg[0] > next_lsn or seg[1] < next_lsn:
                continue
            if best is None or seg[1] > best[1]:
                best = seg
        if best is None:
            break
        best[3] = True
        status, sbody = c.request("GET", c._base_path() + "/" +
                                  urllib.parse.quote(best[2]))
        if status != 200:
            print("GET %s failed with HTTP %d" % (best[2], status),
                  file=sys.stderr)
            return 2
        res = apply_segment(sbody, best[2], mapping, chain_lsn, ckpt_uuid)
        if res is None:
            continue
        chain_lsn = res[1]
        applied += 1
    if segs:
        say("%d segment(s) present, %d applied; S3 describes the map up to "
            "LSN %d" % (len(segs), applied, chain_lsn))

    if not mapping:
        say("the map is empty: no objects to check")
        print("OK: 0 referenced, 0 missing")
        return 0

    # ---- does every referenced object exist?
    #
    # By LIST rather than a HEAD per mapping. Two reasons: one paged LIST
    # replaces tens of thousands of round trips, and the set it returns also
    # answers the opposite question -- which objects exist that nothing points
    # at. Those orphans are not a correctness problem (a reader never looks at
    # them) but they are what a retire that never happened looks like, so they
    # are worth reporting next to the missing ones.
    referenced = {"%s/data/%s" % (lvs, u) for u in mapping.values()}
    existing = set(c.list_keys("%s/data/" % lvs))

    missing = sorted(referenced - existing)
    orphans = existing - referenced

    by_key = {}
    for idx, u in mapping.items():
        by_key.setdefault("%s/data/%s" % (lvs, u), []).append(idx)

    for key in missing[:args.max_report]:
        print("  MISSING %s (chunk %s)"
              % (key, ", ".join(str(i) for i in sorted(by_key.get(key, [])))),
              file=sys.stderr)
    if len(missing) > args.max_report:
        print("  ... and %d more missing" % (len(missing) - args.max_report),
              file=sys.stderr)

    say("%d object(s) under %s/data/, %d referenced, %d orphaned"
        % (len(existing), lvs, len(referenced), len(orphans)))

    if missing:
        print("FAIL: %d referenced, %d MISSING (%.1f%%)"
              % (len(referenced), len(missing),
                 100.0 * len(missing) / len(referenced)))
        return 1

    print("OK: %d referenced, 0 missing, %d orphaned"
          % (len(referenced), len(orphans)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
