#!/bin/bash
# Copyright (c) 2026 Tencent Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Can an lvstore be brought back from S3 alone, with the local device gone?
#
# === Why this is separate from run_recovery_test.sh ===
#
# That one covers crash recovery *on the same disk*: three target lifetimes
# sharing one WAL image, so the metadata journal is always there and the chunk
# map is always rebuilt from it. It never exercises the case where the disk is
# the thing that was lost, which is the case this covers -- a replacement node,
# where the bucket survived and the journal did not.
#
# The distinction matters because the two failure modes are unrelated. There the
# question is whether a crash lost acknowledged writes; here it is whether S3 on
# its own holds enough to reconstruct which object every LBA lives in. The chunk
# map is not in the bucket as a table -- it is the checkpoint plus the shipped
# journal segments above it, and this test is what says those two add up.
#
# === The defect this is a regression test for ===
#
# The write path used to delete a superseded object as soon as the local journal
# record replacing it was durable. A node dying after that, but before S3 was
# told the new mapping, left a checkpoint in the bucket pointing at objects that
# no longer existed. Measured once: about half the referenced objects 404ed, the
# blobstore super block among them, so the attach failed outright.
#
# So the rounds below are arranged to *force* that window open rather than hope
# to land in it:
#
#   round 1  create, write A, checkpoint, write B (which supersedes part of A's
#            chunks), write C above the checkpoint, unload cleanly
#   round 2  destroy the local device, rebuild from S3, verify A, B and C; then
#            write, unload, and attach the rebuilt device the ordinary way
#   round 3  write D, checkpoint, write E over D's head, then **SIGKILL** the
#            target and rebuild on a third blank device
#   round 4  bring round 2's device back now that round 3 has moved the lvstore
#            off it, and check that it is refused -- with and without force --
#            and that adopt_incarnation refuses it too once round 3's generation
#            has shipped; then fail a rebuild part way and adopt the device it
#            retired back, with every byte intact
#   round 5  crash with records still in the shared write-back ring, and check
#            that a rebuild refuses to absorb them
#
# Rounds 1 and 2 end through a clean unload on purpose: that drains the shipper,
# so S3 is complete by construction and the rebuild is being asked only whether
# it can read what is there.
#
# Round 3 is the one that tests the barrier. A kill leaves the shipper wherever
# it happened to be, which is the state the original defect was seen in. Two
# distinct claims are separated there:
#
#   - S3 may be *behind*. Records that were durable locally but never shipped
#     are lost with the disk, and that loss is accepted -- it is the price of
#     rebuilding from S3 alone, not a defect.
#   - S3 must not be *inconsistent*. Every object its chunk map names has to
#     still exist. That is what the retire barrier promises, and what used to
#     break: superseded objects were deleted as soon as the local journal record
#     was durable, so a kill in that window left the checkpoint pointing at
#     objects that were already gone.
#
# Which is why round 3 asserts an exact hash only for D's tail -- in the
# checkpoint, never superseded, so a crash cannot make it ambiguous -- while the
# superseded head is allowed to read as either D or E. Both are accountable; a
# third answer is not. See verify_region_either().
#
# Round 4 then closes the loop the rebuild opens. Having moved the lvstore twice,
# the run is holding three devices that all legitimately belong to it and only
# one of which is current -- which is exactly the state a repaired node rejoins
# in. It checks that the superseded ones are refused, that force cannot talk its
# way past (force asserts the other holder is gone, not that this disk is the
# current copy), and that adopt_incarnation hands a takeover back only while the
# generation that took over has left S3 alone -- never licensing two devices at
# once, and never mixing two histories.
#
# === What it does not cover ===
#
# The disk-intact crash case, i.e. whether a crash lost writes already
# acknowledged to the host: that is run_recovery_test.sh, which keeps one WAL
# image across three target lifetimes. Here the disk is deliberately discarded,
# so unshipped writes are *expected* to be gone and cannot be asserted on.
#
# Usage:
#   export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
#   sudo -E ./test/dataplane/run_s3_rebuild_test.sh \
#            -e cos.ap-nanjing.myqcloud.com -b my-bucket -r ap-nanjing
#
# Needs root: nvme connect and /dev access.

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
TOOLS_DIR="${REPO_ROOT}/test/tools"
SPDK_ROOT="${SPDK_ROOT:-${REPO_ROOT}/deps/spdk}"

TGT_BIN="${REPO_ROOT}/app/s3lvol_tgt/s3lvol_tgt"
RPC_PY="${SPDK_ROOT}/scripts/rpc.py"
RPC="${RPC_PY} -s /var/run/s3lvol.sock"
RPC_SOCK="/var/run/s3lvol.sock"

ENDPOINT=""
BUCKET=""
REGION="ap-nanjing"
LVS_NAME="rbvs"
LVOL_NAME="vol0"
NQN="nqn.2026-08.io.spdk:s3rb"
LISTEN_ADDR="127.0.0.1"
LISTEN_PORT="4420"

CAPACITY_GIB=8
LVOL_GIB=1
LVOL_SIZE=$((LVOL_GIB * 1024 * 1024 * 1024))

# A is written before the checkpoint, so its mappings end up *in* the snapshot.
# B overlaps A's first half, so those chunks get new objects and the originals
# become superseded -- which is the set that used to be deleted too early. C is
# written after the checkpoint and does not overlap, so its mappings exist only
# in the shipped segments. Between them the three cover all three ways S3 can
# know a mapping: snapshot, snapshot-then-superseded, and segment-only.
A_OFF_MB=0
A_LEN_MB=16
B_OFF_MB=0
B_LEN_MB=8
C_OFF_MB=32
C_LEN_MB=8

# Round 3 writes these and is then SIGKILLed. D is checkpointed, so S3 holds its
# mappings for certain. E covers D's first half, which makes D's originals
# superseded with no clean shutdown to follow -- the exact window the retire
# barrier exists for. D's *tail* is never superseded, so it is the one region a
# crash cannot make ambiguous.
D_OFF_MB=64
D_LEN_MB=16
E_OFF_MB=64
E_LEN_MB=8
D_TAIL_OFF_MB=$((D_OFF_MB + E_LEN_MB))
D_TAIL_LEN_MB=$((D_LEN_MB - E_LEN_MB))

# Round 4 writes F through the generation round 3 created, and ships it. That is
# what makes the adopt of the device round 3 superseded impossible ([4d]), and
# it is the exact content the later adopt-back has to preserve ([4e]).
F_OFF_MB=128
F_LEN_MB=8

WAL_FILE="${S3LVOL_WAL_FILE:-/data/s3lvol_rb_wal.img}"
WAL_BDEV="rb_wal0"
# The rebuilt device deliberately gets a *different* file and bdev name. Reusing
# them would leave "did it really not read the old one" open; a device that
# never held this lvstore cannot be the source of anything that works.
WAL_FILE2="${S3LVOL_WAL_FILE2:-/data/s3lvol_rb_wal2.img}"
WAL_BDEV2="rb_wal1"
# A third one, for the rebuild that follows the crash in round 3. Same reasoning
# as the second: a blank device nothing has ever written this lvstore to.
WAL_FILE3="${S3LVOL_WAL_FILE3:-/data/s3lvol_rb_wal3.img}"
WAL_BDEV3="rb_wal2"
JOURNAL_MB="${S3LVOL_JOURNAL_MB:-64}"
WAL_MB="${S3LVOL_WAL_MB:-256}"
WAL_FILE_MB=$((JOURNAL_MB + WAL_MB + 128))

TGT_CPUMASK="${S3LVOL_TGT_CPUMASK:-0x3}"

if [ -n "${S3LVOL_TGT_ARGS:-}" ]; then
	TGT_ARGS="${S3LVOL_TGT_ARGS}"
elif [ "$(cat /proc/sys/vm/nr_hugepages 2>/dev/null || echo 0)" -gt 0 ]; then
	TGT_ARGS=""
else
	TGT_ARGS="--no-huge -s 1024 -r /var/run/s3lvol.sock"
fi

WORKDIR="$(mktemp -d /tmp/s3lvol_rb.XXXXXX)"
TGT_PID=""
TGT_LOG=""
ROUND=0
NVME_DEV=""
CONNECTED=0
TRANSPORT_READY=0
LVS_EXISTS=0
LVS_WAS_CREATED=0
WAL_FILE_CREATED=0

PASS=0
FAIL=0

usage()
{
	cat <<EOT
Usage: $0 -e <endpoint> -b <bucket> [-r region] [-n lvs_name]

  -e  S3/COS endpoint, e.g. cos.ap-nanjing.myqcloud.com
  -b  bucket name
  -r  region (default: ${REGION})
  -n  lvstore name (default: ${LVS_NAME})

Credentials are read from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY.

Environment:
  S3LVOL_KEEP_S3    keep the S3 objects even after a clean run
  S3LVOL_KEEP_LOGS  keep the target logs even after a clean run

A clean run removes its own S3 objects and both local device images; a failing
one keeps them, and prints the command to inspect them.
EOT
}

while getopts "e:b:r:n:h" opt; do
	case "${opt}" in
	e) ENDPOINT="${OPTARG}" ;;
	b) BUCKET="${OPTARG}" ;;
	r) REGION="${OPTARG}" ;;
	n) LVS_NAME="${OPTARG}" ;;
	h) usage; exit 0 ;;
	*) usage; exit 1 ;;
	esac
done

pass() { echo "  [PASS] $*"; PASS=$((PASS + 1)); }
fail() { echo "  [FAIL] $*"; FAIL=$((FAIL + 1)); }
info() { echo "  ---- $*"; }

raw_rpc()
{
	python3 "${TOOLS_DIR}/s3lvol_rpc.py" --sock "${RPC_SOCK}" "$1" "${2:-}"
}

wal_stat()
{
	raw_rpc rcow_get_lvstores "" 2>/dev/null | python3 -c '
import json, sys
key = sys.argv[1]
try:
    stores = json.load(sys.stdin)
except ValueError:
    print("missing")
    sys.exit(0)
for st in stores:
    wp = st.get("write_path", {})
    if key in wp:
        print(wp[key])
        break
else:
    print("missing")
' "$1"
}

target_alive()
{
	[ -n "${TGT_PID}" ] && kill -0 "${TGT_PID}" 2>/dev/null
}

# Whether this node's shared write-back ring still holds records, read straight
# out of the shm object rather than through an RPC -- the cases that matter are
# exactly the ones where no target is running to ask.
#
# Prints "empty", "nonempty" or "absent". The ring lives in a private
# subdirectory of /dev/shm, hence the find.
ring_state()
{
	local f
	f="$(find /dev/shm -type f -name 's3lvol-wb-*' 2>/dev/null | head -1)"
	if [ -z "${f}" ]; then
		echo "absent"
		return
	fi
	python3 - "${f}" <<'PY'
import struct, sys
try:
    with open(sys.argv[1], 'rb') as fh:
        buf = fh.read(80)
except OSError:
    print("absent")
    sys.exit(0)
if len(buf) < 80:
    print("absent")
    sys.exit(0)
# struct s3_wb_header: magic u64, version u32, header_size u32, record_size u32,
# alignment u32, capacity u64, instance_id[16], layout_crc32c u32,
# reserved0 u32, head u64, tail u64 -- so head is at 56.
head, tail = struct.unpack_from('<QQ', buf, 56)
print("nonempty" if head != tail else "empty")
PY
}

check_target()
{
	local step="$1"

	if target_alive; then
		return 0
	fi

	fail "the target died during: ${step}"
	local st=0
	wait "${TGT_PID}" 2>/dev/null || st=$?
	case "${st}" in
	139) info "died on SIGSEGV (signal 11)" ;;
	134) info "died on SIGABRT (signal 6), most likely an assert" ;;
	*)   info "exit status ${st}" ;;
	esac
	info "log: ${TGT_LOG}"
	tail -30 "${TGT_LOG}" 2>/dev/null | sed 's/^/       /'
	TGT_PID=""
	return 1
}

start_target()
{
	ROUND=$((ROUND + 1))
	TGT_LOG="${WORKDIR}/tgt_round${ROUND}.log"
	TRANSPORT_READY=0

	# shellcheck disable=SC2086
	"${TGT_BIN}" -m "${TGT_CPUMASK}" ${TGT_ARGS} >"${TGT_LOG}" 2>&1 &
	TGT_PID=$!

	local _i
	for _i in $(seq 150); do
		${RPC} spdk_get_version >/dev/null 2>&1 && break
		kill -0 "${TGT_PID}" 2>/dev/null || break
		sleep 0.2
	done

	if ! ${RPC} spdk_get_version >/dev/null 2>&1; then
		fail "round ${ROUND}: target did not come up"
		tail -20 "${TGT_LOG}" 2>/dev/null | sed 's/^/       /'
		return 1
	fi
	info "round ${ROUND}: target up (pid ${TGT_PID}), log ${TGT_LOG}"
	return 0
}

# $1 image file, $2 bdev name
attach_local_dev()
{
	if ! ${RPC} bdev_aio_create "$1" "$2" 4096 \
			>/dev/null 2>"${WORKDIR}/aio_r${ROUND}.err"; then
		fail "round ${ROUND}: bdev_aio_create $2"
		sed 's/^/       /' "${WORKDIR}/aio_r${ROUND}.err"
		return 1
	fi
	return 0
}

export_and_connect()
{
	if [ "${TRANSPORT_READY}" -eq 0 ]; then
		${RPC} nvmf_create_transport -t TCP >/dev/null 2>&1 || true
		TRANSPORT_READY=1
	fi
	${RPC} nvmf_create_subsystem "${NQN}" -a -s S3RB00000000000001 \
		>/dev/null 2>&1 || { fail "nvmf_create_subsystem"; return 1; }
	${RPC} nvmf_subsystem_add_ns "${NQN}" "${LVS_NAME}/${LVOL_NAME}" \
		>/dev/null 2>&1 || { fail "nvmf_subsystem_add_ns"; return 1; }
	${RPC} nvmf_subsystem_add_listener "${NQN}" \
		-t tcp -a "${LISTEN_ADDR}" -s "${LISTEN_PORT}" \
		>/dev/null 2>&1 || { fail "nvmf_subsystem_add_listener"; return 1; }

	local before after _i
	before="$(ls /dev/nvme*n* 2>/dev/null | sort || true)"
	if ! nvme connect -t tcp -a "${LISTEN_ADDR}" -s "${LISTEN_PORT}" \
			-n "${NQN}" >"${WORKDIR}/connect_r${ROUND}.log" 2>&1; then
		fail "round ${ROUND}: nvme connect"
		sed 's/^/       /' "${WORKDIR}/connect_r${ROUND}.log"
		return 1
	fi
	CONNECTED=1

	for _i in $(seq 50); do
		after="$(ls /dev/nvme*n* 2>/dev/null | sort || true)"
		NVME_DEV="$(comm -13 <(echo "${before}") <(echo "${after}") | head -1)"
		[ -n "${NVME_DEV}" ] && [ -b "${NVME_DEV}" ] && break
		sleep 0.2
	done
	if [ -z "${NVME_DEV}" ] || [ ! -b "${NVME_DEV}" ]; then
		fail "round ${ROUND}: no nvme block device appeared"
		return 1
	fi
	info "round ${ROUND}: block device ${NVME_DEV}"

	sleep 2
	check_target "round ${ROUND}, right after nvme connect" || return 1
	return 0
}

disconnect_nvme()
{
	if [ "${CONNECTED}" -eq 1 ]; then
		udevadm settle --timeout=5 >/dev/null 2>&1 || true
		nvme disconnect -n "${NQN}" >/dev/null 2>&1
		CONNECTED=0
		sleep 1
	fi
}

clean_s3_prefix()
{
	local keep="$1"

	if [ -n "${S3LVOL_KEEP_S3:-}" ] || [ "${keep}" -eq 1 ]; then
		info "S3 objects kept under prefix '${LVS_NAME}/' in bucket ${BUCKET}"
		info "audit:  ${TOOLS_DIR}/s3_ckpt_audit.py -e ${ENDPOINT} -b ${BUCKET} -r ${REGION} -p ${LVS_NAME}"
		info "remove: ${TOOLS_DIR}/s3_prefix_rm.py -e ${ENDPOINT} -b ${BUCKET} -r ${REGION} -p ${LVS_NAME}/"
		return
	fi

	if python3 "${TOOLS_DIR}/s3_prefix_rm.py" -e "${ENDPOINT}" -b "${BUCKET}" \
			-r "${REGION}" -p "${LVS_NAME}/" \
			>"${WORKDIR}/s3_rm.log" 2>&1; then
		info "S3: $(cat "${WORKDIR}/s3_rm.log")"
	else
		info "S3 cleanup failed, objects left under '${LVS_NAME}/':"
		sed 's/^/       /' "${WORKDIR}/s3_rm.log"
	fi
}

# Every object the chunk map in S3 points at has to exist. This is the direct
# measurement of the retire invariant, and it runs *before* the rebuild so that
# a failure says which of the two broke: a bad audit means objects were deleted
# too early, while a clean audit followed by a failed rebuild means the replay
# itself is wrong.
audit_s3()
{
	local label="$1"
	local out="${WORKDIR}/audit_${label// /_}.log"
	local rc=0

	# shellcheck disable=SC2086
	python3 "${TOOLS_DIR}/s3_ckpt_audit.py" -e "${ENDPOINT}" \
		-b "${BUCKET}" -r "${REGION}" -p "${LVS_NAME}" \
		${S3LVOL_TEST_S3FLAGS:-} >"${out}" 2>&1 || rc=$?

	case "${rc}" in
	0) pass "${label}: every object the chunk map in S3 names exists"
	   info "$(grep -E '^(OK|checkpoint|[0-9]+ segment)' "${out}" | tr '\n' ' ')"
	   ;;
	1) fail "${label}: S3 references objects that are gone"
	   info "this is the defect journal shipping exists to prevent: a"
	   info "superseded object was deleted before S3 held its replacement"
	   sed 's/^/       /' "${out}"
	   ;;
	*) fail "${label}: the audit could not run (exit ${rc})"
	   sed 's/^/       /' "${out}"
	   ;;
	esac
	return 0
}

cleanup()
{
	local rc=$?

	echo
	echo "=== cleanup ==="

	disconnect_nvme

	if target_alive; then
		if [ "${LVS_EXISTS}" -eq 1 ]; then
			CLEANUP_RPC=rcow_unload_lvstore
			if [ "${FAIL}" -eq 0 ] && [ -z "${S3LVOL_KEEP_S3:-}" ]; then
				CLEANUP_RPC=rcow_delete_lvstore
			fi
			raw_rpc "${CLEANUP_RPC}" \
				"$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
				>/dev/null 2>&1 && info "lvstore ${CLEANUP_RPC#rcow_}ed"
		fi
		kill -TERM "${TGT_PID}" 2>/dev/null
		for _ in $(seq 50); do
			kill -0 "${TGT_PID}" 2>/dev/null || break
			sleep 0.1
		done
		kill -KILL "${TGT_PID}" 2>/dev/null
	fi

	if [ "${LVS_EXISTS}" -eq 1 ] || [ "${LVS_WAS_CREATED}" -eq 1 ]; then
		if [ "${FAIL}" -eq 0 ] && [ "${rc}" -eq 0 ]; then
			clean_s3_prefix 0
		else
			clean_s3_prefix 1
		fi
	fi

	if [ "${WAL_FILE_CREATED}" -eq 1 ]; then
		if [ "${FAIL}" -eq 0 ] && [ "${rc}" -eq 0 ]; then
			rm -f "${WAL_FILE}" "${WAL_FILE2}" "${WAL_FILE3}"
		else
			info "local device images kept at ${WAL_FILE}, ${WAL_FILE2} and ${WAL_FILE3}"
		fi
	fi

	if [ "${FAIL}" -gt 0 ] || [ "${rc}" -ne 0 ] || \
	   [ -n "${S3LVOL_KEEP_LOGS:-}" ]; then
		echo "  ---- logs kept in ${WORKDIR}"
		ls -1 "${WORKDIR}"/tgt_round*.log 2>/dev/null | sed 's/^/       /'
	else
		rm -rf "${WORKDIR}"
	fi
}
trap cleanup EXIT

echo "=== s3lvol rebuild-from-S3 verification ==="
echo

if [ -z "${ENDPOINT}" ] || [ -z "${BUCKET}" ]; then
	usage
	exit 1
fi
if [ "$(id -u)" -ne 0 ]; then
	echo "must run as root (nvme connect)" >&2
	exit 1
fi
if [ -z "${AWS_ACCESS_KEY_ID:-}" ] || [ -z "${AWS_SECRET_ACCESS_KEY:-}" ]; then
	echo "AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY must be set" >&2
	echo "(with sudo, remember -E)" >&2
	exit 1
fi
for tool in nvme dd sha256sum truncate; do
	command -v "${tool}" >/dev/null 2>&1 || {
		echo "missing required tool: ${tool}" >&2
		exit 1
	}
done
[ -x "${TGT_BIN}" ] || { echo "target not built: ${TGT_BIN}" >&2; exit 1; }
[ -x "${RPC_PY}" ] || { echo "rpc.py not found: ${RPC_PY}" >&2; exit 1; }

if [ -z "${S3LVOL_SKIP_FRESH_CHECK:-}" ]; then
	"${TOOLS_DIR}/check_binary_fresh.sh" "${TGT_BIN}" || exit 1
fi

modprobe nvme_tcp 2>/dev/null || true
lsmod | grep -q nvme_tcp || {
	echo "nvme_tcp module not loaded; cannot use the loopback" >&2
	exit 1
}

ulimit -c unlimited 2>/dev/null || true

dd if=/dev/urandom of="${WORKDIR}/pat_a.bin" bs=1M count=${A_LEN_MB} status=none
dd if=/dev/urandom of="${WORKDIR}/pat_b.bin" bs=1M count=${B_LEN_MB} status=none
dd if=/dev/urandom of="${WORKDIR}/pat_c.bin" bs=1M count=${C_LEN_MB} status=none

# What the A region must read as once B has been laid over its first half. Built
# here rather than compared piecewise so one hash covers the boundary too -- an
# off-by-one in the overlay would otherwise pass both halves separately.
cp "${WORKDIR}/pat_a.bin" "${WORKDIR}/pat_ab.bin"
dd if="${WORKDIR}/pat_b.bin" of="${WORKDIR}/pat_ab.bin" bs=1M \
	seek=$((B_OFF_MB - A_OFF_MB)) conv=notrunc status=none
AB_HASH="$(sha256sum "${WORKDIR}/pat_ab.bin" | cut -d' ' -f1)"
C_HASH="$(sha256sum "${WORKDIR}/pat_c.bin" | cut -d' ' -f1)"

dd if=/dev/urandom of="${WORKDIR}/pat_d.bin" bs=1M count=${D_LEN_MB} status=none
dd if=/dev/urandom of="${WORKDIR}/pat_e.bin" bs=1M count=${E_LEN_MB} status=none

# D's tail, the part E never covers. It is in the checkpoint and nothing
# supersedes it, so a crash leaves it unambiguous -- unlike the head, where
# either D's or E's content is a correct answer (see round 3).
dd if="${WORKDIR}/pat_d.bin" of="${WORKDIR}/pat_d_tail.bin" bs=1M \
	skip=${E_LEN_MB} count=${D_TAIL_LEN_MB} status=none
D_TAIL_HASH="$(sha256sum "${WORKDIR}/pat_d_tail.bin" | cut -d' ' -f1)"

# The two readings the overlapped head may legitimately have after a crash.
dd if="${WORKDIR}/pat_d.bin" of="${WORKDIR}/pat_d_head.bin" bs=1M \
	count=${E_LEN_MB} status=none
D_HEAD_HASH="$(sha256sum "${WORKDIR}/pat_d_head.bin" | cut -d' ' -f1)"
E_HASH="$(sha256sum "${WORKDIR}/pat_e.bin" | cut -d' ' -f1)"

dd if=/dev/urandom of="${WORKDIR}/pat_f.bin" bs=1M count=${F_LEN_MB} status=none
F_HASH="$(sha256sum "${WORKDIR}/pat_f.bin" | cut -d' ' -f1)"

verify_region()
{
	local label="$1" off_mb="$2" len_mb="$3" want="$4"
	local out="${WORKDIR}/read_${label}_r${ROUND}.bin"

	if ! dd if="${NVME_DEV}" of="${out}" bs=1M count="${len_mb}" \
			skip="${off_mb}" iflag=direct status=none \
			2>"${WORKDIR}/dd_${label}_r${ROUND}.err"; then
		fail "round ${ROUND}: reading region ${label}"
		sed 's/^/       /' "${WORKDIR}/dd_${label}_r${ROUND}.err"
		return 1
	fi

	local got
	got="$(sha256sum "${out}" | cut -d' ' -f1)"
	if [ "${want}" = "${got}" ]; then
		pass "round ${ROUND}: region ${label} intact (${len_mb} MiB @ ${off_mb} MiB)"
		return 0
	fi

	fail "round ${ROUND}: region ${label} differs (want ${want:0:16}..., got ${got:0:16}...)"
	return 1
}

# Like verify_region, but two answers are correct.
#
# For a region that was superseded with no clean shutdown after it. The retire
# barrier makes the outcome one of exactly two states, and *which* one depends
# on whether the shipper got the new mapping out before the kill:
#
#   S3 has the new mapping   -> the new content, old objects may be gone
#   S3 does not have it      -> the old content, because the barrier means the
#                               old objects cannot have been deleted yet
#
# What must never happen is a third outcome: a read that fails, or content that
# is neither. Both of those mean an object the chunk map names was deleted
# before S3 held its replacement, which is the defect this suite is about.
verify_region_either()
{
	local label="$1" off_mb="$2" len_mb="$3"
	local want_a="$4" name_a="$5" want_b="$6" name_b="$7"
	local out="${WORKDIR}/read_${label}_r${ROUND}.bin"

	if ! dd if="${NVME_DEV}" of="${out}" bs=1M count="${len_mb}" \
			skip="${off_mb}" iflag=direct status=none \
			2>"${WORKDIR}/dd_${label}_r${ROUND}.err"; then
		fail "round ${ROUND}: reading region ${label}"
		sed 's/^/       /' "${WORKDIR}/dd_${label}_r${ROUND}.err"
		return 1
	fi

	local got
	got="$(sha256sum "${out}" | cut -d' ' -f1)"
	if [ "${want_a}" = "${got}" ]; then
		pass "round ${ROUND}: region ${label} reads as ${name_a}, which S3 can account for"
		return 0
	fi
	if [ "${want_b}" = "${got}" ]; then
		pass "round ${ROUND}: region ${label} reads as ${name_b}, which S3 can account for"
		return 0
	fi

	fail "round ${ROUND}: region ${label} is neither ${name_a} nor ${name_b} (got ${got:0:16}...)"
	info "neither reading is accountable, so the chunk map points somewhere"
	info "that no longer holds what it was written with"
	return 1
}

S3LVOL_EXTRA_JSON=""
[ "${S3LVOL_TEST_PATH_STYLE:-0}" -eq 1 ] && S3LVOL_EXTRA_JSON+=',"path_style":true'
[ "${S3LVOL_TEST_NO_TLS:-0}" -eq 1 ] && S3LVOL_EXTRA_JSON+=',"no_tls":true'
if [ -z "${S3LVOL_TEST_S3FLAGS:-}" ]; then
	S3LVOL_TEST_S3FLAGS=""
	[ "${S3LVOL_TEST_PATH_STYLE:-0}" -eq 1 ] && S3LVOL_TEST_S3FLAGS+=" --path-style"
	[ "${S3LVOL_TEST_NO_TLS:-0}" -eq 1 ] && S3LVOL_TEST_S3FLAGS+=" --no-tls"
fi

add_s3_config()
{
	if ! raw_rpc rcow_add_s3_config "$(printf '{"namespace":"%s","endpoint":"%s","bucket":"%s","region":"%s"%s}' \
			"${BUCKET}" "${ENDPOINT}" "${BUCKET}" "${REGION}" \
			"${S3LVOL_EXTRA_JSON}")" \
			>/dev/null 2>"${WORKDIR}/cos_config_r${ROUND}.err"; then
		fail "round ${ROUND}: rcow_add_s3_config"
		sed 's/^/       /' "${WORKDIR}/cos_config_r${ROUND}.err"
		return 1
	fi
	return 0
}

# ==========================================================================
# Round 1: create, write A, checkpoint, write B and C, unload cleanly
# ==========================================================================
echo "[round 1] create, write, checkpoint, supersede, unload cleanly"

rm -f "${WAL_FILE}" "${WAL_FILE2}" "${WAL_FILE3}"
if ! truncate -s "${WAL_FILE_MB}M" "${WAL_FILE}" ||
   ! truncate -s "${WAL_FILE_MB}M" "${WAL_FILE2}" ||
   ! truncate -s "${WAL_FILE_MB}M" "${WAL_FILE3}"; then
	fail "could not create the local device images"
	exit 1
fi
WAL_FILE_CREATED=1

start_target || exit 1
attach_local_dev "${WAL_FILE}" "${WAL_BDEV}" || exit 1
add_s3_config || exit 1

if ! raw_rpc rcow_create_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","capacity_gib":%d,"wal_bdev":"%s","journal_size_mb":%d,"wal_size_mb":%d,"checkpoint_interval_sec":3600}' \
		"${LVS_NAME}" "${BUCKET}" "${CAPACITY_GIB}" \
		"${WAL_BDEV}" "${JOURNAL_MB}" "${WAL_MB}")" \
		>"${WORKDIR}/lvs.json" 2>"${WORKDIR}/lvs.err"; then
	fail "rcow_create_lvstore"
	sed 's/^/       /' "${WORKDIR}/lvs.err"
	exit 1
fi
LVS_EXISTS=1
LVS_WAS_CREATED=1
pass "round 1: lvstore created"

if ! raw_rpc rcow_create_lvol "$(printf '{"lvol_name":"%s","size_gib":%d}' \
		"${LVOL_NAME}" "${LVOL_GIB}")" \
		>"${WORKDIR}/lvol.json" 2>"${WORKDIR}/lvol.err"; then
	fail "rcow_create_lvol"
	sed 's/^/       /' "${WORKDIR}/lvol.err"
	exit 1
fi
pass "round 1: lvol created"

export_and_connect || exit 1

if ! dd if="${WORKDIR}/pat_a.bin" of="${NVME_DEV}" bs=1M count=${A_LEN_MB} \
		seek=${A_OFF_MB} oflag=direct conv=fsync status=none \
		2>"${WORKDIR}/dd_wa.err"; then
	fail "round 1: writing pattern A"
	sed 's/^/       /' "${WORKDIR}/dd_wa.err"
	exit 1
fi
pass "round 1: wrote pattern A (${A_LEN_MB} MiB @ ${A_OFF_MB} MiB)"

# Flush first: a checkpoint only snapshots mappings that exist, and a mapping
# exists once the object is in S3. Without this the snapshot could be taken
# while A is still in the overlay, and then nothing would be superseded below --
# the test would pass while covering none of what it is about.
if ! raw_rpc rcow_flush_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
		>/dev/null 2>"${WORKDIR}/flush1.err"; then
	fail "round 1: rcow_flush_lvstore"
	sed 's/^/       /' "${WORKDIR}/flush1.err"
	exit 1
fi
pass "round 1: pattern A flushed to S3"

if ! raw_rpc rcow_checkpoint_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
		>/dev/null 2>"${WORKDIR}/ckpt1.err"; then
	fail "round 1: rcow_checkpoint_lvstore"
	sed 's/^/       /' "${WORKDIR}/ckpt1.err"
	exit 1
fi
CKPT_LSN="$(wal_stat ckpt_lsn)"
if [ "${CKPT_LSN}" != "missing" ] && [ "${CKPT_LSN}" -gt 0 ] 2>/dev/null; then
	pass "round 1: checkpoint covers LSN ${CKPT_LSN}, so it holds A's mappings"
else
	fail "round 1: the checkpoint covers LSN ${CKPT_LSN}; nothing was snapshotted"
	exit 1
fi

# B overlaps A: every chunk it touches gets a new object, and A's originals
# become superseded. This is the step that creates the objects the old write
# path deleted too early.
if ! dd if="${WORKDIR}/pat_b.bin" of="${NVME_DEV}" bs=1M count=${B_LEN_MB} \
		seek=${B_OFF_MB} oflag=direct conv=fsync status=none \
		2>"${WORKDIR}/dd_wb.err"; then
	fail "round 1: writing pattern B over A"
	sed 's/^/       /' "${WORKDIR}/dd_wb.err"
	exit 1
fi
pass "round 1: wrote pattern B over A's first ${B_LEN_MB} MiB, superseding those objects"

# C is new ground after the checkpoint: its mappings can only reach round 2
# through the shipped segments.
if ! dd if="${WORKDIR}/pat_c.bin" of="${NVME_DEV}" bs=1M count=${C_LEN_MB} \
		seek=${C_OFF_MB} oflag=direct conv=fsync status=none \
		2>"${WORKDIR}/dd_wc.err"; then
	fail "round 1: writing pattern C"
	sed 's/^/       /' "${WORKDIR}/dd_wc.err"
	exit 1
fi
pass "round 1: wrote pattern C (${C_LEN_MB} MiB @ ${C_OFF_MB} MiB), above the checkpoint"

if ! raw_rpc rcow_flush_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
		>/dev/null 2>"${WORKDIR}/flush2.err"; then
	fail "round 1: second rcow_flush_lvstore"
	sed 's/^/       /' "${WORKDIR}/flush2.err"
	exit 1
fi
pass "round 1: B and C flushed to S3"
check_target "round 1, writing and flushing" || exit 1

# The shipper's own view, before the unload drains it. Reported rather than
# asserted: how much is still pending depends on timing, and the audit below is
# the assertion that matters.
info "round 1: shipper at S3 LSN $(wal_stat jship_s3_lsn), $(wal_stat jship_records_pending) record(s) pending, $(wal_stat jship_segments_uploaded) segment(s) uploaded"
info "round 1: $(wal_stat jship_retires_pending) retire(s) waiting on S3, $(wal_stat jship_retires_released) released"

disconnect_nvme
${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true

if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
		>/dev/null 2>"${WORKDIR}/unload1.err"; then
	fail "round 1: rcow_unload_lvstore"
	sed 's/^/       /' "${WORKDIR}/unload1.err"
	exit 1
fi
LVS_EXISTS=0
pass "round 1: lvstore unloaded cleanly (the shipper was drained)"
check_target "round 1, unloading" || exit 1

kill -TERM "${TGT_PID}" 2>/dev/null
for _ in $(seq 100); do
	kill -0 "${TGT_PID}" 2>/dev/null || break
	sleep 0.1
done
kill -KILL "${TGT_PID}" 2>/dev/null
TGT_PID=""
pass "round 1: target exited"

# ==========================================================================
# [1b] Is S3 self-consistent?
# ==========================================================================
echo
echo "[1b] auditing S3 while no target is running"
audit_s3 "round 1"

# ==========================================================================
# Round 2: the local device is gone
# ==========================================================================
echo
echo "[round 2] rebuild onto a device that never held this lvstore"

start_target || exit 1
# The original image is not even registered as a bdev in this round. Nothing
# this round reads can have come from it.
attach_local_dev "${WAL_FILE2}" "${WAL_BDEV2}" || exit 1
add_s3_config || exit 1

# An ordinary attach against the blank device has to fail, and that failure is
# the thing this whole feature is about: without the rebuild path there is no
# way forward from here.
if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s"}' \
		"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
		>"${WORKDIR}/attach_plain.json" 2>"${WORKDIR}/attach_plain.err"; then
	fail "round 2: a plain attach onto a blank device succeeded"
	info "it has no super block to take the geometry or the identity from,"
	info "so whatever it loaded cannot be trusted"
else
	pass "round 2: a plain attach onto the blank device was refused"
fi
check_target "round 2, plain attach" || exit 1

# Rebuilding without a capacity has to be refused too: it is the one field S3
# does not record, so guessing it is not an option.
if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true}' \
		"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
		>/dev/null 2>"${WORKDIR}/attach_nocap.err"; then
	fail "round 2: rebuild without capacity_gib succeeded"
else
	if grep -qi 'capacity_gib' "${WORKDIR}/attach_nocap.err"; then
		pass "round 2: rebuild without capacity_gib was refused, and said so"
	else
		fail "round 2: rebuild without capacity_gib failed for the wrong reason"
		sed 's/^/       /' "${WORKDIR}/attach_nocap.err"
	fi
fi
check_target "round 2, rebuild without capacity" || exit 1

if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"journal_size_mb":%d,"wal_size_mb":%d,"checkpoint_interval_sec":3600}' \
		"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}" "${CAPACITY_GIB}" \
		"${JOURNAL_MB}" "${WAL_MB}")" \
		>"${WORKDIR}/attach_rebuild.json" 2>"${WORKDIR}/attach_rebuild.err"; then
	fail "round 2: rcow_attach_lvstore with rebuild_from_s3"
	sed 's/^/       /' "${WORKDIR}/attach_rebuild.err"
	info "the log of the attempt:"
	grep -iE 'rebuild|checkpoint|segment|journal' "${TGT_LOG}" | tail -20 | \
		sed 's/^/       /'
	check_target "round 2, rebuilding" || exit 1
	exit 1
fi
LVS_EXISTS=1
pass "round 2: lvstore rebuilt from S3 onto a blank device"
check_target "round 2, rebuilding" || exit 1

# The chain has to be visible in the log, or the rebuild happened some other way
# than the one being tested.
if grep -q 'formatting .* to rebuild from S3' "${TGT_LOG}"; then
	pass "round 2: $(grep -o 'formatting .* to rebuild from S3.*' "${TGT_LOG}" | tail -1)"
else
	fail "round 2: the log does not show the device being formatted for a rebuild"
fi
if grep -q 'Loaded checkpoint gen=' "${TGT_LOG}"; then
	pass "round 2: $(grep -o 'Loaded checkpoint gen=[0-9]*.*covers LSN [0-9]*' "${TGT_LOG}" | tail -1)"
else
	fail "round 2: the rebuild did not load the checkpoint"
fi
# C's mappings are above the checkpoint, so the segment replay is what carries
# them. A rebuild that skipped it would still load and would still show A and B
# correctly -- C is what distinguishes the two.
if grep -q 'S3 covers the chunk map up to LSN' "${TGT_LOG}"; then
	pass "round 2: $(grep -o 'S3 covers the chunk map up to LSN.*' "${TGT_LOG}" | tail -1)"
else
	info "round 2: no segments above the checkpoint were replayed"
	info "C's mappings must then have been in the snapshot already"
fi

if grep -q "\"bdev_name\": \"${LVS_NAME}/${LVOL_NAME}\"" \
		"${WORKDIR}/attach_rebuild.json"; then
	pass "round 2: lvol '${LVOL_NAME}' came back and was re-registered as a bdev"
else
	fail "round 2: the rebuild did not report a bdev for '${LVOL_NAME}'"
	sed 's/^/       /' "${WORKDIR}/attach_rebuild.json"
	exit 1
fi

export_and_connect || exit 1

DEV_SIZE="$(blockdev --getsize64 "${NVME_DEV}")"
if [ "${DEV_SIZE}" -eq "${LVOL_SIZE}" ]; then
	pass "round 2: device size matches the lvol (${DEV_SIZE} bytes)"
else
	fail "round 2: device size ${DEV_SIZE} != ${LVOL_SIZE}"
fi

# The payload checks. A-with-B-over-it proves the snapshot was read *and* that
# the superseded objects were not the ones kept; C proves the segment chain was
# replayed on top.
verify_region ab "${A_OFF_MB}" "${A_LEN_MB}" "${AB_HASH}" || true
verify_region c "${C_OFF_MB}" "${C_LEN_MB}" "${C_HASH}" || true
check_target "round 2, verifying the rebuilt data" || exit 1

# ==========================================================================
# [2b] The rebuilt lvstore is a normal one
# ==========================================================================
echo
echo "[2b] write to the rebuilt lvstore, then attach it the ordinary way"

# New data on top of the rebuilt map. If the LSN cursor had been left below what
# the segment chain already covers, these records would reuse LSNs S3 has under
# a different history -- so this also exercises the seed.
if ! dd if="${WORKDIR}/pat_b.bin" of="${NVME_DEV}" bs=1M count=${B_LEN_MB} \
		seek=${C_OFF_MB} oflag=direct conv=fsync status=none \
		2>"${WORKDIR}/dd_wd.err"; then
	fail "round 2: writing to the rebuilt lvstore"
	sed 's/^/       /' "${WORKDIR}/dd_wd.err"
else
	pass "round 2: the rebuilt lvstore accepts writes"
fi
if ! raw_rpc rcow_flush_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
		>/dev/null 2>"${WORKDIR}/flush3.err"; then
	fail "round 2: flushing the rebuilt lvstore"
else
	pass "round 2: and flushes them to S3"
fi
check_target "round 2, writing after the rebuild" || exit 1

info "round 2: shipper at S3 LSN $(wal_stat jship_s3_lsn), journal at LSN $(wal_stat journal_used) bytes used"

disconnect_nvme
${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true

if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
		>/dev/null 2>"${WORKDIR}/unload2.err"; then
	fail "round 2: unloading the rebuilt lvstore"
	sed 's/^/       /' "${WORKDIR}/unload2.err"
else
	LVS_EXISTS=0
	pass "round 2: the rebuilt lvstore unloaded cleanly"
fi
check_target "round 2, unloading" || exit 1

# The rebuilt device must now be a normal one: its super block carries the name,
# the capacity and -- the part the rebuild had to repair afterwards -- the uuid.
# So a plain attach has to work, with no rebuild flag anywhere.
if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s"}' \
		"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
		>"${WORKDIR}/attach_after.json" 2>"${WORKDIR}/attach_after.err"; then
	fail "round 2: a plain attach of the rebuilt device was refused"
	info "the rebuild left the local super block incomplete"
	sed 's/^/       /' "${WORKDIR}/attach_after.err"
else
	LVS_EXISTS=1
	pass "round 2: the rebuilt device attaches like any other afterwards"
fi
check_target "round 2, plain attach of the rebuilt device" || exit 1

if [ "${LVS_EXISTS}" -eq 1 ]; then
	export_and_connect || exit 1
	verify_region ab_again "${A_OFF_MB}" "${A_LEN_MB}" "${AB_HASH}" || true
	check_target "round 2, re-reading after the plain attach" || exit 1
	disconnect_nvme
	${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true
fi

# ==========================================================================
# Round 3: the node is killed, and the rebuild happens on a third device
#
# Rounds 1 and 2 both went through a *clean* unload, which drains the shipper --
# so S3 was complete by construction and the retire barrier was never actually
# under test. This round removes that: the target is SIGKILLed with the shipper
# wherever it happens to be, which is the state a real node failure leaves and
# the state the original defect was observed in.
#
# Two things are asserted that the clean rounds cannot reach:
#
#   - the audit still finds nothing missing. Under a kill S3 is allowed to be
#     *behind* -- records that were durable locally but unshipped are lost, and
#     that loss is accepted -- but it is not allowed to be *inconsistent*. Every
#     object its chunk map names must still exist, which is exactly what the
#     barrier promises and what used to break.
#   - the owner marker left by the kill refuses a rebuild that does not pass
#     force. That is the real operator sequence: try, get told who holds it,
#     confirm the node is gone, retry with force.
# ==========================================================================
echo
echo "[round 3] SIGKILL the node, then rebuild from S3 on a third device"

if [ "${LVS_EXISTS}" -ne 1 ]; then
	fail "round 3: skipped, no attached lvstore to kill"
else
	export_and_connect || exit 1

	if ! dd if="${WORKDIR}/pat_d.bin" of="${NVME_DEV}" bs=1M count=${D_LEN_MB} \
			seek=${D_OFF_MB} oflag=direct conv=fsync status=none \
			2>"${WORKDIR}/dd_wd3.err"; then
		fail "round 3: writing pattern D"
		sed 's/^/       /' "${WORKDIR}/dd_wd3.err"
		exit 1
	fi
	pass "round 3: wrote pattern D (${D_LEN_MB} MiB @ ${D_OFF_MB} MiB)"

	if ! raw_rpc rcow_flush_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/flush_d.err"; then
		fail "round 3: flushing D"
		sed 's/^/       /' "${WORKDIR}/flush_d.err"
		exit 1
	fi
	if ! raw_rpc rcow_checkpoint_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/ckpt_d.err"; then
		fail "round 3: checkpointing after D"
		sed 's/^/       /' "${WORKDIR}/ckpt_d.err"
		exit 1
	fi
	pass "round 3: D flushed and checkpointed, so S3 holds its mappings for certain"

	# E supersedes D's head. No clean shutdown follows, so whether S3 learns
	# E's mapping is a race -- which is the point.
	if ! dd if="${WORKDIR}/pat_e.bin" of="${NVME_DEV}" bs=1M count=${E_LEN_MB} \
			seek=${E_OFF_MB} oflag=direct conv=fsync status=none \
			2>"${WORKDIR}/dd_we3.err"; then
		fail "round 3: writing pattern E over D"
		sed 's/^/       /' "${WORKDIR}/dd_we3.err"
		exit 1
	fi
	if ! raw_rpc rcow_flush_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/flush_e.err"; then
		fail "round 3: flushing E"
		sed 's/^/       /' "${WORKDIR}/flush_e.err"
		exit 1
	fi
	pass "round 3: wrote E over D's first ${E_LEN_MB} MiB and flushed, superseding those objects"

	info "round 3: at the kill, shipper at S3 LSN $(wal_stat jship_s3_lsn), $(wal_stat jship_records_pending) record(s) pending, $(wal_stat jship_retires_pending) retire(s) waiting on S3"
	check_target "round 3, writing before the kill" || exit 1

	# Tidy the initiator side first. It changes nothing in S3 -- only an
	# unload drains or releases anything, and there is no unload here -- but
	# it keeps a dead target from leaving a dangling controller behind.
	disconnect_nvme
	${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true

	# The kill itself: SIGKILL, no unload, no drain, no release proof. The
	# owner marker stays behind, which is what a crashed node leaves.
	kill -KILL "${TGT_PID}" 2>/dev/null
	wait "${TGT_PID}" 2>/dev/null || true
	TGT_PID=""
	LVS_EXISTS=0
	pass "round 3: target SIGKILLed with the lvstore still attached"

	# ------------------------------------------------------------------
	# [3b] S3 after a crash: allowed to be behind, not allowed to lie
	# ------------------------------------------------------------------
	echo
	echo "[3b] auditing S3 after the kill"
	audit_s3 "round 3 after the kill"

	# ------------------------------------------------------------------
	# [round 3c] rebuild elsewhere
	# ------------------------------------------------------------------
	echo
	echo "[3c] rebuilding the killed lvstore onto a third blank device"

	start_target || exit 1
	attach_local_dev "${WAL_FILE3}" "${WAL_BDEV3}" || exit 1
	add_s3_config || exit 1

	# The crash left the marker, so this must be refused -- no force passed.
	# This is the check that says the owner marker actually guards the
	# rebuild path, which the clean rounds could not show: there the marker
	# had been released, so nothing stood in the way.
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"journal_size_mb":%d,"wal_size_mb":%d}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}" "${CAPACITY_GIB}" \
			"${JOURNAL_MB}" "${WAL_MB}")" \
			>/dev/null 2>"${WORKDIR}/attach_noforce.err"; then
		fail "round 3: a rebuild without force succeeded while the crashed node's marker was still in S3"
		info "the marker is the only thing standing between a rebuild and"
		info "a node that was never actually confirmed dead"
	else
		if grep -q 'is already held by' "${TGT_LOG}"; then
			pass "round 3: $(grep -o "is already held by.*" "${TGT_LOG}" | tail -1)"
		else
			pass "round 3: a rebuild without force was refused"
			info "but the log does not name the holder, so the operator"
			info "cannot tell whom to go and check"
		fi
	fi
	check_target "round 3, rebuild without force" || exit 1

	# Now the real sequence: the operator has confirmed the node is gone.
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"journal_size_mb":%d,"wal_size_mb":%d,"force":true,"checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}" "${CAPACITY_GIB}" \
			"${JOURNAL_MB}" "${WAL_MB}")" \
			>"${WORKDIR}/attach_crash_rebuild.json" 2>"${WORKDIR}/attach_crash_rebuild.err"; then
		fail "round 3: rebuilding the killed lvstore with force"
		sed 's/^/       /' "${WORKDIR}/attach_crash_rebuild.err"
		grep -iE 'rebuild|checkpoint|segment|404|NoSuchKey' "${TGT_LOG}" | \
			tail -20 | sed 's/^/       /'
		check_target "round 3, rebuilding after the kill" || exit 1
	else
		LVS_EXISTS=1
		pass "round 3: the killed lvstore rebuilt from S3 onto a blank device"
	fi
	check_target "round 3, rebuilding after the kill" || exit 1

	if [ "${LVS_EXISTS}" -eq 1 ]; then
		export_and_connect || exit 1

		# D's tail is in the checkpoint and nothing superseded it, so a
		# crash cannot make it ambiguous: it must be exactly D.
		verify_region d_tail "${D_TAIL_OFF_MB}" "${D_TAIL_LEN_MB}" \
			"${D_TAIL_HASH}" || true

		# D's head is the superseded part. Either reading is correct; a
		# third outcome is the defect.
		verify_region_either d_head "${D_OFF_MB}" "${E_LEN_MB}" \
			"${E_HASH}" "E (S3 had the new mapping)" \
			"${D_HEAD_HASH}" "D (S3 did not, so D's objects were kept)" || true

		# And the old regions are still readable: a crash in the middle of
		# shipping must not have cost anything that was checkpointed long
		# before it.
		verify_region ab_after_crash "${A_OFF_MB}" "${A_LEN_MB}" \
			"${AB_HASH}" || true
		check_target "round 3, verifying after the crash rebuild" || exit 1
		disconnect_nvme
		${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true
	fi
fi

# ==========================================================================
# Round 4: the original node comes back
#
# This is the hole rebuild_from_s3 opened. Round 3 moved the lvstore to a third
# device; the device round 2 left behind (WAL_BDEV2) is still a perfectly valid
# member of *this* lvstore -- same name, same uuid, readable checkpoint -- it is
# simply no longer the current copy. Every check that existed before the
# incarnation record passes it, after which it replays writes that predate the
# takeover over the top of newer data and forks the segment chain.
#
# What makes it worth a test of its own is that none of the existing guards can
# catch it:
#
#   - the owner marker cannot. Round 3's lvstore is unloaded cleanly first, so
#     there is a release proof and no force is needed by anybody.
#   - force cannot. It means "the other holder is gone", which is true here and
#     says nothing about which disk holds the current data. So force must *not*
#     get past this, and that is asserted separately.
#
# Four steps, in order: the stale device is refused; it is still refused with
# force; the current device still attaches (so the gate is not simply refusing
# everything); and adopt_incarnation is refused for a takeover that has since
# shipped data, but hands back one that failed before changing anything.
# ==========================================================================
echo
echo "[round 4] the superseded device comes back"

if [ "${LVS_EXISTS}" -ne 1 ]; then
	fail "round 4: skipped, round 3 left no attached lvstore"
else
	if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/unload3.err"; then
		fail "round 4: unloading the rebuilt lvstore"
		sed 's/^/       /' "${WORKDIR}/unload3.err"
		exit 1
	fi
	LVS_EXISTS=0
	pass "round 4: round 3's lvstore unloaded cleanly, so its owner marker is released"

	# The old node's disk, brought back into a target that is not holding
	# anything. Registering it as a bdev is all a repaired node would do.
	attach_local_dev "${WAL_FILE2}" "${WAL_BDEV2}" || exit 1

	# ------------------------------------------------------------------
	# [4a] the superseded device is refused
	# ------------------------------------------------------------------
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s"}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
			>/dev/null 2>"${WORKDIR}/attach_stale.err"; then
		fail "round 4: the superseded device attached"
		info "it belongs to the generation round 3 took the lvstore away"
		info "from, so replaying its log overwrites newer data"
		LVS_EXISTS=1
		exit 1
	fi
	if grep -q 'belongs to generation' "${TGT_LOG}"; then
		pass "round 4: $(grep -o 'belongs to generation.*' "${TGT_LOG}" | tail -1)"
	else
		fail "round 4: the attach was refused, but not by the generation check"
		info "something else said no, so this proves nothing about the fence"
		sed 's/^/       /' "${WORKDIR}/attach_stale.err"
	fi
	check_target "round 4, attaching the superseded device" || exit 1

	# ------------------------------------------------------------------
	# [4b] and force does not get past it
	# ------------------------------------------------------------------
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","force":true}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
			>/dev/null 2>"${WORKDIR}/attach_stale_force.err"; then
		fail "round 4: force attached the superseded device"
		info "force answers 'is the other holder gone', not 'is this the"
		info "current copy'. An operator passes it after every crash, so"
		info "it must not be able to do this"
		LVS_EXISTS=1
		exit 1
	else
		pass "round 4: force did not get past the generation check either"
	fi
	check_target "round 4, force-attaching the superseded device" || exit 1

	# ------------------------------------------------------------------
	# [4c] the current device still attaches
	# ------------------------------------------------------------------
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
			>/dev/null 2>"${WORKDIR}/attach_current.err"; then
		fail "round 4: the current device was refused too"
		info "the gate is refusing everything, which proves nothing"
		sed 's/^/       /' "${WORKDIR}/attach_current.err"
		exit 1
	fi
	LVS_EXISTS=1
	pass "round 4: the device that holds the current generation still attaches"
	check_target "round 4, attaching the current device" || exit 1

	# Write F through this generation and let the unload ship it. From here
	# on S3 holds something the superseded device never saw, which is what
	# [4d] needs -- deterministically, not depending on whether round 3's
	# rebuild happened to write anything.
	export_and_connect || exit 1
	if ! dd if="${WORKDIR}/pat_f.bin" of="${NVME_DEV}" bs=1M count=${F_LEN_MB} \
			seek=${F_OFF_MB} oflag=direct conv=fsync status=none \
			2>"${WORKDIR}/dd_wf4.err"; then
		fail "round 4: writing pattern F"
		sed 's/^/       /' "${WORKDIR}/dd_wf4.err"
		exit 1
	fi
	if ! raw_rpc rcow_flush_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/flush_f.err"; then
		fail "round 4: flushing F"
		sed 's/^/       /' "${WORKDIR}/flush_f.err"
		exit 1
	fi
	disconnect_nvme
	${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true
	pass "round 4: wrote F (${F_LEN_MB} MiB @ ${F_OFF_MB} MiB) through the current generation"

	if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/unload4.err"; then
		fail "round 4: unloading the current device again"
		sed 's/^/       /' "${WORKDIR}/unload4.err"
		exit 1
	fi
	LVS_EXISTS=0

	# ------------------------------------------------------------------
	# [4d] adopt_incarnation cannot hand back a takeover that has moved on
	# ------------------------------------------------------------------
	# The generation round 3 created has shipped F. S3 is no longer what the
	# superseded device last saw, and there is no attach that could combine
	# the two -- so the adopt must be refused, and must leave the generation
	# where it was.
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","adopt_incarnation":true,"checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
			>/dev/null 2>"${WORKDIR}/attach_adopt_stale.err"; then
		fail "round 4: adopt_incarnation took a device whose takeover has moved on"
		info "S3 holds F, which that device never saw; attaching it mixes"
		info "two histories instead of discarding one"
		LVS_EXISTS=1
		exit 1
	fi
	if grep -q 'adopt_incarnation=true refused' "${TGT_LOG}"; then
		pass "round 4: $(grep -o 'adopt_incarnation=true refused: [^.]*' "${TGT_LOG}" | tail -1)"
	else
		fail "round 4: the adopt was refused, but not by the adopt check"
		sed 's/^/       /' "${WORKDIR}/attach_adopt_stale.err"
		grep -iE 'generation|incarnation|adopt' "${TGT_LOG}" | tail -10 | \
			sed 's/^/       /'
	fi
	check_target "round 4, adopting a device whose takeover moved on" || exit 1

	# The refusal must not have published anything: the current device is
	# still the current one.
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
			>/dev/null 2>"${WORKDIR}/attach_current2.err"; then
		fail "round 4: the refused adopt changed the current generation"
		sed 's/^/       /' "${WORKDIR}/attach_current2.err"
		exit 1
	fi
	LVS_EXISTS=1
	pass "round 4: the refused adopt left the current device current"
	if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/unload4b.err"; then
		fail "round 4: unloading the current device"
		sed 's/^/       /' "${WORKDIR}/unload4b.err"
		exit 1
	fi
	LVS_EXISTS=0

	# ------------------------------------------------------------------
	# [4e] a takeover that changed nothing can be handed back
	# ------------------------------------------------------------------
	# What can be checked without writing is checked before the generation
	# is published: a rebuild onto a bdev that does not exist must be
	# refused with the current device still current.
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"journal_size_mb":%d,"wal_size_mb":%d}' \
			"${LVS_NAME}" "${BUCKET}" "rb_no_such_bdev" "${CAPACITY_GIB}" \
			"${JOURNAL_MB}" "${WAL_MB}")" \
			>/dev/null 2>"${WORKDIR}/attach_rebuild_nodev.err"; then
		fail "round 4: a rebuild onto a bdev that does not exist succeeded"
		LVS_EXISTS=1
		exit 1
	fi
	check_target "round 4, a rebuild onto a missing bdev" || exit 1
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
			>/dev/null 2>"${WORKDIR}/attach_after_nodev.err"; then
		fail "round 4: a rebuild refused for a missing bdev still retired the current device"
		info "the device check runs before the publish so that this"
		info "cannot happen"
		sed 's/^/       /' "${WORKDIR}/attach_after_nodev.err"
		exit 1
	fi
	LVS_EXISTS=1
	pass "round 4: a rebuild onto a missing bdev is refused before it publishes anything"
	if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
			>/dev/null 2>"${WORKDIR}/unload4c.err"; then
		fail "round 4: unloading the current device"
		sed 's/^/       /' "${WORKDIR}/unload4c.err"
		exit 1
	fi
	LVS_EXISTS=0

	# The case adopt exists for: a rebuild publishes its generation -- which
	# retires the current device on the spot -- and then fails before it has
	# written anything to S3. A capacity too small for the snapshot does
	# that: nothing can tell before the replay that the chunk indexes do not
	# fit. WAL_BDEV2 is the device: it is a generation behind already, so the
	# format destroys nothing [4d] did not already rule out.
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":1,"journal_size_mb":%d,"wal_size_mb":%d}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}" \
			"${JOURNAL_MB}" "${WAL_MB}")" \
			>/dev/null 2>"${WORKDIR}/attach_rebuild_fail.err"; then
		fail "round 4: a rebuild with a capacity too small for the snapshot succeeded"
		LVS_EXISTS=1
		exit 1
	fi
	pass "round 4: a rebuild with too small a capacity failed part way"
	check_target "round 4, the failed rebuild" || exit 1

	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s"}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
			>/dev/null 2>"${WORKDIR}/attach_after_failed.err"; then
		info "round 4: the failed rebuild did not retire the current device;"
		info "nothing is left for adopt to hand back, so [4e] proves nothing"
		fail "round 4: expected the failed rebuild to have published a generation"
		LVS_EXISTS=1
		exit 1
	fi
	pass "round 4: the failed rebuild had already retired the current device"
	check_target "round 4, attaching after the failed rebuild" || exit 1

	ADOPT_LOG_MARK="$(stat -c %s "${TGT_LOG}" 2>/dev/null || echo 0)"
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","adopt_incarnation":true,"checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
			>/dev/null 2>"${WORKDIR}/attach_adopt.err"; then
		fail "round 4: adopt_incarnation did not take back a device whose takeover changed nothing"
		info "without it a failed rebuild strands the lvstore: the device"
		info "it retired holds everything, and nothing can attach it"
		sed 's/^/       /' "${WORKDIR}/attach_adopt.err"
		grep -iE 'generation|incarnation|adopt' "${TGT_LOG}" | tail -10 | \
			sed 's/^/       /'
		exit 1
	fi
	LVS_EXISTS=1
	pass "round 4: adopt_incarnation took the device back"
	if tail -c "+$((ADOPT_LOG_MARK + 1))" "${TGT_LOG}" | \
			grep -q 'recording the segment chain end'; then
		pass "round 4: the adopt recorded its own takeover baseline before shipping"
	else
		fail "round 4: the adopt did not record where the segment chain ended"
		info "without it the device this adopt retired could never be"
		info "checked, and so never adopted back in turn"
	fi
	check_target "round 4, adopting the device back" || exit 1

	# Nothing may have been lost or mixed in: everything this device held
	# reads back exactly, F included.
	export_and_connect || exit 1
	verify_region f_adopted "${F_OFF_MB}" "${F_LEN_MB}" "${F_HASH}" || true
	verify_region d_tail_adopted "${D_TAIL_OFF_MB}" "${D_TAIL_LEN_MB}" \
		"${D_TAIL_HASH}" || true
	verify_region ab_adopted "${A_OFF_MB}" "${A_LEN_MB}" "${AB_HASH}" || true
	check_target "round 4, verifying the adopted device" || exit 1
	disconnect_nvme
	${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true

	if [ "${LVS_EXISTS}" -eq 1 ]; then
		if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
				>/dev/null 2>"${WORKDIR}/unload5.err"; then
			fail "round 4: unloading the adopted device"
			sed 's/^/       /' "${WORKDIR}/unload5.err"
		else
			LVS_EXISTS=0
		fi
	fi

	# The adopted device is the current one now -- an ordinary attach takes
	# it, no flag needed -- and the device round 3 superseded is two
	# takeovers behind, which the bucket cannot check an adopt against.
	if [ "${LVS_EXISTS}" -eq 0 ]; then
		if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","checkpoint_interval_sec":3600}' \
				"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
				>/dev/null 2>"${WORKDIR}/attach_adopted_plain.err"; then
			fail "round 4: the adopted device does not attach the ordinary way"
			sed 's/^/       /' "${WORKDIR}/attach_adopted_plain.err"
			exit 1
		fi
		pass "round 4: the adopted device is the current generation"
		if ! raw_rpc rcow_unload_lvstore "$(printf '{"lvs_name":"%s"}' "${LVS_NAME}")" \
				>/dev/null 2>"${WORKDIR}/unload6.err"; then
			fail "round 4: unloading the adopted device"
			sed 's/^/       /' "${WORKDIR}/unload6.err"
			exit 1
		fi

		# WAL_BDEV2 was formatted by the failed rebuild above, so it no
		# longer says which generation it was -- which is refused too,
		# for the reason a formatted device should be: there is no
		# takeover recorded on it to hand back.
		ADOPT2_LOG_MARK="$(stat -c %s "${TGT_LOG}" 2>/dev/null || echo 0)"
		if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","adopt_incarnation":true}' \
				"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
				>/dev/null 2>"${WORKDIR}/attach_adopt_twice.err"; then
			fail "round 4: adopted a device that is not a generation behind"
			LVS_EXISTS=1
			exit 1
		fi
		if tail -c "+$((ADOPT2_LOG_MARK + 1))" "${TGT_LOG}" | \
				grep -q 'nothing to adopt -- this disk records no generation at all'; then
			pass "round 4: a device the current generation did not retire cannot be adopted"
		else
			fail "round 4: the adopt was refused, but not for the device's generation"
			sed 's/^/       /' "${WORKDIR}/attach_adopt_twice.err"
		fi
		check_target "round 4, adopting a device that is not one behind" || exit 1
	fi

	# An operator who passes both is asking for two different things, and
	# being told so beats having one of them silently win.
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"adopt_incarnation":true}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}" "${CAPACITY_GIB}")" \
			>/dev/null 2>"${WORKDIR}/attach_both.err"; then
		fail "round 4: rebuild_from_s3 together with adopt_incarnation was accepted"
		LVS_EXISTS=1
	else
		pass "round 4: rebuild_from_s3 together with adopt_incarnation is refused"
	fi
	check_target "round 4, the contradictory flag pair" || exit 1
fi

# ==========================================================================
# Round 5: the ring the rebuild does not format
#
# A rebuild declares the local device non-authoritative and formats it. The
# shared write-back ring is not on that device -- it is in shared memory, and it
# outlives the process that crashed. Nothing further down the chain turns it
# away: it carries no generation for the incarnation gate to compare, and the
# rebuilt lvstore keeps the uuid the ring was bound to, so the write-back
# layer's own -EXDEV check sees a match. Records still in it get recovered into
# the rebuilt lvstore as though S3 had held them all along.
#
# That is why round 3 is not already this test. Round 3 flushes before the kill,
# so its ring drains and the question never arises. Here the kill lands with
# records still in it, which is the state an operator actually reaches for a
# rebuild in: same node, crashed, nothing flushed.
#
# force is passed at the refusal step on purpose. The crash leaves the owner
# marker, so a rebuild needs force to get past it -- and force must still not
# get past *this*: it asserts the other holder is gone, which says nothing about
# writes this node is the sole holder of.
# ==========================================================================
echo
echo "[round 5] a rebuild must not absorb this node's unflushed write-back records"

if [ "${LVS_EXISTS}" -eq 1 ]; then
	fail "round 5: skipped, round 4 left an lvstore attached"
else
	# Round 4's adopt made WAL_BDEV3 the current generation again, so it is
	# the device an ordinary attach accepts -- and, after the kill, the one
	# this node's operator would rebuild onto.
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}")" \
			>/dev/null 2>"${WORKDIR}/attach_r5.err"; then
		fail "round 5: attaching the current device"
		sed 's/^/       /' "${WORKDIR}/attach_r5.err"
		exit 1
	fi
	LVS_EXISTS=1
	pass "round 5: attached the current device"

	export_and_connect || exit 1

	# Write without flushing. The data is acknowledged to the host and sits
	# in the ring; the 3600 s checkpoint interval keeps anything from
	# draining it behind our back.
	if ! dd if="${WORKDIR}/pat_e.bin" of="${NVME_DEV}" bs=1M count=${E_LEN_MB} \
			seek=${E_OFF_MB} oflag=direct conv=fsync status=none \
			2>"${WORKDIR}/dd_w5.err"; then
		fail "round 5: writing without flushing"
		sed 's/^/       /' "${WORKDIR}/dd_w5.err"
		exit 1
	fi
	pass "round 5: wrote ${E_LEN_MB} MiB and deliberately did not flush"
	check_target "round 5, writing before the kill" || exit 1

	disconnect_nvme
	${RPC} nvmf_delete_subsystem "${NQN}" >/dev/null 2>&1 || true

	kill -KILL "${TGT_PID}" 2>/dev/null
	wait "${TGT_PID}" 2>/dev/null || true
	TGT_PID=""
	LVS_EXISTS=0

	# The precondition, asserted rather than assumed. If the ring drained
	# anyway the rest of this round would be testing nothing, and a failure
	# below would send the reader after the wrong thing.
	R5_RING="$(ring_state)"
	if [ "${R5_RING}" = "nonempty" ]; then
		pass "round 5: the ring survived the kill with records still in it"
	else
		fail "round 5: the ring is '${R5_RING}', so this round cannot test what it is for"
		info "something drained it before the kill; the checks below would"
		info "pass for the wrong reason"
	fi

	start_target || exit 1
	add_s3_config || exit 1
	attach_local_dev "${WAL_FILE3}" "${WAL_BDEV3}" || exit 1

	# ------------------------------------------------------------------
	# [5a] refused while the records exist -- force included
	# ------------------------------------------------------------------
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"journal_size_mb":%d,"wal_size_mb":%d,"force":true}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}" "${CAPACITY_GIB}" \
			"${JOURNAL_MB}" "${WAL_MB}")" \
			>/dev/null 2>"${WORKDIR}/attach_wb_refuse.err"; then
		fail "round 5: the rebuild absorbed this node's unflushed records"
		info "those writes were acknowledged to the host and never reached"
		info "S3, so the rebuilt lvstore now contains data that the"
		info "rebuild's own premise says is not authoritative"
		LVS_EXISTS=1
		exit 1
	fi
	if grep -q 'write-back ring still' "${TGT_LOG}"; then
		pass "round 5: refused, and force did not cover it"
		info "$(grep -o "refusing to rebuild from S3.*" "${TGT_LOG}" | tail -1)"
	else
		fail "round 5: the rebuild was refused, but not by the write-back check"
		info "something else said no, so this proves nothing"
		sed 's/^/       /' "${WORKDIR}/attach_wb_refuse.err"
	fi
	check_target "round 5, the refused rebuild" || exit 1

	# The ring must still be there: a refusal that consumed what it was
	# protecting would be worse than no refusal at all.
	if [ "$(ring_state)" = "nonempty" ]; then
		pass "round 5: the refusal left the records intact"
	else
		fail "round 5: the refusal destroyed the records it exists to protect"
	fi

	# ------------------------------------------------------------------
	# [5b] discard_writeback is refused on an ordinary attach
	# ------------------------------------------------------------------
	# An ordinary attach replays the ring instead of discarding it, so the
	# flag would do the opposite of what the operator asked. Refused rather
	# than ignored.
	if raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","discard_writeback":true}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV2}")" \
			>/dev/null 2>"${WORKDIR}/attach_wb_plain.err"; then
		fail "round 5: discard_writeback was accepted on an ordinary attach"
		LVS_EXISTS=1
		exit 1
	else
		pass "round 5: discard_writeback is refused without rebuild_from_s3"
	fi
	check_target "round 5, discard_writeback on a plain attach" || exit 1

	# ------------------------------------------------------------------
	# [5c] and it is the way past, when meant
	# ------------------------------------------------------------------
	if ! raw_rpc rcow_attach_lvstore "$(printf '{"lvs_name":"%s","namespace":"%s","wal_bdev":"%s","rebuild_from_s3":true,"capacity_gib":%d,"journal_size_mb":%d,"wal_size_mb":%d,"force":true,"discard_writeback":true,"checkpoint_interval_sec":3600}' \
			"${LVS_NAME}" "${BUCKET}" "${WAL_BDEV3}" "${CAPACITY_GIB}" \
			"${JOURNAL_MB}" "${WAL_MB}")" \
			>/dev/null 2>"${WORKDIR}/attach_wb_discard.err"; then
		fail "round 5: discard_writeback did not get the rebuild through"
		info "without it a crashed node cannot be rebuilt at all until"
		info "something else disposes of the ring"
		sed 's/^/       /' "${WORKDIR}/attach_wb_discard.err"
		grep -iE 'write-back|discard' "${TGT_LOG}" | tail -10 | \
			sed 's/^/       /'
	else
		LVS_EXISTS=1
		pass "round 5: discard_writeback let the rebuild proceed"
	fi
	check_target "round 5, the authorised rebuild" || exit 1

	if [ "${LVS_EXISTS}" -eq 1 ]; then
		R5_AFTER="$(ring_state)"
		if [ "${R5_AFTER}" = "absent" ] || [ "${R5_AFTER}" = "empty" ]; then
			pass "round 5: the discarded ring is gone (${R5_AFTER})"
		else
			fail "round 5: the ring still holds records after the discard"
			info "the rebuild went ahead, so those records are now at risk"
			info "of being recovered into it by a later attach"
		fi
	fi
fi

# ==========================================================================
# [6] Log inspection
# ==========================================================================
echo
echo "[6] checking the last round's log"

if grep -qiE 'assert|Segmentation|CRC mismatch' "${TGT_LOG}"; then
	fail "asserts, crashes or CRC failures in the log"
	grep -iE 'assert|Segmentation|CRC mismatch' "${TGT_LOG}" | \
		head -5 | sed 's/^/       /'
else
	pass "no asserts, crashes or CRC failures"
fi

# A rebuild reads objects the checkpoint and the segments name. A 404 among them
# is the defect this suite exists for, and it matters most here: this log is the
# rebuild that followed a *kill*, where nothing drained the shipper. It would
# otherwise be buried in a run that looks successful.
MISSING="$(grep -ciE 'HTTP 404|NoSuchKey' "${TGT_LOG}" || true)"
if [ "${MISSING}" -eq 0 ]; then
	pass "no object the post-crash rebuild asked for was missing"
else
	fail "${MISSING} log line(s) report a missing object"
	info "an object the chunk map in S3 names was deleted before S3 held"
	info "the mapping that replaced it -- the retire barrier did not hold"
	grep -iE 'HTTP 404|NoSuchKey' "${TGT_LOG}" | head -5 | sed 's/^/       /'
fi

echo
echo "=== result: ${PASS} passed, ${FAIL} failed ==="
[ "${FAIL}" -eq 0 ] || exit 1
exit 0
