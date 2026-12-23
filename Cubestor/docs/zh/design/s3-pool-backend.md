# CubeBlock（本地 4K 块池 + 纯 S3 后端）详细设计与实现方案

## 1. 背景与设计目标

现有跨机存储方案中：
- **XFS + JuiceFS（现有 Cubestor Overlay）** 依赖每节点常驻 FUSE 守护进程与外部元数据集群（Redis / PostgreSQL / TiKV），本地层与共享层被绑定在同一套可变文件格式上，且无法直接使用云主机裸 NVMe 本地盘。
- **CubeS3lvol** 在 S3 上自建了分布式 WAL、跨节点高频租约心跳与全量数据解耦（`decouple`），常驻内存/CPU 开销高，状态机复杂且在解耦窗口期与快照操作互斥。
- **OverlayBD 类多层栈** 每次暂停封存叠一层只读索引，长生命周期沙箱多轮 Pause/Resume 后层深持续增长。

**CubeBlock** 的设计目标是在不引入任何外部元数据库与分布式文件系统的前提下，用一套自包含的单机引擎 + 纯 S3 对象协议同时覆盖单机极速生命周期与跨机增量迁移：

1. **极简外部依赖**：全系统仅包含单机守护进程 `cubestord`（配套命令行 `cubestorcli`）、本地存储（裸块设备如 `/dev/nvme1n1` 或 XFS/ext4 上的单个预分配文件）与远端对象存储（S3 / COS / MinIO）。无 FUSE、无 Redis/MySQL/PG 存储表、无跨节点 RPC。
2. **原生 4Kn 块接口**：优先通过自研分片 `io_uring` + `ublk`（Linux 6.6+，`UBLK_F_USER_COPY` + `UBLK_F_USER_RECOVERY_REISSUE`）导出 `logical_block_size = 4096` 块设备，低版本内核回退至本机环回 NVMe/TCP（LBAF 4096B），从入口消除非 4 KiB 对齐的子页 RMW。
3. **O(1) 快照与恒定单跳读**：所有运行卷与快照均持有自包含二层 CoW 页表，快照链扁平化为对不可变数据段（`Segment`）的多对多引用；无论迭代多少代，本机与跨机读路径恒为一次查表。
4. **严格的断电与异常恢复保证**：支持宿主机突然掉电、内核崩溃、`cubestord` 进程 `SIGKILL`、S3 上传中断、GC 崩溃及宿主机长时间断网/挂起恢复，保证**不串块、不读未刷盘脏指针、不泄漏物理空间、不误删存活远端对象**。

---

## 2. 总体架构

```text
Guest / Cloud Hypervisor (rootfs 块盘, memory 内存盘)
       │  4Kn 块请求 (READ / WRITE / FLUSH / DISCARD / WRITE_ZEROES)
       │  /dev/ublkbN (默认) 或 /dev/nvmeXn1 (老内核回退)
       ▼
┌──────────────────────────────────────────────────────────────────────┐
│ cubestord (宿主机单进程守护)                                          │
│  ├─ 前端层: 分片 io_uring ublk Worker Pool (支持 USER_RECOVERY 接管)   │
│  ├─ 页表层: 每卷自包含二层 CoW 页表 (L1 -> Arc<L2Page>, 64-bit PTE)    │
│  ├─ 段缓存: 本地不可变段表 (LOCAL_PINNED | CACHED_EVICTABLE) + 帧 LRU  │
│  ├─ 恢复层: 双槽 Superblock/Checkpoint + 4K 分块环形 WAL + pending_free│
│  └─ 块池层: pool_fd (裸块设备或单一大文件, 统一缓冲 pread/pwrite)      │
└───────────────────────────────┬──────────────────────────────────────┘
                                │ HTTPS (PUT / GET / Range GET / DELETE / LIST)
                                │ 条件写 (If-Match / If-None-Match)
                                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ S3 Bucket (纯对象自治，无外部数据库)                                   │
│  ├─ segments/<seg_uuid>                      (不可变 64KiB zstd 帧段) │
│  ├─ manifests/<manifest_uuid>.zst            (不可变自包含扁平页表)    │
│  ├─ refs/snapshots/<snap_id>                 (可变快照入口指针)        │
│  └─ roots/nodes/<node_id>-<session_uuid>-<seq>.json (不可变租约版本)  │
└──────────────────────────────────────────────────────────────────────┘
```

### 核心不变量（Invariants）

1. **先数据后指针（Write-Ahead Data, Logged Pointer）**：任何 `PTE` 变更写入 WAL 前，其指向的目标 `blk_id` 数据必须已在 `pool_fd` 完成 `pwrite` 与 `fdatasync`。
2. **可变块全局独占（Mutable Exclusivity）**：任意时刻，任意物理块 `blk_id` 至多被一个卷标记为 `LOCAL_MUTABLE`，或归属于唯一一个不可变段槽位 `(seg_uuid, slot)`；重启恢复时若检测到同一 `blk_id` 被重复认领，立即触发 Fail-Stop 拒绝挂载。
3. **先落盘解绑后重用（Delayed Block Reuse）**：凡是曾进入持久化 Checkpoint 或 WAL 的 `blk_id`，在释放后严禁立即归还内存 `alloc_bitmap`，必须进入 `pending_free` 队列，直至记录该解绑动作的 WAL 序号完成 `fdatasync` 后方可重分配。
4. **不可变远端对象（Write-Once S3 Content）**：`segments/*`、`manifests/*` 和每一代 `roots/nodes/*` 都不原地修改；快照入口使用可变的 `refs/snapshots/*` 指针。

---

## 3. 本地存储布局与内存数据结构

### 3.1 本地块池（`pool_fd`）磁盘布局

`pool_fd` 可以是裸 NVMe 分区/磁盘或本地文件系统上的单个预分配文件（初始化时 `fallocate` 或按块设备容量对齐）。所有区域按 4 KiB 边界对齐，**全程统一使用带内核 Page Cache 的缓冲 `pread` / `pwrite`，严禁混用 `O_DIRECT`**（确保 x86_64 4K 页与 ARM64 64K 页下内核 Folio 锁的一致性，并让同机多沙箱自动共享只读块的内核页缓存）。

```text
Offset 0
├── [0 .. 4 KiB)             Superblock Slot A
├── [4 KiB .. 8 KiB)         Superblock Slot B
├── [8 KiB .. 64 KiB)        保留对齐区
├── [64 KiB .. 64 MiB+64KiB) Checkpoint Slot A (64 MiB)
├── [64 MiB+64KiB .. 128MiB+)Checkpoint Slot B (64 MiB)
├── [128 MiB+ .. 160 MiB+)   CleanShutdownCache 区 (32 MiB，仅优雅停机有效)
├── [160 MiB+ .. 416 MiB+)   定长环形 PTE WAL 区 (默认 256 MiB，4KiB 日志块)
└── [data_region_off .. End) 4 KiB 物理数据槽区: blk_id = 0 .. total_blocks - 1
                             物理偏移 = data_region_off + blk_id * 4096
```

#### Superblock 结构（4096 字节，小端序）

```rust
#[repr(C)]
pub struct Superblock {
    pub magic: [u8; 8],               // b"CBPOOL01"
    pub version: u32,                 // 1
    pub block_size: u32,              // 固定 4096
    pub pool_uuid: [u8; 16],          // 块池唯一标识
    pub sb_gen: u64,                  // 单调递增代数，恢复时取 CRC 合法且 sb_gen 最大者
    pub total_blocks: u64,            // 数据槽总数
    pub data_region_offset: u64,      // 数据区起始字节偏移
    pub ckpt_slot: u8,                // 当前生效 Checkpoint 槽: 0 (A) 或 1 (B)
    pub clean_shutdown: u8,           // 1 = CleanShutdownCache 有效; 运行期置 0
    pub reserved0: [u8; 6],
    pub ckpt_offset: u64,             // 生效 Checkpoint 槽起始偏移
    pub ckpt_byte_len: u64,           // Checkpoint 有效字节长度
    pub ckpt_crc32c: u32,             // Checkpoint 内容整体 CRC32C
    pub reserved1: u32,
    pub ckpt_wal_seq: u64,            // 该 Checkpoint 已吸收的最大 WAL 块序号
    pub wal_region_offset: u64,       // 环形 WAL 起始偏移
    pub wal_region_bytes: u64,        // 环形 WAL 总字节数 (4096 整数倍)
    pub wal_head_offset: u64,         // 重放起点在 WAL 区内的相对偏移
    pub s3_session_uuid: [u8; 16],    // 当前节点 S3 会话租约 UUID
    pub s3_root_etag_len: u16,
    pub s3_root_etag: [u8; 126],      // 最近持久化的 <16 位十六进制 seq>|<ETag>
    pub padding: [u8; 3808],
    pub sb_crc32c: u32,               // 覆盖前 4092 字节的 CRC32C
}
```

### 3.2 内存分配器与 `pending_free` 队列

**磁盘上不持久化空闲块位图**，彻底消除位图损坏或崩溃漏块风险：

- `alloc_bitmap: Vec<AtomicU64>`：内存常驻，1 bit 代表 1 个 4 KiB 槽（`1` = 已占用，`0` = 空闲）。2 TiB 块池共 $5.36 \times 10^8$ 块，仅占 **64 MiB** 内存，附带按 2 MiB 分组的空闲计数索引以加速顺序分配。
- `pending_free: VecDeque<(u64 /* release_wal_seq */, Vec<u32 /* blk_id */>)>`：存放已从页表或本地段解绑、但对应 WAL 尚未落盘的物理块。仅当 `durable_wal_seq >= release_wal_seq` 时，后台刷盘回调才将这批 `blk_id` 在 `alloc_bitmap` 中清零释放。

### 3.3 64 位 PTE 与二层 CoW 页表

每个运行卷（`Volume`）与本地快照（`LocalSnap`）均持有**完整、自包含**的逻辑页表，无父卷回溯链：

```text
63    62 61                           30 29                            0
┌───────┬───────────────────────────────┬──────────────────────────────┐
│  Tag  │         High Payload          │         Low Payload          │
└───────┴───────────────────────────────┴──────────────────────────────┘
Tag = 00: ZERO          整字为 0（从未写入，或已被 DISCARD / WRITE_ZEROES 置零）
Tag = 01: LOCAL_MUTABLE bits [47:0] = blk_id（本卷独占可变块，同代覆盖写原地落盘）
Tag = 10: IMMUTABLE     bits [61:30] = local_seg_id: u32, bits [29:0] = slot: u30
```

- **`L2Page`（4 KiB）**：含 `entries: [u64; 512]`，覆盖连续 **2 MiB**（$512 \times 4\text{ KiB}$）逻辑空间，以 `Arc<L2Page>` 在同源卷与快照间共享。只给出现过 `LOCAL_MUTABLE` 的 2 MiB 窗口分配；尚未写过的远端区间不展开。
- **`L1Table`**：`Vec<Option<Arc<L2Page>>>`。64 GiB 虚拟盘含 $32,768$ 项（256 KiB）。`None` 表示这个 2 MiB 窗口没有本地页表，读路径再去查 `ExtentRun`。
- **`extents`**：`Arc<Vec<ExtentRun>>`，按 `start_page` 升序。`Attach` 直接装入清单里的 run。查页时先看 `L1[P >> 9]`，命中则用 PTE；`L1` 为 `None` 时二分查找 run，命中得到 `IMMUTABLE(seg, slot)`，两边都未命中就是 `ZERO`。本机克隆共享这棵 `Arc`，有写入时再 `make_mut`。
- **`mutable_l1_bits`**：每运行卷一张位图（64 GiB 盘仅占 **4 KiB**），第 $i$ 位为 `1` 表示 `L1[i]` 中存在至少一个 `LOCAL_MUTABLE` 页。快照封存时通过 `tzcnt` 仅扫描置位槽位，复杂度严格为 $O(\text{本代脏页数})$。
- **并发锁模型**：
  - `Engine::meta`、`Volume::table` 与 `vol.page_locks: [RwLock<()>; 1024]` 均采用读写锁：并发读仅持共享读锁（不可变帧进一步通过无锁 `FrameReadGuard` + 128 KiB 合并读绕过页锁），写/分配持独占写锁以串行化同一逻辑页的修改；
  - `vol.seal_rwlock: RwLock<()>`：普通写/置零持读锁，快照封存/克隆持写锁。

### 3.4 本地段表（`LocalSegmentTable`）与帧级 LRU

`cubestord` 维护进程级 `local_seg_id: u32 <-> seg_uuid: u128` 驻留表。每个段包含 $1 \le K \le 16384$ 页（上限 **64 MiB**），每 **16 页（64 KiB）** 组成一个 `Frame`（尾帧可不足 16 页）：

- **`LOCAL_PINNED` 状态（`s3_uploaded == false`）**：
  - 本机快照刚封存产生、尚未发布到 S3 的段；
  - **显式持久化段集合维护 `local_pin_refs`**：由于本机克隆只做 $O(1)$ 的 `L1` 数组拷贝而不扫描 `L2Page`，每个 `Volume` 与 `LocalSnap` 必须在元数据（含 Checkpoint 与 WAL）中显式维护 `pinned_local_segs: BTreeSet<local_seg_id>`（克隆时原样继承并对集合内所有段原子递增 `local_pin_refs`；仅在卷/本地快照销毁或段转为 `CACHED_EVICTABLE` 时递减），杜绝因漏计子克隆引用而在删父卷/父快照时提前释放物理块；
  - 全部 `Frame` 的 `blk_id` 常驻本地且写入 Checkpoint，**禁止参与 LRU 淘汰**。若上传前 `local_pin_refs` 归零，必须写入 `WAL_DROP_LOCAL_SEG` 批次并通过 `pending_free` 延迟回收全部块；**严禁对仍处于 `ATTACHED` 挂载状态的卷执行 `DeleteVolume`（直接返回 `EBUSY`）**。
- **`CACHED_EVICTABLE` 状态（`s3_uploaded == true`）**：
  - 已在 S3 存在完整对象的段；
  - 从 S3 回填的帧一次分配连续的 `1..=16` 个槽，只记录 `Resident { start_blk: u32, page_len: u8, reader_count, clock_bit }`。物理偏移是 `data_region_off + (start_blk + i) * 4096`。本机封存后原地留下的帧块号不一定连续，这种帧保留 `blk_ids: [u32; 16]`，等被淘汰再从 S3 拉回时改成 `start_blk` 形式；
  - **注意：`reader_count` 在 `LOCAL_PINNED` 与 `CACHED_EVICTABLE` 两种状态下统一生效**——任何 `IMMUTABLE` 读必须在段表锁内先递增 `reader_count` 再解锁执行 `pread`，防止读线程刚判定为 `LOCAL_PINNED` 准备 `pread` 的瞬间，后台 `Publish` 将该段降级为 `CACHED_EVICTABLE` 并被时钟扫描立即回收重分配；
  - 淘汰用时钟扫描，不给每帧挂链表节点。扫描位为 `0` 且 `reader_count == 0` 的帧可以释放；访问时把扫描位置 `1`。**不进入 Crash Checkpoint**（仅在优雅停机时写入 `CleanShutdownCache`），因此运行期回收冷帧时**无需写 WAL**，直接把这一段连续槽或原来的 `blk_ids` 还回 `alloc_bitmap`，彻底杜绝掉电重放时的物理块双重引用。

### 3.5 页表与帧表的内存上限

8 字节 PTE 已经是随机可变页的下限：8 TiB 池有 \(2^{31}\) 个槽，块号要 31 位，再加上标记位，放不进 4 字节。客户机内存这类随机写对不上连续的物理块，也不能收成 run。位图是每槽 1 bit，8 TiB 池 256 MiB，写满以后没有更短的表示。

能减的是两类冷元数据：

1. **未写过的远端区间留在 `ExtentRun` 里。** 一条 20 字节。4 TiB 按 64 MiB 一段切，大约 6 万条，不到 2 MiB。第一次写进某个 2 MiB 窗口时，才按该窗口覆盖到的 run 填一张 `L2Page`，再改被写的那一页。快照封存把窗口里的 `LOCAL_MUTABLE` 全部翻成 `IMMUTABLE` 之后，若这张 `L2Page` 的 `strong_count == 1`，把它收成 run 并释放这 4 KiB。Checkpoint 只保存 run 和仍然展开的 L2。
2. **回填帧只存起始块号。** 每帧 4 字节，再加一比特时钟标记。1 TiB 连续缓存的帧表约 64 MiB。封存时直接接管的旧块不搬移，所以这种帧仍是最多 16 个 `u32`；1 TiB 这种帧约 1 GiB。淘汰后重新从 S3 拉回，就回到起始块号形式。

按这个记账，8 TiB 池里 4 TiB 仍是可变页、4 TiB 是连续回填的已上传缓存时，大约是 8 GiB 页表 + 不到 1 GiB 帧表和位图缓冲，合计约 **10 GiB**。若已上传的那 4 TiB 还是封存时留下的不连续块，帧表约 4 GiB，合计约 **13 GiB**。

---

## 4. 远端 S3 对象格式与布局

### 4.1 数据段对象 `segments/<seg_uuid>`

单对象最大 64 MiB 原始数据，内部按 64 KiB（16 页）独立压缩为 zstd Frame，兼顾高压缩率（尤其针对 `memory` 卷零页/重复页）与单次 `Range GET` 随机读取：

```text
┌────────────────────┬────────────────────┬─────┬───────────────────────┬────────────────┐
│ Compressed Frame 0 │ Compressed Frame 1 │ ... │ Frame Offset Dir      │ Segment Footer │
│ (zstd, <=16 pages) │ (zstd, <=16 pages) │     │ [u32_le; frame_count] │ (32 Bytes)     │
└────────────────────┴────────────────────┴─────┴───────────────────────┴────────────────┘
Footer (32B):
  - dir_offset: u64      (Frame Offset Dir 起始字节偏移)
  - page_count: u32      (总逻辑页数 1..=16384)
  - frame_count: u32     (总帧数 = ceil(page_count / 16))
  - dir_crc32c: u32      (目录区 CRC32C)
  - magic_ver: [u8; 8]   (b"CBSEG001")
  - footer_crc32c: u32
```
每个压缩帧末尾附 4 字节解压前/后校验 CRC32C，损坏数据在解压时立即检出。

### 4.2 快照清单对象 `manifests/<manifest_uuid>.zst`

完整、扁平、自包含的卷映像描述文件，zstd 压缩存储：
1. **Header**：`magic = b"CBMAN001"`、`manifest_uuid: u128`、`virtual_size: u64`、`block_size = 4096`、`created_unix_sec: u64`。
2. **Segment Directory**：数组 `Vec<SegEntry>`，每项含：
   - `seg_uuid: u128`
   - `page_count: u32`
   - `frame_end_offsets: Vec<u32>`（内联帧边界偏移表！目标节点加载 `Manifest` 后，冷读任意一帧直接算出 `[start, end)` 发**单次** S3 `Range GET`，无需先读段尾 Footer）。
3. **Extent Runs**：按逻辑页升序排列的非零区间数组 `Vec<ExtentRun>`：
   - `(start_page: u64, page_len: u32, seg_idx: u32, start_slot: u32)`（20 字节一条；未覆盖到的间隙天然表示 `ZERO` 页）。

### 4.3 快照引用指针 `refs/snapshots/<snap_id>`

小 JSON 对象（`< 256B`），作为对外业务 ID 到不可变 `manifest_uuid` 的唯一可变绑定：
```json
{
  "snap_id": "tpl-xxx-rootfs",
  "manifest_uuid": "0193e4a2-7c81-7b10-9a21-3f88c9012a11",
  "virtual_size": 68719476736,
  "updated_at": 1797926400
}
```

### 4.4 节点会话根租约 `roots/nodes/<node_id>-<session_uuid>-<seq>.json`

`node_id` 不由 CubeBlock 生成，直接使用 `cubelet` 启动时解析出的 `InstanceID`（`Cubelet/pkg/utils/cloud.go` 的 `resolveHostIdentity`），与控制面登记的节点是同一个字符串。优先级：

1. `CUBE_SANDBOX_NODE_ID`（Kubernetes Helm 默认注入 `spec.nodeName`）；
2. 否则 `CUBE_SANDBOX_NODE_IP`（一键安装 / systemd 默认，静态 IP 即节点 ID）；
3. 否则本机探测到的非回环 IPv4（默认路由网卡，其次出站探测，再次第一个非回环地址）。

对象键里的 `<node_id>` 原样使用该字符串，且不得包含 `/`。它只标明会话属于哪台机器，不参与垃圾回收判定。进程重启后只要上述来源不变，`node_id` 就不变；落到第 3 级时，换 IP 会变成另一个节点身份。

每次启动使用新的 UUIDv4 作为 `session_uuid`，避免崩溃前已写入 S3、但未持久化到 Superblock 的后续版本发生键冲突。旧 token 只用于证明租约连续性：旧版本的键、ETag、节点、会话和序号必须匹配，服务端年龄小于 90 分钟，且 `active_manifests` 覆盖恢复出的全部依赖。否则执行第 6 节的重新校验。

节点每 **10 分钟**续租，新增 Pin 时立即写新版本。`seq` 从 1 开始，键中编码为 16 位十六进制。写入只允许创建新键（S3 `If-None-Match: *`，COS 见 7.1），**续租和停机都不删除旧版本**。只有 GC 可以清理年龄达到 2 小时的版本。这样 GC 在 `LIST` 之后发生续租，仍可 `GET` 已列出的有效版本。代价是 GC 需要扫描保留期内的历史版本，删除本地引用后也不会立即回收。

`active_manifests` 覆盖本机通过校验的卷、本地快照和在途操作的依赖，包括本地已上传段持久化的 `origin_manifest_uuid`。新提交的依赖先合并再释放在途 Pin；定期续租时按最新元数据重新计算。`recent_manifests` 按单调时钟保留 1 小时；已发布的不可变版本仍按各自的 2 小时 TTL 回收。

`session_uuid` 同时标识在途操作所属的会话。正常续租和重试隔离来源只推进 `lease_seq`；租约中断后重建会更换 UUID，只恢复重新校验通过的持久依赖，不继承旧的在途 Pin 和 recent 列表。旧任务的清理动作不能减少新会话中同一清单的 Pin 计数。

仅当新版本的 `active ∪ recent` 包含上一版的全部 Pin，才继承上一版的 `covers_from`；否则将下界重置为当前序号。该字段证明同一会话内 `[covers_from, lease_seq]` 的 Pin 都被本版覆盖，不授权提前删除任何版本。`partial = true` 表示有来源被隔离，重启时不能凭这份 token 直接解除隔离。
```json
{
  "node_id": "10.0.1.12",
  "session_uuid": "8b4e1190-33d1-4a07-bc91-00129fa81102",
  "lease_seq": 42,
  "covers_from": 39,
  "partial": false,
  "active_manifests": ["0193e4a2-7c81-7b10-9a21-3f88c9012a11"],
  "recent_manifests": [
    { "manifest_uuid": "0193e490-1100-7a00-8000-112233445566", "retired_at_mono_elapsed_sec": 420 }
  ]
}
```

---

## 5. 核心数据面与生命周期流程

### 5.1 4Kn 读写、覆盖写与置零路径

前端打开后端会话后查询 `SessionInfo.min_block`，校验容量和传输上限。CubeBlock 返回 4096，NVMe 据此设置 LBAF、命名空间容量并换算命令偏移和长度；NBD 在 `NBD_INFO_BLOCK_SIZE` 中协商最小块，`ublk` 设置 `logical_bs_shift = 12`（内核 ABI 的 sector 仍按 512 字节计）。后端检查 `offset % 4096 == 0 && len % 4096 == 0`。其他返回 512 的后端保持原有逻辑块大小。

`cubestorcli attach` 在设置回收标志和连接内核 NBD 设备前校验块大小。`--blocksize` 必须是协商最小块的整数倍、不超过传输上限，且能整除导出容量；不能用 `--blocksize 512` 覆盖 4Kn 后端的要求。

1. **读逻辑页 `P`（含页锁保护与相邻压缩帧合并预读）**：
   - 短暂持 `vol.page_locks[P % 1024]` 读取 `L1[P >> 9]`。`L1` 为 `None` 时二分查找 `extents`：命中则按 `IMMUTABLE(seg, slot)` 往下走，未命中则释放页锁并填零返回。`L1` 已展开时：
     - 若 `PTE == ZERO`：释放页锁，直接填零返回；
     - 若 `PTE == LOCAL_MUTABLE(blk_id)`：**在持 `page_lock` 期间完成 `pread(pool_fd, buf, data_off + blk_id * 4096)`** 后再释放页锁（防止并发 `DISCARD` 释放 `blk_id` 并在刷盘后被其他卷重用，导致在途 `pread` 读出跨卷脏数据）；
     - 若 `PTE == IMMUTABLE(seg_id, slot)`：在段表锁内检查对应 `Frame`：
       - 若对应段为 `LOCAL_PINNED` 或该 `Frame` 在 `CACHED_EVICTABLE` 中已 `Resident`：**无论哪种状态均先原子递增 `frame.reader_count`**，随后释放页锁与段表锁执行 `pread(pool_fd)`，读完递减 `reader_count`；
     - **相邻压缩帧合并预读（Coalesced Multi-Frame Range Read）**：若目标帧 `frame_idx = slot / 16` 为 `Absent`，严禁每缺一页孤立发一次 64 KiB HTTP 请求（避免累加对象存储每次 `2 ~ 5 ms` 的 TTFB）。向后扫描同段紧邻帧 `frame_idx + 1 .. min(frame_idx + prefetch_frames, frame_count)`（默认 `prefetch_frames = 8`，即最多连续 8 帧 = `512 KiB` 原始数据，遇首个已 `Resident` 或已在 `Fetching` 的帧即停扫），将连续窗口 `[frame_idx .. end_frame)` 原子置为 `Fetching(SharedBatch)`，利用 `Manifest` 内联的 `frame_end_offsets` 发**单次**合并 S3 `Range GET`：
       - **首帧优先唤醒**：响应到达后优先校验并解压首帧 `frame_idx`，立即唤醒当前阻塞的前台读请求；随后在同线程/后台依次解压剩余预读帧落盘；
       - **常规落盘分支**：逐帧从 `alloc_bitmap`（必要时触发时钟扫描淘汰冷帧）一次分配连续的 `1..=16` 个槽，`pwrite` 写入 `pool_fd` 后将该帧切换为 `Resident { start_blk, page_len }`；
       - **满盘旁路与异常回退分支**：若本地池已被 `LOCAL_MUTABLE` + `LOCAL_PINNED` 100% 占满、无任何可淘汰缓存帧，首帧在内存中解压后**直接拷贝给读请求返回，跳过写入 `pool_fd`**，剩余预读帧及任何拉取失败的 `Fetching` 帧原子回退为 `Absent`，确保 `READ` 永不因本地满盘报 `ENOSPC` 且不留悬挂状态。
2. **写逻辑页 `P`（4 KiB 整页）**：
   - 持 `vol.seal_rwlock.read()` + `vol.page_locks[P % 1024]`：
   - **同代覆盖写**：若 `PTE[P]` 已是 `LOCAL_MUTABLE(blk_id)`，直接 `pwrite(pool_fd, buf, data_off + blk_id * 4096)`，不改 PTE、不分裂 L2、不记 WAL（仅置 `vol.data_dirty = true`）；
   - **写时拷贝分配**：若该页还在 `ExtentRun` 上或 `PTE[P]` 为 `ZERO` / `IMMUTABLE(...)`，从 `alloc_bitmap` 分配 `new_blk`，先 `pwrite` 写入数据。`L1[P >> 9]` 仍为 `None` 时，先按该 2 MiB 窗口里的 run 填好一张新的 `L2Page` 再挂上。已有 `L2Page` 则通过 `Arc::make_mut`（仅当 `Arc::strong_count > 1` 时拷贝这 4 KiB）写入 `LOCAL_MUTABLE(new_blk)`，置位 `mutable_l1_bits[P >> 9]`，并将 `(vol_id, P, LOCAL_MUTABLE(new_blk))` 按序追加至 `vol.unflushed_ptes`。
3. **Discard / Write Zeroes**：
   两者对读路径的效果相同：范围内的后续读返回全零。已封存段里的物理块不释放，别的快照还可能引用。也不为了表示零页去新分配 `L2Page`。
   - 持 `vol.seal_rwlock.read()`，按页锁覆盖范围内的 2 MiB 窗口。
   - `extents` 的 `strong_count > 1` 时先 `make_mut`。把与丢弃范围重叠的 `ExtentRun` 切成左右两段，中间留下间隙。`L1` 为 `None` 时读路径只查 run，不先挖掉这段 run，丢弃后的读仍会返回旧数据。
   - 范围内已经展开的 `L2Page`：`strong_count > 1` 时先 `make_mut`，避免改到仍共享这张页表的快照。其中的 `LOCAL_MUTABLE(old_blk)` 把 `old_blk` 放入 `to_pending_free`，对应 PTE 改为 `ZERO`。该窗口不再有 `LOCAL_MUTABLE` 时清掉 `mutable_l1_bits`。512 项全部为 `ZERO`、并且没有任何 run 再覆盖这个窗口时，才把这张 `L2Page` 从 L1 摘掉。run 还覆盖着这个窗口就摘掉的话，读路径会重新读出旧数据。
   - WAL 记一条范围记录 `(vol_id, start_page, page_len, ZERO)`，不按页各写一条。`old_blk` 仍要等这条记录所在批次 `fdatasync` 之后，才从 `pending_free` 回到 `alloc_bitmap`。
4. **Flush / FUA 刷盘路径（快慢分流 + Group Commit）**：
   - **纯覆盖写快路径**：若该卷 `unflushed_ptes` 为空（自上次刷盘以来仅有 `LOCAL_MUTABLE` 原地覆盖写），进入共享数据刷盘合并器（Data-Sync Coalescer），并发调用方共享 1 次 `fdatasync(pool_fd)` 即返回，零 WAL 写入；
   - **元数据变更组提交路径**：将该卷按顺序积累的 `PutPte`、`ZeroRange` 和对应的延迟释放块作为一批推入 `WalCommitQueue`。提交成功才移除这段前缀；失败保留原顺序和块所有权。即使上层一直不发 `FLUSH`，待提交操作也有独立预算：按每条最多 29 字节、四分之一 WAL 的有效载荷（至少一个日志块）计算，单卷最多 65,536 条。追加前若预算不足，先提交已有操作。

### 5.2 本机快照、暂停与克隆（毫秒级零拷贝）

对运行卷 `vol` 创建本机快照 `snap`：
1. 获取 `vol.seal_rwlock.write()`（保证此刻无任何在途 `pwrite`）。
2. 遍历 `vol.mutable_l1_bits` 中为 `1` 的槽位，收集所有 `LOCAL_MUTABLE(blk_id)` 页，每 16,384 页切分为一个新 `seg_uuid`：
   - 在 `LocalSegmentTable` 注册新段（状态 `LOCAL_PINNED`，直接接管这批 `blk_id`，零磁盘搬移）；
   - **趁当前被改过的 `L2Page` 引用计数均为 1，原地将 PTE 从 `LOCAL_MUTABLE(blk_id)` 翻转为 `IMMUTABLE(local_seg_id, slot)`**；
   - 清零 `vol.mutable_l1_bits`。
   - 一张 `L2Page` 若已经没有 `LOCAL_MUTABLE` 且 `strong_count == 1`，按逻辑页序收成 `ExtentRun` 后释放这 4 KiB。段内块号仍留在 `LOCAL_PINNED` 的帧表里，读路径走 run 找到 `slot`，再由帧表找到物理块。
3. 提交 Group Commit 刷盘栅栏：将封存子事务（新段定义、页表翻转和封存后的 `extents`）推入 `WalCommitQueue`，完成「`fdatasync(数据区)` $\rightarrow$ `WAL BATCH_COMMIT` 落盘」。
   - 应用与重放时按封存后的实际引用更新卷和新快照。若原挂载段已全部覆盖或丢弃，解除对应的来源 ref 和清单依赖；仍有原段时保留。旧快照、其他克隆独立持有自己的依赖。后来发布的本地段按各自的来源清单保护。
   - 本地段号单调递增，挂载时记录原段的最大本地段号。Checkpoint 在段目录后按卷、快照顺序为有来源 ref 的对象各保存一个 `u32` 边界，防止重启后把已上传的替换段误判为原段。无此尾部的开发期 Checkpoint 按现有段信息保守恢复。
4. 内存克隆 `vol.L1` 与 `vol.extents` 的 `Arc` 生成 `snap`，释放 `seal_rwlock`，API 立即返回。
   - 此后同机无论从 `snap` 派生多少个子卷，全部共享 `pool_fd` 同一物理偏移上的内核 Page Cache；后续任意卷再写这些页时自动触发 `Arc::make_mut` 分裂 `L2Page` 并分配新 `blk_id`。

### 5.3 跨机发布（`Publish`）、跨机挂载（`Attach`）与 Memory 卷预热

三种操作都在开始时记录会话 UUID。写 ref 时在 QoS 放行后、每次 HTTP 尝试前重新检查；提交挂载或段降级 WAL 时与会话重建互斥。会话已换代则返回 `ESTALE`，调用方需从头重试。若远端已接受 ref 后才发现换代，ref 可能已可见，本地不再降级。

#### 跨机发布 `Publish(local_snap -> snap_id)`
单次发布任务强制设置 **1 小时单调时钟硬超时（`MAX_PUBLISH_DURATION = 1h`，必须远小于 GC 阶段 1 的 `6h` 新对象保护期）**——若超时未完成，立即中止本次发布，下次重试时必须重新生成新 `seg_uuid` 上传（防止慢速上传跨过 6 小时保护窗口导致首个已传段被 GC 当作孤儿删掉）：
1. 持 `ddl_lock` 查找本地快照并登记快照和段的在途 Pin，与删除的检查、WAL 提交及应用互斥。释放锁后再做网络 I/O。并发发布共享段时，整批认领尚未上传的段，等待者在前一批 WAL 生效后复用同一份 UUID 和帧目录。
2. 对其中 `s3_uploaded == false` 的本地段按最多 **8 路并发**（`PUBLISH_CONCURRENCY = 8`）流水线执行：先按最多 2 MiB 连续块合并 `pread_at` 读盘，再交由定长 `CodecPool`（`codec-threads`）复用 zstd level 1 压缩上下文按 16 页/帧打包段对象，随后并发 `PUT s3://.../segments/<seg_uuid>`。
3. 生成新的 `manifest_uuid`，内联所有引用段的 `frame_end_offsets`，序列化上传 `PUT s3://.../manifests/<manifest_uuid>.zst`。
4. 存在新上传段时将 `manifest_uuid` 加入 `active_manifests`；仅复用已上传段时加入 `recent_manifests`。创建新的租约版本成功后再发布入口指针。
5. 写入入口指针 `PUT s3://.../refs/snapshots/<snap_id>` 指向 `manifest_uuid`。
6. 写本地 WAL `WAL_MARK_SEG_UPLOADED`，记录实际上传的段 UUID、帧目录及来源清单，将段从 `LOCAL_PINNED` 降级为 `CACHED_EVICTABLE`。原物理块可继续热读，也可按帧淘汰。段的条件创建若返回 409/412，本次发布失败；重试为未提交的段生成新 UUID，不采信冲突对象的内容或偏移。

#### 跨机挂载 `Attach(snap_id)` 与纯远端克隆 `RemoteClone(src_snap -> dst_snap)`
凡是从 `refs/snapshots/<src>` 解析 `manifest_uuid` 的操作（包含跨机挂载 `Attach` 与不挂载直接克隆远端快照 `RemoteClone`），**一律必须先落盘会话 Pin 再二次确认**，严禁无 Pin 直接复制指针（否则 `GET src` 与 `PUT dst` 之间若 `src` 被删且恰逢 GC 扫过，会让 `dst` 指向已被物理删除的 `M`）：
1. `GET refs/snapshots/<snap_id>` 取得 `M`；若 404 返回 `ENOENT`。
2. 将 `M` 加入本机 `active_manifests`，以新序号创建不可变租约版本。
3. **二次校验**：再次 `GET refs/snapshots/<snap_id>`：
   - 若 404：从 `active_manifests` 撤回 `M`，返回 `ENOENT`；
   - 若变为 `M'`（恰逢并发 Compaction 切换）：替换为 `M'` 重跑第 2～3 步；
   - 若仍为 `M`：
     - `Attach`：拉取 `manifests/<M>.zst`，校验清单内 UUID 等于 `M`，把其中的 `ExtentRun` 装入 `vol.extents`，不展开 `L2Page`（`origin_manifest_uuids = [M]`），写本地 `WAL_CREATE_VOLUME` 后导出 `ublk` 设备；
     - `RemoteClone`：执行 `PUT refs/snapshots/<dst_snap>` 指向 `M`，完成后将 `M` 从 `active_manifests` 移入 `recent_manifests` 保留满 1 小时。

#### 卷角色

Cubestor 现有的 `--type` 只是回收优先级（`temporary` / `snapshot` / `checkpoint` / `template` / `image`），rootfs 和 memory 用的是同一组值，卷头里没有介质角色。CubeBlock 不从卷名推断。

Cubelet 仅在 `[backend] type = s3pool` 时给 `cubestorcli create` / `clone` / `attach` 传 `--role`，并跳过 JuiceFS 共享目录检查。默认后端和 Overlay 保持旧 CLI 参数。业务调用点显式指定角色；仅持有对象名和种类的通用设备查询按规范命名回退。这里不增加控制面 RPC。

| 调用点 | `role` |
| --- | --- |
| `CreateMemoryVolume`、`CommitTemplateMemory`、`SandboxMemoryName` 对应的挂载 | `memory` |
| 模板根文件系统、`SandboxRootfsName`、构建根文件系统 | `rootfs` |
| 其余数据卷，或调用方省略 | `data` |

`role` 写入 WAL 和 Checkpoint 的卷记录，不进入 S3 清单。跨机 `Attach` 由目标节点的调用方指定角色。Cubelet 当前改动只涉及角色透传和后端兼容；`attach --name` 是本地设备挂载，不代替远端 Attach，原有 `sync` / `prepare` 流程也没有转换为跨机发布与挂载。

#### Memory 卷恢复流式预热与高优插队协同

预热与前台冷读认领 `Fetching` 帧时分配唯一的任务标识。每批安装和退出清理仅操作仍归该任务所有的帧，已安装后被淘汰、又被其他读者重新认领的帧不受影响。未能安装的块由原任务释放。

只有 `role == memory` 且页表里仍有未驻留的远端帧时才启用。本机新建、或帧已经都在 `LOCAL_PINNED` / `Resident` 里的 memory 卷不做 S3 预热。`rootfs` 与 `data` 只保留 5.1 节的按需合并读，不整卷回填，也不进 memory 的令牌桶。

1. **控制面即时返回 + 后台整段并发流式回填**：`attach --role memory` 在完成会话 Pin、页表加载与本地 WAL 落盘后立即返回，同时拉起后台 **16 路并发**（`MEMORY_PREFETCH_WORKERS = 16`）预热线程池，在 `QosClass::C2` 上下文中按 `Manifest` 段顺序以 **128 帧（8 MiB 原始数据）** 大窗口发并发 `Range GET`；worker 线程利用线程局部 zstd 解压器并行解压，每 16 帧一批调用 `finish_fetch_batch` 单次持锁提交元数据。扫描时遇到已处于 `Fetching` 或 `Resident` 的帧自动跳过；空闲槽低于 `prefetch_stop_free_ratio`（默认 10%）时停止继续排队，避免把整份客户机内存灌满块池后挤掉 rootfs 缓存和后续本地写。已经发出的请求正常收完。
2. **前台缺页高优合并插队**：前台 VMM 真实缺页触发的读请求归属 `QosClass::C1`（可随时抢占 `C2` 后台预热，不受 `C2` 排队阻塞），共享 64 连接池 / 32 per-host TLS 长连接复用，并按 5.1 节合并拉取紧邻的 `8` 个未缓存压缩帧（若命中后台在途帧则通过 Singleflight 直接汇合），兼顾首帧低延迟与局部连续缺页命中率。池满时仍走 5.1 的内存旁路，预热停掉不影响这次读返回。

### 5.4 后端多卷并发 QoS 调度与资源隔离

所有卷共享同一个 `pool_fd`、WAL、网卡和 S3 桶。前端保持不变（单卷限速与 `Error::throttle` 非阻塞延迟重试直接复用现有前端能力），`s3pool` 在后端内部通过**「分级抢占 + 同级卷间 DRR（赤字轮转）+ 本地脏页水位控制」**保障多卷并发读、写、`Attach` 与 `Publish` 互不阻塞：

1. **冷读合并与单飞调度**
   后端 `read` 查页表命中本地块时走无锁 `FrameReadGuard` + 128 KiB 合并 `pread`；遇到 `IMMUTABLE` 帧未驻留（`Absent` / `Fetching`）时通过 Singleflight 合并并发缺页为单次 `Range GET`，并受下方四级 QoS 调度器管控。（注：当前由后端工作线程直接完成单飞拉取返回；`ublk/worker.rs` `eventfd` 零轮询异步唤醒作为后续可选增强保留。）
2. **远端 S3 四级优先级 × 卷间 DRR 公平调度**
   后端统一管理全局 S3 预算（`s3-read-bandwidth`、`s3-write-bandwidth`、`s3-max-rps`），内部拆为 4 个优先级队列，每个队列按卷或任务运行 **DRR（Deficit Round Robin）**：
   - **C0（控制与 `Attach` 元数据）**：承载 `GET/PUT refs/*`、`PUT roots/*`、`GET manifests/*.zst`。独占保底连接槽，不排在任何数据段后面，保证多卷并发 `Attach`、快照与租约续期在数十毫秒内完成。
   - **C1（前台缺页冷读）**：承载 `memory`、`rootfs`、`data` 卷的前台缺页合并 `Range GET`。带宽竞争时享有保底配额（`s3-fg-read-reserve-pct`，默认 `70%`）；同级内部按 `vol_id` 以 `256 KiB` 量子做 DRR 字节轮转（`memory` 角色卷赋予 `2x` 量子权重）并限制单卷最大在途冷读数（默认 `16`），防止单个沙箱全盘扫描饿死其他正在启动的沙箱。
   - **C2（批量数据流）**：
     - 读侧（`memory` 后台流式预热）：仅在 C1 读配额富余时借用空闲带宽，一旦 C1 非空立即让路；多个 `memory` 卷同时恢复时按卷 DRR 交错拉取 `4 MiB` 窗口，使并发恢复的沙箱均衡推进。
     - 写侧（并发 `Publish`）：在 `s3-write-bandwidth` 内**按单个 Segment / `4 MiB` 分片粒度对并发发布任务做 DRR 轮转**（禁止按整卷 FIFO 串行排队），使几十 MiB 的增量快照可在数百毫秒内穿插完成，不被数 GiB 的首次全量发布阻塞。
   - **C3（后台维护）**：承载 `GC` 与 `Compaction`，固定最低优先级与并发上限（最多 2 路），当 C1/C2 带宽利用率超过 `80%` 时自动暂停。
3. **本地块池 `pool_fd` 抗干扰与单卷脏页水位**
   - **前后台预算避让**：除进程级总上限（`pool-read/write-iops`、`pool-read/write-bandwidth`）外，前台读写、快照封存与 WAL Group Commit 走高优通道；`Publish` 读取 `LOCAL_PINNED` 块与 `memory` 预热落盘走后台通道，一旦监测到前台 `FLUSH` 排队延迟 `> 5 ms` 或 WAL 水位 `> 50%`，后台通道自动降并发退避。
   - **后端单卷脏页配额**：按卷统计脏字节，达到硬水位的一半时唤醒后台回写线程，`fdatasync` 成功后扣减本轮脏字节。达到硬水位（`pool-vol-max-dirty-bytes`，默认 `32 MiB`，配 `0` 表示关闭）时，在写入前向前端返回 `Error::throttle`。单个已准入请求允许跨过水位，不在 128 KiB 分块之间要求整笔重试。数据回写不替代 WAL 提交。
4. **编解码线程池与分级内存缓冲池隔离**
   - C1 前台缺页的首帧解压（`64 KiB`）直接在快路径完成；`Publish` 压缩与 `memory` 批量预热解压放入独立的定长后台线程池（`codec-threads`），不抢占前台 I/O 线程 CPU。
   - 全局 S3 收发缓冲池（`s3-buffer-pool-size`，默认 `512 MiB`）固定预留 `25%` 专供 C0 与 C1；C2 与 C3 仅能在剩余 `75%` 内按 DRR 申请，配额耗尽时原地反压暂停拉取或读取，绝不挤占前台缺页内存。

---

## 6. 断电与全场景异常恢复设计（重点）

### 6.1 定长环形 WAL、Group Commit 与防撕裂/防回环设计

宿主机突然断电时，环形 WAL 面临两个经典陷阱：（1）一次写跨越多个 4K 块发生半写撕裂（Torn Write）；（2）环形缓冲区回绕覆盖时，崩溃点后面紧跟着**上一圈**留下的合法旧日志块。同时，高密度节点上数十个沙箱并发执行 `FLUSH` / 快照时，若逐卷串行刷 WAL 会严重阻塞 IOPS。

为此，WAL 区严格按 **4096 字节定长日志块（`WalBlock`）** 组织，并内置 **Leader-Follower Group Commit（无睡眠自然攒批组提交）**：

```rust
#[repr(C)]
pub struct WalBlockHeader {
    pub magic: u32,          // 0x4342_574C ("CBWL")
    pub block_crc32c: u32,   // 覆盖本 4096B 块（本字段置 0 计算）的 CRC32C
    pub wal_seq: u64,        // 全局严格单调递增序号: 1, 2, 3, ...（永不回零）
    pub batch_id: u64,       // 所属 Group Commit 原子批次 ID
    pub flags: u16,          // BIT0 = BATCH_BEGIN, BIT1 = BATCH_COMMIT
    pub payload_len: u16,    // 0 ..= 4064（可紧凑编码同一批次内多个卷的子事务记录）
    pub pool_uuid_lo: u32,   // 防跨池误读校验
}
```

- **Leader-Follower Group Commit 五步刷盘协议**：
  首个推入 `WalCommitQueue` 的线程自动成为本轮 **Leader**（单并发时零人为等待延迟；Leader 刷盘期间并发到达的所有新 `FLUSH`、快照封存、建删卷请求自动在队列中积攒为下一批）：
  1. **原子取批**：Leader 按 FIFO 顺序选取剩余 WAL 能容纳的完整请求前缀 $[T_1, \dots, T_k]$，不拆分单个请求。单个请求放不下时单独返回错误，不拖累其余请求；
  2. **栅栏 1（批量数据落盘）**：若本批包含新写入数据块，执行全批共享的 **1 次 `fdatasync(pool_fd)`**，保证本批所有新指针背后的 4K 数据槽已持久化；
  3. **紧凑拼装与连续写 WAL**：将 $[T_1, \dots, T_k]$ 紧凑打包进 $1..M$ 个连续 `wal_seq` 的 `WalBlock`（首块置 `BATCH_BEGIN`，末块置 `BATCH_COMMIT`，末块序号记为 `batch_max_seq`），单次连续 `pwrite`（跨环尾时拆为尾首两次 `pwrite`）写入 WAL 区；
  4. **栅栏 2（批量日志落盘）**：执行全批共享的 **1 次 `fdatasync(pool_fd)`**，将全局 `durable_wal_seq` 推进至 `batch_max_seq`；
  5. **统一放行待释放块并唤醒**：将本批及 `pending_free` 中所有 `release_wal_seq <= batch_max_seq` 的旧 `blk_id` 一次性归还 `alloc_bitmap`，批量唤醒 $T_1 \dots T_k$ 调用方，并将 Leader 身份移交队列中下一批首个等待线程。
- **WAL 三级水位管控**：
  - **50% 水位**：唤醒后台线程做 CoW 快照式 Checkpoint；
  - **80% 水位**：对前台产生新块分配的写请求施加令牌限流；
  - **90% 水位**：拒绝新增元数据，保留删除与 Checkpoint 路径；若 WAL 剩余字节已不够一个批次，即使删除也不能覆盖未吸收的 WAL。
  - **Checkpoint 容量限制**：编码和解码都限制非压缩载荷为 256 MiB、展开的 L2 合计最多 65,536 页，含头的最终槽大小不超过 64 MiB。容量不足返回 `ENOSPC`，不切换 Superblock、不推进 WAL 头。此后拒绝新写入和增加元数据的操作，允许已接收数据刷盘、删除卷或快照及重试 Checkpoint，成功后恢复写入。
- **双槽 Checkpoint 原子推进协议**：
  1. 短暂持锁记录当前已提交最大序号 `ckpt_wal_seq` 及对应 `wal_head_offset`，内存 CoW 复制所有存活卷的 `extents`、已展开的 `L1` 根与 `LOCAL_PINNED` 段表（微秒级，无 I/O）；
  2. 锁外先执行 **`fdatasync(pool_fd)`**（确保被快照捕获的所有数据槽均已落盘）；
  3. 将序列化后的 Checkpoint 写入**非活跃槽**（如当前是 A 则写 B），执行 **`fdatasync(pool_fd)`**；
  4. 构造新 `Superblock`（`sb_gen = old_gen + 1`，指向槽 B，更新 `ckpt_wal_seq` 与 `wal_head_offset`，`clean_shutdown = 0`），单次 4 KiB `pwrite` 写入非活跃 Superblock 槽并执行 **`fdatasync(pool_fd)`**；
  5. 推进 WAL 环可覆盖尾指针至 `wal_head_offset`。

### 6.2 宿主机断电重启恢复算法（Startup Recovery）

`cubestord` 启动打开 `pool_fd` 时，按以下严格顺序执行恢复：

1. **选定权威 Superblock**：读取 Slot A 与 Slot B，校验 `magic`、`version` 与 `sb_crc32c`；若均合法取 `sb_gen` 较大者，若仅一个合法取合法者（说明断电恰好发生在第 4 步写新 Superblock 途中，自动回退到上一代完整状态）。
2. **加载并校验 Checkpoint**：按选定 Superblock 的 `(ckpt_offset, ckpt_byte_len, ckpt_crc32c)` 读出 Checkpoint 并校验整体 CRC32C，反序列化恢复 `VolumeTable` 与 `LOCAL_PINNED` 段表。
3. **顺序重放环形 WAL**：从 `wal_head_offset` 开始按 4 KiB 步进循环读取，期望序号初始化为 `expected_seq = ckpt_wal_seq + 1`：
   - 若 `magic != "CBWL"` 或 `block_crc32c` 校验失败 或 **`hdr.wal_seq != expected_seq`**（遇到撕裂块或上一圈遗留的旧序号块）$\rightarrow$ **立即终止扫描**；
   - 按 `batch_id` 缓存 `BATCH_BEGIN` 至 `BATCH_COMMIT` 之间的载荷，仅对完整看到 `BATCH_COMMIT` 的原子批次按序解包重放各子事务到内存 `VolumeTable` 与 `LOCAL_PINNED` 段表；尾部未闭合的半个批次直接丢弃。
4. **判断是否加载 `CleanShutdownCache`**：
   - 优雅停机时按即将提交的 Superblock 代次写入缓存帧映射（段号、帧号、物理块列表），最多 32 MiB，放不下的帧下次按需读取。缓存写入并同步成功后才设置 `clean_shutdown`。
   - 仅当 `sb.clean_shutdown == 1`、重放期间未发现任何 `ckpt_wal_seq` 之后的新 WAL 块、且缓存的 `sb_gen` 与 CRC32C 匹配时，在重建权威块位图后尝试恢复缓存。不存在的段、帧长错误、块号越界或已经被占用的帧不会安装。启动时清除 `clean_shutdown` 并 `fdatasync`；
   - **凡是断电、内核崩溃或 `kill -9` 重启**，`clean_shutdown` 必为 `0`，直接跳过 `CleanShutdownCache`（所有 `CACHED_EVICTABLE` 帧视为空，按需从 S3 重拉）。
5. **重构内存 `alloc_bitmap` 与 Fail-Stop 双重引用自检**：
   - 初始化全零 `alloc_bitmap`；
   - 遍历所有存活 `Volume` 的 `LOCAL_MUTABLE(blk_id)`、所有 `LOCAL_PINNED` 段的 `blk_id`（以及若第 4 步命中的 `CleanShutdownCache` 帧 `blk_id`），逐位置 `1`；
   - **硬断言**：若任意 `blk_id >= total_blocks` 或置位前该 bit **已为 `1`**，立即输出故障诊断并拒绝启动（Fail-Stop），杜绝带病运行造成静默数据污染。

### 6.3 八类异常场景的精确行为对照

#### 场景 1：日常写期间宿主机突然断电
- **未发 `FLUSH` 的新分配写**：数据虽可能已写入 `blk_new`，但 WAL 无记录；重启后第 5 步不会将 `blk_new` 标为已用，`blk_new` 自动回归空闲池，逻辑页保持断电前已提交的旧块或 `ZERO`。
- **已返回成功的 `FLUSH` / `FUA`**：返回前必已通过 Group Commit 完成「`fdatasync(数据区)` $\rightarrow$ `pwrite + fdatasync(WAL BATCH_COMMIT)`」，重启重放后数据与指针 100% 恢复。
- **未发 `FLUSH` 的同代 `LOCAL_MUTABLE` 原地覆盖写**：符合标准块设备语义（Guest 文件系统如 ext4/XFS 通过自身 Journal 保证未 `FLUSH` 块重放幂等）。

#### 场景 2：释放块重用后立即断电（防跨沙箱串数据）
- 卷 1 将页 `P` 置零（原 `blk_99`）并 `FLUSH`（`wal_seq = 10` 落盘）后，`blk_99` 才由 `pending_free` 释放给卷 2 使用；若卷 1 尚未 `FLUSH` 就断电，在此之前 `blk_99` 一直锁在 `pending_free` 中绝不会被分给卷 2。因此无论何时断电，重启后 `blk_99` 绝不会指向别的沙箱写入的数据。

#### 场景 3：Checkpoint 写入中途断电
- 写非活跃 Checkpoint 槽或写非活跃 Superblock 槽中途断电，活跃 Superblock 槽保持上一代 `sb_gen` 完好，且 WAL 尾指针尚未推进，重启从上一代 Checkpoint + 完整 WAL 无损恢复。

#### 场景 4：`cubestord` 进程崩溃 / OOM / 在线热升级（宿主机未断电）
- `ublk` 设备创建时启用 `UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE`：
  1. 旧 `cubestord` 退出后，内核将 `/dev/ublkbN` 置为 `UBLK_S_DEV_QUIESCED`，挂起 Guest 在途 I/O（Guest 内核不报 I/O 错误，文件系统不重挂只读）；
  2. 新 `cubestord` 启动，先完成 6.2 节的 `pool_fd` 恢复；
  3. 扫描 `/run/cubestor/ublk` 绑定目录，并发对所有处于 `QUIESCED` 的设备发 `UBLK_U_CMD_START_USER_RECOVERY`，重绑 worker `io_uring` 队列后发 `UBLK_U_CMD_END_USER_RECOVERY`；
  4. 内核自动将中断瞬间的在途请求重新派发给新进程执行。

#### 场景 5：跨机 `Publish` 上传 S3 中途断电或崩溃
- 若在上传 `segments/*` 或 `manifests/*` 期间断电（尚未写 `refs/snapshots/<snap_id>`）：S3 上残留的未引用对象在 6 小时保护期后被 GC 自动回收；宿主机重启后本地快照与 `LOCAL_PINNED` 段完整保留在 `pool_fd` 中，上层重试发布即可幂等完成。

#### 场景 6：宿主机长时间断电 / 网络分区超过租约期（`>= 90 分钟`）后恢复
- 连续 **90 分钟**没有成功写入租约时，远端依赖卷拒绝 I/O，节点暂停发布和远端挂载。Linux 使用包含宿主机挂起时间的 `CLOCK_BOOTTIME`，服务端时间不可用时仍能熔断。纯本地卷仍能工作。
- 旧 token 不能证明连续性或运行中丢失租约时，先熔断，再与 GC 共用 `gc/leader.lock` 排除已标记但尚未结束的删除。远端 Attach 的每个来源 ref 必须仍指向预期清单；本地 Publish 的段没有来源 ref，依据 WAL / Checkpoint 持久化的清单 UUID 恢复。
- 按卷和本地快照核对来源和清单 UUID。每份清单内最多 **16 路并发**对段做 1 字节 Range GET，可跨来源复用已通过校验的清单和段；这只验证可读性，不代替冷读时的帧校验。超过 GC 锁的安全时间预算就停止分发，写恢复 root 前后还须检查锁所有权和时限。
- 来源缺失、ref 改指或格式错误、清单损坏或 UUID 不符、段返回空内容时隔离对应来源。存在健康远端来源则以 `degraded` 状态运行，`fenced_volumes` 列出隔离卷，禁止其 I/O 和快照，隔离的快照不能克隆或发布。续租先保护健康对象，再在 GC 锁下重试隔离来源。没有健康远端来源，或首次重建发生网络错误、超时、锁冲突时不解除熔断。只有新版本写入并通过检查才切换会话或解除隔离。

#### 场景 7：S3 端对象损坏或网络比特翻转
- 段内每个 64 KiB 压缩帧与 `Manifest` 均携带独立 CRC32C；冷读校验不通过时自动重试 3 次，仍失败则隔离报错 `EIO`，绝不把损坏字节写入 `pool_fd` 缓存或返回给 Guest。

#### 场景 8：GC 或 Compaction 进程崩溃 / 网络超时
- 详情见第 7 节：Mark 阶段任何超时或错误直接放弃删除（Fail-Closed）；Compaction 使用 `PUT If-Match` 原子切换指针，中途崩溃留下的未绑定新对象由后续轮次 GC 幂等清理。

---

## 7. 纯 S3 自包含 GC 与碎片整理协议

回收依赖 S3 强读写一致性、条件写和有时限的主锁，不依赖外部数据库。

### 7.1 四阶段标记—清除 GC（Mark-and-Sweep）

GC、Compaction 和失联恢复共用 `gc/leader.lock`，主锁有效期 **30 分钟**。对象年龄以 S3 响应头 `Date` 为准；耗时同时检查服务端时间和包含系统挂起的 `CLOCK_BOOTTIME`。第 **29 分钟**起不再发出受锁保护的写入或删除，为单次 HTTP 尝试预留 30 秒，另留 30 秒余量。

QoS 放行后、每次 HTTP 尝试前重新读取锁，校验 ETag 和时限。锁被替换、无法验证或超时则中止。GC 写请求结果不确定时不提前释放主锁，等待过期接管。S3 不能原子地把锁对象上的条件施加到其他对象的删除，已发出的请求也不能撤回；上述保护依赖在途请求在预留时间内结束。

1. **阶段 1（枚举候选集）**：`LIST segments/` 与 `LIST manifests/`，仅将 S3 服务端 **`LastModified < S3_Server_Now - 6h`** 的对象加入待回收候选集（无锁保护一切在途上传与刚生成的 Compaction 对象，且完全基于 S3 服务端时钟，免疫节点时钟偏斜）。
2. **阶段 2（首轮扫快照引用）**：`LIST + GET refs/snapshots/*`，收集存活 `manifest_uuid` 集合 $R_1$。
3. **阶段 3（扫活跃节点会话根）**：`LIST roots/nodes/*`：
   - 对 `LastModified > S3_Server_Now - 2h` 的版本按键降序扫描，读取并合并 `active_manifests` 和 `recent_manifests` 到集合 $P$。只跳过同一会话内已由 `covers_from` 证明覆盖的版本；旧格式没有下界时逐个读取。需要读取的有效版本若返回 404，本轮 GC 立即失败，不做清除；
   - 对其余过期版本执行 **`DELETE If-Match: <expired_ETag>`**；若返回 `412`，重新 `GET` 并合并该版本，无法确认时中止。
4. **阶段 4（次轮扫快照引用）**：再次 `LIST + GET refs/snapshots/*` 得到集合 $R_2$。
5. **计算存活闭包并执行清除**：
   - 检查本轮耗时是否 `< 30 分钟` 且标记成功。`LIST` 即使返回 HTTP 200，也要检查 UTF-8、XML 结构、前缀、分页标识、对象键、ETag、`LastModified` 和可选的 `KeyCount`；异常则中止，不把残缺页面视作空集合；
   - 存活清单全集 $L = R_1 \cup P \cup R_2$；
   - 结合 `s3://.../gc/manifest_summary_cache.zst`（缓存历史已解析的不可变 `manifest_uuid -> [seg_uuid...]` 摘要，每轮仅下载新增 `Manifest`）求出全部存活段集合 `LiveSegments`（若任一 $M \in L$ 读取报 404/5xx，立即中止删除并告警）；
   - **严格先删清单、后删数据段**：先批量删除候选集中不属于 $L$ 的 `manifests/<M>.zst`，全部成功后再调用批量 `DeleteObjects`（每批 1000 个）删除候选集中不属于 `LiveSegments` 的 `segments/<S>`。

> **正确性关键约束与对象存储协议适配**：
> - 节点缩容、续租或正常停机时，**严禁主动删除 `roots/nodes/<node>-<session>-<seq>.json`**，由 GC 按 2 小时 TTL 清理历史版本。
> - **腾讯云 COS 条件写适配（经真实 COS 实测验证）**：通用 S3/MinIO 端点使用 `PUT If-None-Match: *` 实现 `gc/leader.lock` 创建互斥（返回 `412`）；而腾讯云 COS（`*.myqcloud.com`）忽略 `PUT If-None-Match: *`（且两者混传会返回 `304`），因此 `HttpS3::put_if_none_match` 对 COS 端点自动改用 `x-cos-forbid-overwrite: true`（对象已存在时返回 `409 FileAlreadyExists`），并将 HTTP `409` 与 `412` 统一映射为 `EAGAIN`。COS 原生支持 `DELETE If-Match`（错 ETag 返回 `412`、对 ETag 返回 `204`）与 `POST ?delete=` 批量删除。
> - 当前 GC 通过控制口命令 `cubestorcli gc [--compact]` 触发执行（可由外部 CronJob / 控制面定期调度，daemon 内暂未内置周期定时器）。

### 7.2 无锁段碎片整理（Segment Compaction）

当 GC 统计到某个老段 `seg_old` 在所有存活 `Manifest`（且当前不在任何活跃节点的 `active_manifests` 热挂载集中，避免多占双倍空间）里的有效页引用率 `< 25%`（含 0 活跃页的死段，且未跨多个存活 `Manifest` 共享）时：
1. 仅按 `Range GET` 拉取 `seg_old` 中仍被引用的有效帧，重压上传为紧凑新段 `segments/<seg_compact>`（0 活跃页段直接从新清单目录移除）；
2. 为受影响的每个快照构造逻辑页映射 100% 等价的新清单 `manifests/<M_v2>.zst` 并上传；
3. 读取 `refs/snapshots/<snap_id>` 当前内容与 `ETag`：若仍指向 `M_v1`，复用本次 `GET` 返回的 `server_date_unix` 立即执行 **`PUT refs/snapshots/<snap_id> If-Match: <ETag>`** 切换为 `M_v2`；
   - 若返回 `412`（期间快照被删除或被更新），直接放弃，孤立的 `M_v2` 与 `seg_compact` 满 6 小时后由下一轮 GC 自动清理；
   - 在切换前瞬间刚通过 `Attach` 拿到 `M_v1` 的节点，因 `M_v1` 已写入其 `roots/nodes/*.json`，`M_v1` 与 `seg_old` 会安全保留至该节点沙箱退出后再回收；
   - **COS 禁用 Compaction**：COS 的 `PUT` 不强制校验 `If-Match`。`QosS3` 透传底层能力，`gc --compact` 在获取主锁前返回 `ENOTSUP`，`HttpS3::put_if_match` 也直接拒绝。普通 `gc` 仍可使用。

---

## 8. 运行配置

仍使用现有 `cubestord.conf`。`[common]` 与 `[frontend]` 不变，前端保持 `type = ublk`。块池与 S3 只在 `[backend]` 增加键，不另起配置文件。`pool-device` 与 `pool-file` 互斥，必须且只能写一个。

```ini
[backend]
type = s3pool

# 裸块设备。容量用 BLKGETSIZE64 读取，整盘划入数据槽。
pool-device = /dev/nvme1n1

# 与 pool-device 二选一：提前 fallocate 好的普通文件，或由进程按 pool-size 创建。
# 已存在时容量取文件实际长度；pool-size 省略，或必须与该长度一致。
# 文件不存在时必须给出 pool-size，创建时 fallocate 预分配，不留稀疏洞。
# pool-file = /var/lib/cubestor/s3pool.img
# pool-size = 2T

# S3。endpoint 含协议与端口；path 寻址用于 MinIO，virtual-host 用于 AWS / COS。
s3-endpoint = https://minio.example:9000
s3-region = us-east-1
s3-bucket = cubestor
s3-prefix = cubeblock
s3-addressing = path
s3-access-key-file = /etc/cubestor/s3-access-key
s3-secret-key-file = /etc/cubestor/s3-secret-key

# 后端 QoS（可选；iops / bandwidth 填 0 表示不限速）。
# pool-read-iops = 0
# pool-read-bandwidth = 0
# pool-write-iops = 0
# pool-write-bandwidth = 0
# pool-vol-max-dirty-bytes = 32M
# s3-read-bandwidth = 0
# s3-write-bandwidth = 0
# s3-max-rps = 0
# s3-fg-read-reserve-pct = 70
# s3-buffer-pool-size = 512M
# codec-threads = 4
```

规则：

1. `pool-device` 必须是整块未挂载的盘或分区，不能是系统盘。`pool-file` 是放在本地 XFS 或 ext4 上的普通文件，可以事先 `fallocate` 到目标长度再写入配置。进程自己创建时同样 `fallocate` 预分配 `pool-size`，避免运行中把稀疏文件撑满底层文件系统。两种池的布局相同，恢复逻辑不区分来源。
2. 换盘或换文件等于换了一个块池。`Superblock.pool_uuid` 与配置不一致时拒绝启动，不在新盘上重放旧 WAL。扩容不换 `pool_uuid`，只增大 `total_blocks`，见下一节。
3. 访问密钥不写在主配置里。两个文件各一行、权限 `0600`、属主为运行 `cubestord` 的用户。环境变量 `CUBEBLOCK_S3_ACCESS_KEY` 与 `CUBEBLOCK_S3_SECRET_KEY` 优先于文件，供容器注入。日志与指标不打印密钥。
4. 对象键为 `s3://<bucket>/<prefix>/segments/...`、`manifests/...`、`refs/snapshots/...`、`roots/nodes/...`。同一集群的节点必须使用同一组 endpoint、bucket 与 prefix。`prefix` 只是桶内目录，不是第二个桶。

### 8.1 扩容

只允许把块池变大，不允许缩小。已分配的 `blk_id`、`data_region_offset`、WAL 和 Checkpoint 的位置都不变，新增的只是数据区末尾的空闲槽。

在线命令：

```text
cubestorcli pool resize --size 4T
```

`--size` 是块池总长度，含头部元数据区，必须是 4 KiB 的整数倍，并且大于当前长度。守护进程正在运行时由控制口执行，不必先停 I/O。启动时如果配置里的 `pool-size` 大于 Superblock 记录的容量，走同一条扩容路径；`pool-size` 更小则拒绝启动。

顺序固定为先扩大后端，再发布新容量：

1. **文件池**：对 `pool-file` 执行 `fallocate` 到新长度并 `fdatasync`。失败则 Superblock 仍是旧容量。
2. **块设备池**：进程不改设备大小。操作者先把云盘或 LVM 卷扩大，使 `BLKGETSIZE64` 达到 `--size`。设备仍小于目标时命令失败，Superblock 不变。
3. 持块池元数据锁，把内存 `alloc_bitmap` 延伸到新的 `total_blocks`，新位全为 0（空闲）。
4. 写非活跃 Superblock 槽：`pool_uuid` 不变，`sb_gen + 1`，`total_blocks` 改为新值，其余恢复字段照抄，然后 `fdatasync`。
5. 放开元数据锁。新槽立即可以分配。

这一步不写 WAL。容量以 `sb_gen` 较大且 CRC 合法的 Superblock 为准。`fallocate` 已完成但 Superblock 还没写完就断电时，重启仍看到旧容量，多出来的尾部先不用；再执行一次 `pool resize` 即可。Superblock 已写完后断电，重启按新 `total_blocks` 重建位图，新槽自然是空闲的。后端实际长度小于 Superblock 所要求的数据区末尾时拒绝启动，避免把尚未分配的槽写成短文件。

## 9. 代码模块划分、接口契约与锁序约束

可在现有 `Cubestor` Rust 仓库内作为新后端 `s3pool` 增量演进，完全复用现有前端、限流、可观测性与 CLI 框架：

```text
Cubestor/src/
├── core/backend.rs      # 扩展 SessionInfo.can_discard 与 Backend 控制口分发 hook
├── config.rs            # 新增 BackendConfig::S3Pool 与 [backend] 配置解析/校验
├── control.rs           # 新增 S3POOL_* 控制命令（仅限 Unix socket 且 allow_mutate=true）
├── frontend/
│   ├── ublk/            # 复用现有 io_uring + USER_RECOVERY 前端；开启 4Kn DISCARD 与冷读异步唤醒
│   └── nvme/            # 扩展 Identify Namespace LBAF 支持 4096B 作为低内核兜底
├── bin/cubestorcli.rs   # 接入 --role、pool resize / status、publish / attach / remote-clone / gc
└── backend/
    └── s3pool/
        ├── mod.rs       # S3PoolBackend (impl Backend)、S3PoolConfig 与控制口命令分发
        ├── engine.rs    # Engine / S3PoolSession 核心数据面（读写/快照/克隆/本地删除/后台脏页回写）
        ├── remote.rs    # 跨机 Publish（8 路并发）/ Attach（memory 16 路流式预热）/ RemoteClone / 远端快照删除
        ├── pool.rs      # PoolIo trait（真 pool_fd + 内存掉电模拟）、Superblock A/B、alloc_bitmap、pending_free、resize
        ├── pagetable.rs # 64-bit PTE、L1/Arc<L2Page>、ExtentRun 懒展开、mutable_l1_bits、DISCARD 切分
        ├── wal.rs       # 4KiB WalBlock、Leader-Follower Group Commit、WAL 记录编解码、Checkpoint A/B 与恢复
        ├── segment.rs   # LocalSegmentTable、64KiB zstd 帧编解码、FrameReadGuard、连续帧分配、时钟扫描淘汰与 Singleflight
        ├── manifest.rs  # Segment Footer / Manifest CBMAN001 / refs JSON / roots JSON 编解码
        ├── qos.rs       # S3 四级优先级 + 卷间 DRR 调度器、C2 预热上下文、本地池预算避让与单卷脏页水位
        ├── s3client.rs  # S3Store trait（真 HTTP SigV4 客户端含 COS 条件写适配 + 内存故障注入 Mock）
        ├── lease.rs     # node_id 读取、roots/nodes 10m 续租（含 lease_seq）、90m 自熔断与断网重连校验
        └── gc.rs        # 四阶段纯 S3 Mark-and-Sweep GC、摘要缓存清理与无锁 Compaction
```

### 9.1 必须抽象的两个可测试边界

为了保证断电模型检查与 GC 线性化测试无需真实 NVMe 或外部 S3 即可在 `cargo test` 中毫秒级运行，后端实现必须隔离两个内部 trait：

1. **`PoolIo: Send + Sync`（`pool.rs`）**：仅暴露 `pread_at`、`pwrite_at`、`fdatasync`、`size_bytes`、`fallocate_extend`、`is_block_device`。生产实现封装 `pool_fd`；测试实现 `FaultInjectPoolIo` 保留「已写未刷盘脏页缓存 + 持久镜像」，支持在任意第 $N$ 次 `pwrite`/`fdatasync` 处丢弃未刷盘页并向最后一次 4 KiB 写注入半页撕裂。
2. **`S3Store: Send + Sync`（`s3client.rs`）**：暴露 `put`、`put_if_match`、`put_if_none_match`、`get`、`get_range`、`delete_if_match`、`delete_objects`、`list_prefix`（所有响应必须带服务端 `server_date_unix: u64` 与 `etag`）。生产实现为轻量 HTTPS + SigV4 客户端（不引入整套 AWS SDK）；测试实现 `InMemoryS3` 支持精确时钟拨动、412 竞争注入、随机 5xx 与慢速上传模拟。

### 9.2 关键持久记录与控制口协议契约

1. **WAL 子事务记录类型（`wal.rs`）**：每条记录采用 `tag: u8 + len: u32 + payload` 小端编码，打包进 `WalBlock` 载荷区（可跨同 `batch_id` 的连续多个 `WalBlock`）：
   - `0x01 WAL_CREATE_VOLUME`：`vol_id`, `name`, `role (rootfs|memory|data)`, `virtual_size`, `origin_snap_ids`, `origin_manifest_uuids`, `extents`, `pinned_local_segs`
   - `0x02 WAL_DELETE_VOLUME`：`vol_id`（仅在未挂载时允许；恢复重放时释放其 `LOCAL_MUTABLE` 并递减 `pinned_local_segs` 引用）
   - `0x03 WAL_PUT_PTES`：`vol_id`, `Vec<(page_idx: u64, blk_id: u32)>`（仅记录新分配的 `LOCAL_MUTABLE`）
   - `0x04 WAL_ZERO_RANGE`：`vol_id`, `start_page: u64`, `page_len: u64`（覆盖 `DISCARD` / `WRITE_ZEROES`，重放时同步切分 `extents` 并置零已展开 `L2Page`）
   - `0x05 WAL_SEAL_SNAPSHOT`：`vol_id`, `snap_id`, `new_local_segs: Vec<(local_seg_id, seg_uuid, blk_ids)>`, `sealed_runs`（原子记录封存与新建 `LocalSnap`）
   - `0x06 WAL_CLONE_LOCAL`：`src_snap_id`, `dst_vol_id`, `dst_name`, `role`
   - `0x07 WAL_DELETE_LOCAL_SNAP`：`snap_id`
   - `0x08 WAL_MARK_SEG_UPLOADED`：`Vec<(local_seg_id, seg_uuid, frame_ends, origin_manifest_uuid)>`
   - `0x09 WAL_DROP_LOCAL_SEG`：`local_seg_id`（仅当 `local_pin_refs == 0` 且未上传时写出，落盘后经 `pending_free` 释放全部 `blk_id`）
   - `0x0A WAL_REGISTER_REMOTE`：`Vec<(local_seg_id, seg_uuid, page_count, frame_ends, origin_manifest_uuid)>`
2. **Checkpoint 载荷（`wal.rs`）**：头部为 `magic = b"CBCKPT01"`、`version = 2` 和 `codec`（原始或 zstd）；主体包含代次、WAL 序号、分配计数器、卷、本地快照、本地固定段与远端段目录，不含可淘汰缓存帧。整体 CRC32C 写入 `Superblock.ckpt_crc32c`。
3. **`cubestord` 独占 `pool_fd` 与控制口命令（`control.rs`）**：
   - **严禁 `cubestorcli` 直接打开运行中的 `pool_fd`**。当 `[backend] type = s3pool` 时，所有在线写操作全部经现有 Unix 控制口（`allow_mutate == true`）发送给 `cubestord` 执行，并在 `Backend` trait 增加默认返回 `ENOTSUP` 的 `handle_control(&self, cmd: &str) -> Option<String>` 供 `s3pool` 承接：
     - `S3POOL_CREATE <name> <size_bytes> [--role rootfs|memory|data]`
     - `S3POOL_SNAPSHOT <vol_name> <snap_name>`
     - `S3POOL_CLONE <src_snap> <dst_vol> [--role rootfs|memory|data]`
     - `S3POOL_DELETE <volume|snapshot|remote-snapshot> <name>`（分别删除本地卷、本地快照、远端 `refs/snapshots/<name>`）
     - `S3POOL_PUBLISH <local_snap> <remote_snap_id>`
     - `S3POOL_ATTACH <remote_snap_id> <vol_name> [--role rootfs|memory|data] [--readonly]`
     - `S3POOL_REMOTE_CLONE <src_snap_id> <dst_snap_id>`
     - `S3POOL_RESIZE <new_size_bytes>`
     - `S3POOL_STATUS`（返回 `pool_uuid`、`total_blocks`、已用/空闲槽、`wal_usage_pct`、`s3_session_state`、`fenced_volumes`）
     - `S3POOL_GC [--compact]`（手动触发一次 GC，返回统计摘要）
4. **前端对接契约（`core/backend.rs` 与 `frontend/ublk/`）**：
   - `S3PoolSession::info()` 返回 `min_block = 4096`、`preferred_block = 4096`、`can_zero = true`、`can_discard = true`。
   - `ublk/server.rs` 仅在 `info.can_discard` 为 `true` 时设置 `max_discard_sectors` 与 `max_discard_segments = 1`（保持现有 `local`/`overlay` 行为零变化）；`ublk/worker.rs` 将 `UBLK_IO_OP_DISCARD` 路由到 `Session::write_zeroes`。
   - `pool-vol-max-dirty-bytes` 硬水位直接复用 `Session::check_write_throttle` / `pwrite` 返回 `Error::throttle(wait)`，由 `ublk/worker.rs` 现有定时器堆延迟重试。
   - **冷读异步移交说明**：当前实现在后端工作线程中通过 Singleflight 合并拉取完成冷读（配合 `memory` 卷后台 16 路流式预热与 `C1`/`C2` 优先级抢占）；在 `ublk/worker.rs` 中引入 `eventfd` 零轮询异步唤醒属于后续可选增强项。

### 9.3 全局锁序（防死锁硬约束）

提交挂载或段降级时按 `ddl_lock → root_op_lock → meta` 取锁。续租在 `root_op_lock` 内读取来源并串行更新租约，不反向获取 `ddl_lock`。网络 I/O 或 `fdatasync` 期间不持有 `meta`。数据面加锁顺序如下：

```text
pool_meta_lock (建/删卷、resize、Checkpoint 取快照)
  └─> vol.seal_rwlock (读: write/discard; 写: snapshot seal)
        └─> vol.page_locks[P % 1024] (多页范围按桶号升序加锁)
              └─> seg_table_lock (仅查状态、增减 reader_count、置 Fetching)
                    └─> alloc_lock / wal_queue_lock (微秒级叶锁，绝不嵌套其他锁)
```

- 特别注意：`LOCAL_MUTABLE` 的 `pread` 在 `vol.page_locks` 内完成本地 `pread(pool_fd)`；`IMMUTABLE` 读必须在 `seg_table_lock` 内先 `reader_count += 1`，**释放 `seg_table_lock` 和 `page_lock` 之后**再执行 `pread(pool_fd)`；S3 HTTP 请求与 zstd 压缩/解压一律在锁外执行。

### 9.4 依赖准入约束（`Cubestor/Cargo.toml`）

保持 `Cubestor` 轻量、静态可编译风格，仅允许按需引入以下最小依赖集合（禁止引入完整 `aws-sdk-s3` 或重型 ORM）：
- 压缩：`zstd`（或 `zstd-safe`，支持 64 KiB frame 级压缩/解压）
- 校验与签名：复用现有 CRC32C 或 `crc32fast`；SigV4 使用轻量 `sha2` + `hmac`
- TLS/HTTP：轻量 HTTPS 客户端（如 `ureq`/`hyper` + `rustls`，支持连接池、超时、响应头 `Date`/`ETag` 读取与 `Range GET` 流式读取）
- UUID / JSON：`uuid`（v4）与最小 `serde`/`serde_json`（仅用于 `refs/*`、`roots/*`）

---

## 10. 面向 Agent 的分阶段开发计划

> **验证范围**：默认回归包含 1,000 轮断电模型检查（`crash_fuzz_preserves_flushed_oracle`）和多线程 GC 测试。依赖真实 S3、NVMe 或 ublk 的用例默认标记为 `ignored`，不能依据默认测试通过推断真机验证成功。
> - 在 `Cubestor/` 下配置独立测试桶及凭据后，执行 `CUBEBLOCK_LIVE_S3=1 cargo test --test s3pool_live -- --ignored`。具备 root 及 `/dev/nvme-fabrics` 的专用测试机可执行 `CUBEBLOCK_LIVE_S3=1 cargo test --test s3pool_cli -- --ignored --test-threads=1`。COS 用例应验证普通 GC 成功及 `--compact` 被拒绝。
> - **历史 COS 跨节点 `memory` 卷实测（非当前版本验收结果，2 GiB 虚拟容量 / 512 MiB 顺序稀疏写，2.43× 压缩 ≈ 210.6 MiB 上传）**：源节点 `publish` 约 `1.6 ~ 3.0s`（原始 `168 ~ 314 MiB/s`）；目的节点 `remote attach --role memory` 约 `0.17 ~ 0.21s`，端到端（`attach + 全量 512 MiB 读校验`）约 `0.91 ~ 1.08s`（有效 `476 ~ 560 MiB/s`）；64 MiB 增量回迁 `attach` 约 `0.15 ~ 0.21s`。
> - **待后续按需演进的可选增强项**：（1）`ublk/worker.rs` `eventfd` 零轮询冷读异步唤醒；（2）守护进程内置周期性 GC 定时器（当前通过 `cubestorcli gc [--compact]` 触发）；（3）Linux 6.6+ 环境下 `ublk USER_RECOVERY` `kill -9` 循环恢复自动化回归。

本节按严格依赖关系拆分为 **8 个可独立验证的里程碑（M0–M7）**。Agent 必须按序推进，**每个里程碑完成且全部验收测试与 `cargo clippy` 通过后**，才能进入下一个里程碑。

### Agent 执行总则

1. **禁止破坏现有后端**：任何修改不得破坏现有 `local` / `overlay` 后端、`nbd` / `nvme` / `ublk` 测试。每个里程碑结束前必须运行现有回归测试。
2. **先写边界与测试，再写热路径**：M1/M2 的断电恢复逻辑必须先落地 `FaultInjectPoolIo`；M3/M6 的远端与 GC 逻辑必须先落地 `InMemoryS3`。
3. **严禁违反核心不变量**：不混用 `O_DIRECT`、不在未落盘前重用 `blk_id`、不持久化 `CACHED_EVICTABLE` 到 Crash Checkpoint、不用本地时钟代替 S3 `Date` 头、不用 `HEAD manifests` 判断远端存活、不在 `cubestorcli` 直接读写在线 `pool_fd`。
4. **提交与归属规范**：遵循仓库 `AGENTS.md`，不添加 `Signed-off-by` 与 `Co-authored-by`，按实际协作方式附上 `Assisted-by:` 或 `Autonomously-by:`；仅在用户明确要求时执行 `git commit`。
5. **推荐验证命令**（在 `Cubestor/` 目录下，或按 `.claude/skills/run-dev/SKILL.md` 在 builder 容器内执行）：
   ```bash
   cargo test --lib s3pool
   cargo test --tests
   cargo clippy --all-targets -- -D warnings
   cargo fmt --check
   ```

---

### Milestone M0：骨架、配置、前端 4Kn DISCARD 与控制口路由

- **前置依赖**：无
- **目标**：搭好 `s3pool` 模块骨架、配置解析与校验、控制口路由及 `ublk` 4Kn `DISCARD` 支持，让 `cubestord` 能识别 `type = s3pool`（暂返回最小 stub）且现有测试全绿。
- **改动/新增文件**：
  - `Cubestor/Cargo.toml`（引入最小依赖）
  - `Cubestor/src/core/backend.rs`（`SessionInfo.can_discard` 默认 `false`；`Backend::handle_control` 默认 `None`）
  - `Cubestor/src/config.rs`（解析第 8 节全部 `[backend]` 键，校验 `pool-device`/`pool-file` 互斥、密钥文件权限 `0600` 与环境变量覆盖）
  - `Cubestor/src/control.rs`（将未知命令或 `S3POOL_*` 转发给 `backend.handle_control`，写命令强制 `allow_mutate == true`）
  - `Cubestor/src/frontend/ublk/{server,worker}.rs`（按 `info.can_discard` 暴露 discard 参数，并将 `UBLK_IO_OP_DISCARD` 路由到 `write_zeroes`）
  - `Cubestor/src/backend/mod.rs`、`Cubestor/src/backend/s3pool/mod.rs`
- **验收标准（DoD）**：
  - 单测覆盖：`pool-device` 与 `pool-file` 同时设置报错、均省略报错、`pool-file` 存在时 `pool-size` 偏小报错、密钥环境变量优先于文件、非 `0600` 密钥文件被拒。
  - `ublk` 单测确认 `can_discard == false` 时原有参数不变，`can_discard == true` 时正确设置 `UBLK_PARAM_TYPE_DISCARD` 且 `DISCARD` 请求调用 `write_zeroes`。
  - 现有 `cargo test --tests` 全部通过。

---

### Milestone M1：本地块池、Superblock A/B、分配器与在线扩容

- **前置依赖**：M0
- **目标**：完成 `PoolIo` 抽象、裸设备/`pool-file` 初始化、Superblock A/B 双槽切换、`alloc_bitmap` + 2 MiB 分组索引、`pending_free` 延迟回收，以及第 8.1 节在线/启动扩容。
- **新增文件**：
  - `Cubestor/src/backend/s3pool/pool.rs`
- **实现要点**：
  - 裸设备用 `BLKGETSIZE64` 获取容量；`pool-file` 不存在时按 `pool-size` `fallocate` 预分配，已存在时按实际长度校验；后端实际长度 `< data_region_offset + total_blocks * 4096` 一律拒绝启动。
  - 支持单块分配与 **连续 `1..=16` 槽分配**（供回填帧只存 `start_blk` 使用）。
  - `resize` 严格按「先扩后端并 `fdatasync` -> 持 `pool_meta_lock` 扩展 `alloc_bitmap` -> 写非活跃 Superblock (`sb_gen + 1`) 并 `fdatasync`」顺序执行；拒绝缩小与 `pool_uuid` 不一致。
- **验收标准（DoD）**：
  - 单测覆盖：首次初始化与二次重开、Superblock A/B 单槽损坏自动回退上一代、`pool_uuid` 错配拒绝启动、连续槽分配与归还、`pending_free` 在 `durable_wal_seq` 推进前绝不重分配。
  - 扩容断电测试（基于 `FaultInjectPoolIo`）：`fallocate` 后断电回退旧容量并可重试；Superblock 落盘后断电重启按新 `total_blocks` 正常识别且已有数据不变。

---

### Milestone M2：页表/ExtentRun、环形 WAL Group Commit、Checkpoint 与单机快照

- **前置依赖**：M1
- **目标**：跑通纯本地完整的单机存储引擎——4Kn 读写/覆盖写/`DISCARD`、本地零拷贝快照/克隆、Leader-Follower Group Commit、双槽 Checkpoint 与断电恢复自检。
- **新增文件**：
  - `Cubestor/src/backend/s3pool/pagetable.rs`
  - `Cubestor/src/backend/s3pool/wal.rs`
  - `Cubestor/src/backend/s3pool/segment.rs`（本阶段实现 `LOCAL_PINNED` 段管理与帧表基础）
  - 补全 `Cubestor/src/backend/s3pool/mod.rs` 本地 `Backend`/`Session` 实现与本地控制口命令（`CREATE`/`SNAPSHOT`/`CLONE`/`DELETE`/`RESIZE`/`STATUS`）
- **实现要点**：
  - 严格实现第 3.3 / 3.5 / 5.1 / 5.2 节：`ExtentRun` 懒展开、写时分配 `L2Page`、封存时 `strong_count == 1` 的 `L2Page` 折叠回 `ExtentRun`、`DISCARD` 先切分 `extents` 再处理共享 `L2Page` 并写一条范围 WAL。
  - 严格实现第 5.1 / 6.1 节：纯覆盖写走 Data-Sync Coalescer（零 WAL），元数据变更走 Group Commit；WAL 50%/80%/90% 三级水位（90% 保留给 `DeleteVolume` 与 `Checkpoint`）；`DeleteVolume` 在卷仍处于 `ATTACHED` 时返回 `EBUSY`；维护并持久化 `pinned_local_segs` 与 `local_pin_refs`。
  - 严格实现第 6.2 节恢复顺序与 `alloc_bitmap` 双重引用 Fail-Stop 硬断言。
- **验收标准（DoD）**：
  - **断电模型检查（Crash Consistency Fuzzing）**：使用 `FaultInjectPoolIo` 运行 >= 500 轮随机负载（并发写、覆盖写、`DISCARD`、快照、克隆、删卷、`FLUSH`、Checkpoint、WAL 回绕），在随机写/刷盘点注入掉电与半页撕裂，断言每次恢复后：
    1. `alloc_bitmap` 零双重引用、零越界、零块泄漏；
    2. 所有已返回成功的快照与已 `FLUSH` 页内容与内存 Oracle 100% 字节一致；
    3. 释放块未刷盘前绝不串给其他卷。
  - 优雅停机 `CleanShutdownCache` 命中测试与 `kill -9`（`clean_shutdown == 0`）强制跳过缓存测试。
  - Linux 6.6+ 环境下挂载 `ublk` 4Kn 设备跑通 `mkfs.ext4 -b 4096`、`fio` 随机读写 + 连续快照 + `fsck`。

---

### Milestone M3：对象格式、轻量 S3 客户端与节点会话租约

- **前置依赖**：M2
- **目标**：实现 64 KiB zstd 帧段与 `Manifest CBMAN001` 编解码、轻量 S3 HTTPS + SigV4 客户端（及 `InMemoryS3`），以及 `roots/nodes/<node_id>-<session_uuid>-<seq>.json` 租约续期、自熔断与断网恢复校验。
- **新增文件**：
  - `Cubestor/src/backend/s3pool/manifest.rs`
  - `Cubestor/src/backend/s3pool/s3client.rs`
  - `Cubestor/src/backend/s3pool/lease.rs`
- **实现要点**：
  - `Segment` 每帧 16 页（64 KiB）独立 zstd 压缩 + 帧 CRC32C + 32B `CBSEG001` Footer；`Manifest` 内联所有段的 `frame_end_offsets`。
  - `node_id` 按第 4.4 节规则从环境/配置透传（`CUBE_SANDBOX_NODE_ID` -> `CUBE_SANDBOX_NODE_IP` -> 非回环 IPv4），拒绝含 `/` 的非法值。
  - 每 10 分钟创建新版本续租；连续 90 分钟失败触发本地自熔断；续租及停机 **禁止删除** `roots/nodes/*`；长断网重连时与 GC 互斥，按来源校验 ref、清单和段，校验未完成前保持 `FENCED`。
  - 所有时间戳（判断租约/候选集）严格使用 S3 响应 `Date` 头，不读本地挂钟。
- **验收标准（DoD）**：
  - 编解码与损坏注入单测：篡改段帧任意 1 字节、Footer CRC、`Manifest` CRC 均立即检出并返回 `EIO`。
  - `InMemoryS3` 租约单测：正常续租、`412` 冲突重建会话、90 分钟失联自熔断、长断网后源 ref 存活无缝恢复、源 ref 已删置 `FENCED`（拒绝读写与发布）、优雅停机保留 `roots/nodes/*`。
  - 本地 MinIO（如环境可用）集成测试验证 SigV4、path/virtual-host 寻址、`Range GET`、`If-Match`/`If-None-Match` 与批量 `DeleteObjects`。

---

### Milestone M4：跨机 `Publish`、`Attach`、`RemoteClone` 与冷读缓存/时钟淘汰

- **前置依赖**：M3
- **目标**：打通完整跨机增量发布、跨机只读/可写挂载、纯远端克隆、合并多帧预读、时钟扫描淘汰与 `role=memory` 后台流式预热。
- **改动/新增文件**：
  - 完善 `Cubestor/src/backend/s3pool/segment.rs`（`CACHED_EVICTABLE`、Singleflight、合并 `Range GET`、`start_blk` 连续槽、时钟扫描淘汰、满盘内存旁路）
  - 完善 `Cubestor/src/backend/s3pool/mod.rs`（`Publish`/`Attach`/`RemoteClone` 状态机、1 小时发布硬超时、内存卷预热与 10% 空闲槽熔断、`role` 持久化）
- **实现要点**：
  - `Publish` 仅上传 `s3_uploaded == false` 的本地段；顺序为「登记在途 Pin -> 传段 -> 传清单 -> 创建新租约版本 -> 写 `refs/snapshots/*` -> `WAL_MARK_SEG_UPLOADED` 降级」；超 1 小时中止且下次重试换新 `seg_uuid`。
  - `Attach` 与 `RemoteClone` 一律执行「`GET ref` -> 将 `active_manifests` 写入新租约版本 -> 二次 `GET ref` 校验（404 撤回，变更则重跑）」。
  - `IMMUTABLE` 读统一先递增 `reader_count` 再解锁 `pread`，防止降级后被时钟扫描提前回收；池满时首帧内存旁路返回，其余预读帧回退 `Absent`，`READ` 永不报 `ENOSPC`。
- **验收标准（DoD）**：
  - 双节点（两个独立 `S3PoolBackend` 实例共享同一 `InMemoryS3`）端到端测试：节点 A 建卷/写/快照/发布 -> 节点 B `Attach` 读校验/写增量/再发布 -> 节点 A 再挂载；验证多轮增量只传未上传段、删除中间快照后孙代快照仍完整可读。
  - 并发竞争测试：20 线程同时冷读同一段触发 Singleflight（仅 1 次合并 `Range GET`）；`Publish` 降级瞬间与并发 `pread` 交错零 UAF；满池状态冷读不报 `ENOSPC`。
  - `role=memory` 挂载测试：验证后台流式预热自动跳过已 `Resident`/`Fetching` 帧，并在空闲槽 `< 10%` 时停止排队；`role=rootfs`/`data` 不触发整卷预热。

---

### Milestone M5：后端多卷 QoS、单卷脏页水位与 `ublk` 零轮询冷读唤醒

- **前置依赖**：M4
- **目标**：落地第 5.4 节后端资源隔离，确保多卷并发读写、`Attach`、`Publish` 与 `memory` 预热互不饿死，并把冷读从定时器重试升级为 `eventfd` 零轮询唤醒。
- **改动/新增文件**：
  - `Cubestor/src/backend/s3pool/qos.rs`
  - `Cubestor/src/backend/s3pool/{mod,segment,s3client}.rs`（接入四级队列、DRR、`codec-threads` 线程池、`s3-buffer-pool-size` 分级预算、单卷脏页 `sync_file_range` + `Error::throttle`）
  - `Cubestor/src/frontend/ublk/worker.rs`（可选增强：为异步挂起读接入 `eventfd` 立即唤醒）
- **验收标准（DoD）**：
  - QoS 隔离测试（`InMemoryS3` 限速模拟）：
    1. 并发 1 个 2 GiB 全量 `Publish` + 5 个 16 MiB 增量 `Publish`：增量快照通过按段 DRR 显著先于大卷完成；
    2. `C2` 后台 `memory` 预热打满读带宽时，新发起的 `C0` `Attach` 与 `C1` 前台缺页立即抢占，延迟保持在低位；
    3. 单个狂写卷超过 `pool-vol-max-dirty-bytes` 仅该卷收到 `Error::throttle`，同机轻载卷 `FLUSH` 延迟不劣化；
    4. `s3-buffer-pool-size` 耗尽后台 75% 配额时 `C2` 正确反压，`C0`/`C1` 仍可申请预留的 25% 正常完成。

---

### Milestone M6：纯 S3 Mark-and-Sweep GC 与无锁 Compaction

- **前置依赖**：M4
- **目标**：实现第 7 节纯 S3 四阶段 GC、摘要缓存与无锁碎片整理，并完成并发线性化压测。
- **新增文件**：
  - `Cubestor/src/backend/s3pool/gc.rs`
- **实现要点**：
  - GC 与 Compaction 共用 `gc/leader.lock` 串行互斥；`S3_Server_Now` 仅取 S3 `Date` 头；按 7.1 预留在途请求时间，每次发出删除前复核锁和时限。无法确认存活集合时不删除清单和段。
  - 过期 `roots/nodes/*` 必须 `DELETE If-Match`，遇 `412` 必须重新 `GET` 并入 $P$。
  - 严格先删未引用的 `manifests/*`，再按 1000 个一批删未引用的 `segments/*`。
  - Compaction 仅重写有效率 `< 25%` 且不在任何活跃节点 `active_manifests` 中的老段，用 `PUT refs/snapshots/* If-Match` 原子切换，`412` 直接放弃。
- **验收标准（DoD）**：
  - **GC 并发线性化测试**（`InMemoryS3` + 可控服务端时钟）：并发跑多节点 `Attach`、`Publish`、`RemoteClone`、多跳克隆接力删中间快照、2 小时过期临界续租（触发 `412`）、发布超时遗留孤儿段、Compaction 并发切换与多轮 GC；断言：
    1. 存活卷与快照冷读零 `404 NoSuchKey`；
    2. 孤儿段与孤儿清单满 6 小时后 100% 回收；
    3. 注入任意 `LIST`/`GET` 5xx 或 Mark 超时后删除计数严格为 0；
    4. 拨快 GC 宿主机本地逻辑时钟不影响基于 S3 `Date` 的 6 小时保护期。

---

### Milestone M7：CLI、Cubelet `--role` 透传、热重启恢复与端到端压测

- **前置依赖**：M5、M6
- **目标**：打通 `cubestorcli` 命令面、`Cubelet` 角色参数透传（不改控制面 proto）、`ublk` `USER_RECOVERY` 守护进程崩溃恢复与上线前全量验证矩阵。
- **改动文件**：
  - `Cubestor/src/bin/cubestorcli.rs`（`create`/`clone`/`attach` 增加 `--role`；新增 `pool resize`、`pool status`、`publish`、`remote-clone`、`gc` 子命令并经控制口转发）
  - `Cubelet/storage/hybrid_store.go` 及调用点（仅在现有 `create`/`clone`/`attach` CLI 调用中按 `memory`/`rootfs` 传入 `--role`，不改 `pkgs/proto`）
  - 端到端测试文件：`Cubestor/tests/s3pool_crash.rs`、`Cubestor/tests/s3pool_gc.rs`、`Cubestor/tests/s3pool_ublk_recovery.rs`
- **验收标准（DoD）**：
  - **上线前三大验证矩阵全部自动化通过**：
    1. **断电模型检查**：>= 1000 轮随机掉电 + 半页撕裂 Fuzzing，零双重引用、与 Oracle 100% 一致；
    2. **GC 并发线性化测试**：多线程跨机生命周期 + 临界续租 + Compaction + GC 零误删、零 404；
    3. **`ublk` 守护进程故障恢复测试**：`fio` 混合随机读写 + 连续快照负载下循环 `kill -9 cubestord` 并重启，内核 `QUIESCED -> LIVE` 自动重发期间 Guest 零 I/O 报错、`fsck` 零不一致。
  - `Cubelet/storage` 单测通过，验证 `CreateMemoryVolume` / `CommitTemplateMemory` 传入 `--role memory`，rootfs 路径传入 `--role rootfs`。
  - 性能基线回归：对比现有 Cubestor 基准，确认单机快照/克隆、跨机 `Publish` 上传耗时与高并发跨机 `Attach`/恢复满足预期。
