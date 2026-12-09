# snapsnap — 本地内容寻址快照库

`snapsnap` 把"只含普通文件的目录"保存为持久、可复现的版本，面向固件验证团队
对离线实验机上回放目录的封存与复现需求。纯 Python 标准库实现，无第三方依赖。

## 能力

- **持久版本**：保存目录快照，记录每个文件的相对路径、字节数与 SHA-256；
  支持按版本 id（`v0000000001`）或唯一名称（如 `run-42`）引用。
- **内容去重**：跨版本、跨路径的相同字节只存一份载荷
  （`objects/<sha256 前2位>/<其余62位>`，写临时文件 + fsync + 原子改名）。
- **列出 / 删除 / 校验 / 恢复**：
  - 删除只移除版本引用，载荷在 `gc` 前保持不变；
  - 校验按 `版本:相对路径` 报告每个**缺失 / 损坏**的载荷，其余版本与文件
    仍可正常恢复；恢复到新目录时相对路径与字节与保存时完全一致。
- **多进程并发**：多个进程可同时打开同一仓库进行备份、删除、回收。
- **在线重建索引与日志整理**：SQLite 索引是事件日志的纯派生品，维护人员可仅凭仓库
  元数据重建；`rebuild`（以及等价的 `compact` 命令）在重建索引的同时把整条事件流折叠
  成一个去重的 `compact_snapshot` 帧——各版本重复携带的同构路径清单只存一份路径字典，
  已删除版本的提交与删除记录从权威日志中消失，并顺带执行 pin 安全的载荷回收；整理期间
  其他进程的备份、删除不受阻塞。
- **崩溃安全**：重建进程被 `kill -9` 后，仓库仍可用已提交索引打开，
  已提交版本不丢，并可再次完成重建。

## 目录结构

```
<repo>/
├── format                 # 仓库格式版本
├── log/append.log         # 唯一权威元数据：带 CRC 的事件帧；整理后可含一个
│                          #   compact_snapshot 去重快照帧 + 其后的尾部事件帧
├── objects/ab/cd…ef       # 内容寻址载荷（SHA-256，两级分桶）
├── index/
│   ├── CURRENT            # 当前索引代号（原子写指针文件）
│   └── index-0000000001.sqlite
├── locks/                 # flock 锁文件（commit / rebuild / gc）
├── pins/                  # 进行中备份的事务 pin（共享 flock 保护载荷）
└── tmp/                   # 载荷入库临时文件（GC 顺带清理过期残留）
```

## 安装

本库只使用 Python 标准库，无需安装任何第三方包。

**零安装直接使用**（推荐，离线实验机适用）：

```bash
python3 /path/to/snapsnap/snapsnap_cli.py --help
```

脚本调用时把 `/path/to/snapsnap` 加入 `sys.path` 即可：

```python
import sys
sys.path.insert(0, "/path/to/snapsnap")
from snapsnap import Repository
```

在具备 `pip`/`setuptools` 的环境中也可以常规安装，得到 console 入口
`snapsnap`：

```bash
python3 -m pip install .
```

## 命令行用法

```bash
snapsnap init /var/lib/snapshots

snapsnap save   /var/lib/snapshots /data/replay-run-42 --name run-42
snapsnap list   /var/lib/snapshots
snapsnap show   /var/lib/snapshots run-42
snapsnap verify /var/lib/snapshots                 # 校验所有版本
snapsnap verify /var/lib/snapshots run-42          # 只校验一个版本
snapsnap restore /var/lib/snapshots run-42 /tmp/recovered-run-42
snapsnap delete /var/lib/snapshots run-42
snapsnap gc     /var/lib/snapshots                 # 真正释放无人使用的载荷
snapsnap rebuild /var/lib/snapshots                # 重建索引并压缩重复清单/删除历史
snapsnap compact /var/lib/snapshots                # 与 rebuild 等价的整理别名
snapsnap rebuild /var/lib/snapshots --index-only   # 只重建索引，不动事件日志
```

所有数据型命令支持 `--json`，便于脚本调用。退出码：`0` 成功；`1` 校验/恢复
发现载荷缺失或损坏；`2` 用法或仓库错误。

## Python 库用法

```python
from snapsnap import Repository

repo = Repository.init("/var/lib/snapshots")
info = repo.save("/data/replay-run-42", name="run-42")

for version in repo.list_versions():
    print(version.version_id, version.name, version.file_count)

report = repo.verify("run-42")
if not report.ok:
    for err in report.errors:
        print(err.version_id, err.relpath, err.reason, err.object_hash)

repo.restore("run-42", "/tmp/recovered-run-42")
repo.delete("run-42")
repo.gc()
repo.rebuild_index()  # 默认同时压缩重复清单/删除历史并回收失效载荷
repo.compact()        # 等价的显式整理入口（alias）
```

关键数据类型：`FileEntry(path, hash, size)`、`VersionInfo(...)`、
`VerifyReport`（含 `errors` 与 `affected_paths()`）、`RestoreReport`、
`GCReport`。

## 并发与一致性保证

### 写入路径（save / delete）

1. `save` 先创建事务 pin（`pins/` 下的共享 `flock` 文件），每发现一个哈希
   就记入 pin，再把载荷原子放入对象库；
2. 提交阶段获取 `locks/commit.lock` 排他锁，把一条带 CRC 的事件
   （`commit` 或 `delete`）追加到 `log/append.log` 并 `fsync`，然后在同一
   串行点把事件应用到 SQLite 索引。
3. 进程被杀时 `flock` 由内核自动释放，pin 不会永久存在；日志最多留下一个
   不完整尾帧，下次任何操作在 commit 锁内截断到最后一个完整帧。

### 垃圾回收（gc）

- GC 先在 commit 锁内校准日志，再**重放权威日志**（而不是可能滞后的索引）
  得到当前所有已提交版本引用的存活哈希集合；
- 与每个活跃 pin 的排他锁尝试取交集：取锁失败说明备份仍在进行，pin 中列出
  的哈希全部保留；取锁成功说明 pin 已失效，直接删除；
- 因此 GC 只会释放"无任何已提交版本引用、且无进行中备份使用"的载荷，
  并顺带清理过期的 tmp 残留与空分桶目录。

### 在线索引重建与日志整理（rebuild / compact）

`rebuild` 默认执行"索引重建 + 日志压缩 + 失效载荷回收"的一体化整理；`compact`
是同一操作的别名，`rebuild --index-only` 保留旧的纯索引重建行为。

1. 取 `rebuild.lock`，再短暂取 `commit.lock` 快照当前日志并确定新代号，同时把事件流
   归约为当前存活版本状态，随后**立即释放 commit 锁**；
2. 在独立的新 SQLite 文件中构建规范化的紧凑索引（路径/哈希各存一张字典表，
   `files` 视图保持 `version_id, relpath, object_hash, size` 查询形状），长耗时阶段
   不阻塞任何写入；
3. 重新获取 `commit.lock` 进入短暂停写期：只重放快照之后产生的**尾部事件**，然后把
   完整存活状态编码成一个去重的 `compact_snapshot` 帧（全局路径字典 + 全局哈希字典 +
   每版 `[路径号, 哈希号, 大小]` 三元组，**保留原始 `v<seq>` 版本号**），以临时文件 +
   fsync + 原子改名替换 `log/append.log`，再原子改写 `index/CURRENT` 指针、删除所有
   旧代号索引与候选残留，释放锁；
4. 重连新索引后执行一次 pin 安全的 `gc`，回收已删除历史与无引用载荷。

停写期间处理的版本/引用记录数只随**待同步的变更事件数**线性增长（事件按
主键 upsert/删除，无全表扫描）；历史规模只影响不阻塞写入的构建阶段。
切换后的查询立刻反映切换前所有成功的新增与删除。

压缩后的日志仍然是带 CRC 的标准 `SNAP` 帧序列：即使查询索引整体丢失，打开仓库时会
仅凭 `compact_snapshot` 帧（及其后的尾部事件）自动重建索引，并可按原始版本号恢复每个
文件的相对路径与字节。对"16 个版本 × 128 个 200 字符共享路径、不同载荷合计不足
1 KiB、另有 32 个同规模已删除版本"的场景，整理完成并关闭句柄后，仓库内全部普通文件
长度之和约 210 KiB（ASCII 路径）/ 300 KiB（多字节长路径），低于 384 KiB 上限。

### 强制终止后的恢复

- 整理在提交 `CURRENT` 指针或替换日志前的任何时刻被杀，都只会留下不被引用的候选
  索引/压缩临时文件；旧日志、旧索引与全部已提交版本继续可用（内核释放 flock）；
- 日志替换与指针切换都在 `commit.lock` 串行点内以原子改名完成：先落定压缩日志、
  再切换指针，任一顺序下旧代索引的 `last_seq` 都已覆盖全部已确认事件；
- 打开仓库时若 `CURRENT` 缺失、索引文件丢失或不是合法 SQLite，会自动依据日志
  （含压缩快照帧）重建；
- 候选残留文件在后续重建中按代号保留策略与目录清扫清理；重试一次即可完成整理并
  达到空间上限。

## 自动化验证

测试全部使用仓库内自带的本地夹具，不访问网络、不依赖第三方包：

```bash
python3 run_checks.py          # 全量验证（约 35 秒，预算 80 秒）
python3 run_checks.py -v       # 详细输出
python3 run_checks.py tests.test_core   # 单个模块
```

覆盖内容：

| 模块 | 覆盖点 |
| --- | --- |
| `tests/test_core.py` | 保存/列出/恢复字节一致、跨版本去重、重名拒绝、符号链接拒绝、缺失与损坏载荷的逐路径报告、共享载荷损坏影响全部相关版本 |
| `tests/test_gc.py` | 空仓库回收、失效 pin 清理与活跃 pin 保护、tmp 残留宽限期清理、重复 GC 稳定性与空分桶清理 |
| `tests/test_rebuild.py` | 重建结果等价、仅靠日志自动重建、损坏索引自动重建、损坏日志尾帧截断、重建中被 `kill -9` 后仓库仍可用且可再次重建 |
| `tests/test_rebuild_linearity.py` | 重建停写期成本只随尾部变更线性增长，与历史版本总量无关 |
| `tests/test_compaction.py` | 16×128×200 字符共享路径 + 32 个已删除版本的整理：总量 ≤384 KiB、丢索引后按原版本号逐字节恢复、`kill -9` 后重试、整理中并发保存/删除、重复整理稳定 |
| `tests/test_concurrency.py` | 4 进程并发备份、备份/删除/GC 交错、GC 不能回收进行中备份的载荷、重建与持续写入并行且结果与日志重放一致 |
| `tests/test_cli.py` | CLI 全生命周期、JSON 输出、损坏时退出码 1、仓库错误退出码 2 |

## 设计取舍

- 只支持普通文件：符号链接、设备文件等在 `save` 时显式报错，避免恢复时
  产生歧义；空目录不单独记录（回放关注文件载荷）。
- 事件日志的无限增长由"日志即权威、索引可重建"的模型隔离：`rebuild`/`compact`
  在停写点把完整存活状态折叠为一个去重快照帧并替换日志（旧的重复清单与已删除历史
  随之物理消失），新事件继续以带 CRC 的追加帧记录；需要完整审计轨迹的部署可在整理前
  自行归档 `log/append.log`。
- 恢复目标必须不存在或为空目录，防止静默覆盖同事的现有数据。
