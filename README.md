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
- **在线重建索引**：SQLite 索引是事件日志的纯派生品，维护人员可仅凭仓库
  元数据重建；重建期间其他进程的备份、删除、回收不受阻塞。
- **崩溃安全**：重建进程被 `kill -9` 后，仓库仍可用已提交索引打开，
  已提交版本不丢，并可再次完成重建。

## 目录结构

```
<repo>/
├── format                 # 仓库格式版本
├── log/append.log         # 唯一权威元数据：带 CRC 的追加事件日志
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
snapsnap rebuild /var/lib/snapshots                # 在线重建索引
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
repo.rebuild_index()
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

### 在线索引重建（rebuild）

1. 取 `rebuild.lock`，再短暂取 `commit.lock` 只记录当前日志末尾偏移并确定新
   代号，随后**立即释放 commit 锁**（不在锁内做全量扫描）；
2. 在独立的新 SQLite 文件中**流式**重放日志快照前缀（长耗时阶段，不阻塞任何
   写入）；
3. 重新获取 `commit.lock` 进入短暂停写期：只重放快照之后的**尾部事件**，
   然后原子改写 `index/CURRENT` 指针并释放锁。

停写期间处理的版本/引用记录数只随**待同步的变更事件数**线性增长（事件按
主键 upsert/删除，无全表扫描）；历史规模只影响不阻塞写入的构建阶段。
切换后的查询立刻反映切换前所有成功的新增与删除。

索引的 `meta` 表会记录**最后已应用日志帧的字节偏移**，因此打开仓库与追赶
其他进程的新提交时只从该偏移向后流式解码，成本只与新增字节数相关。

### 强制终止后的恢复

- 重建在提交 `CURRENT` 指针前的任何时刻被杀，都只会留下一个不被引用的
  候选索引文件；旧索引与全部已提交版本继续可用；
- **打开仓库时**若 `CURRENT` 缺失、索引文件丢失、不是合法 SQLite、缺少必需
  的表，或写索引时遇到损坏，都会自动依据日志重建；
- 修复动作总在**不持有 commit 锁**时执行：先探测，再取 `rebuild.lock`，
  取锁后重查一次（多个进程同时发现索引丢失时只有一个真正重建），因此不会
  出现"持 commit 锁再重建"导致的自我死锁；旧句柄缓存的索引文件若被删除或
  替换（inode 改变），下次访问会自动丢弃连接并重新打开/重建；
- 候选残留文件在后续重建中按代号保留策略清理。

### 内存约束

日志可以增长到数百 MiB，所有内部路径都按"流式、有限内存"设计，可在
64 MiB 虚拟地址空间内完成整个作业（打开、列版本、校验、恢复、保存、删除、
GC、重建）：

- 日志逐帧解码（`iter_log`），从不把整段历史放进列表；
- 索引构建按批提交，使用较小的 SQLite 页缓存；
- GC 的存活对象集合重放到**临时 SQLite 文件**，再与排序后的对象目录做流式
  归并，而不是在内存里维护哈希表；
- 索引记录的字节偏移让常规追赶只扫描新增的日志尾部。

在 64 MiB 上限下，约 100 MiB、绝大多数版本已删除、每个保留版本 256 个文件
的旧格式历史也能完成上述全部操作；`tests/test_index_recovery.py` 用
`RLIMIT_AS` 对此做了自动化验证。

## 自动化验证

测试全部使用仓库内自带的本地夹具，不访问网络、不依赖第三方包：

```bash
python3 run_checks.py          # 全量验证（约 65 秒，预算 80 秒）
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
| `tests/test_concurrency.py` | 4 进程并发备份、备份/删除/GC 交错、GC 不能回收进行中备份的载荷、重建与持续写入并行且结果与日志重放一致 |
| `tests/test_cli.py` | CLI 全生命周期、JSON 输出、损坏时退出码 1、仓库错误退出码 2 |
| `tests/test_index_recovery.py` | 索引丢失后已打开句柄与新进程均自动恢复、恢复后并发保存/删除、重开仓库按相对路径还原全部保留版本；约 100 MiB 旧格式历史在 64 MiB 地址空间（`RLIMIT_AS`）内完成全套操作 |

## 设计取舍

- 只支持普通文件：符号链接、设备文件等在 `save` 时显式报错，避免恢复时
  产生歧义；空目录不单独记录（回放关注文件载荷）。
- 事件日志无限增长问题由"日志即权威、索引可重建"的模型隔离：后续可在
  停写点做日志压缩，当前版本保留完整审计轨迹。
- 恢复目标必须不存在或为空目录，防止静默覆盖同事的现有数据。
