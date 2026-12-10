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
│   └── index-0000000001.sqlite(+wal/-shm)
├── locks/                 # flock 锁文件（commit / rebuild / gc）
├── pins/                  # 进行中备份的事务 pin（共享 flock 保护载荷）
└── tmp/                   # 载荷入库临时文件与封存暂存（GC 顺带清理残留）
```

### 事件日志与平坦内存

单个版本可含约 3.2 万条相对路径（每条约 600 字节，路径允许扩展汉字）。
为让单个进程在 **64 MiB 地址空间** 内完成封存、列出与恢复，写入与读取
全链路都是流式的，驻留内存与版本内文件数无关：

- 新写入使用 **v2 流式帧**（魔数 `SN2 `）：12 字节帧头（魔数/帧长/整帧
  CRC32）后接一行元数据、每个文件一行、最后一行 `{"end":true}` 封存标记。
  帧先在 `tmp/` 临时文件中逐行写出并增量计算 CRC，再整体拼接到日志，因此
  其它进程绝不会读到半个帧；只有读到封存行且整帧 CRC 校验通过，该版本才
  可见。写到一半断电只可能在日志尾部留下一个撕裂帧，下次打开即在 commit
  锁内截断。
- 旧仓库的 **v1 整帧格式**（魔数 `SNAP`）仍可正常读取、重建，并可在其后
  追加 v2 帧（两种格式可混读）。
- 目录遍历、载荷入库、事务 pin（追加写而非全量重写）、日志帧、SQLite 索引
  写入（固定 512 行/事务的批量提交）、校验与恢复全部逐行/逐块处理，不把整
  个文件清单驻留内存。封存期间的文件清单先落 `tmp/` 暂存文件。
- 索引是日志的派生品：打开仓库时若发现索引的事件水位**高于**日志中最后一个
  完整帧（即索引收录了一个日志被撕裂的半截封存），会丢弃该索引并仅凭日志
  重建，保证半截封存永远不可见。
- 索引采用 SQLite WAL 模式，两个进程可同时打开同一份索引文件（一读一写或
  交替写），配合 flock 提交锁串行化变更。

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

1. `save` 先创建事务 pin（`pins/` 下的共享 `flock` 文件），逐文件扫描源目录：
   每发现一个哈希就**追加**记入 pin，再把载荷原子放入对象库，同时把该文件
   的元数据行追加到 `tmp/` 暂存文件——全程不积累与文件数等量的内存结构；
2. 提交阶段获取 `locks/commit.lock` 排他锁，从暂存文件逐行读出文件清单，以
   流式 v2 帧（带 CRC 与封存行）追加到 `log/append.log` 并 `fsync`，然后在同一
   串行点把该帧逐行应用到 SQLite 索引（固定大小的批量事务）；
3. 进程被杀时 `flock` 由内核自动释放，pin 不会永久存在；日志最多留下一个
   不完整尾帧，下次任何操作在 commit 锁内截断到最后一个完整帧。若索引水位
   越过了日志的最后完整帧，则按日志重建索引，半截封存不会可见。

### 垃圾回收（gc）

- GC 先把索引追到与权威日志一致（commit 锁内校对撕裂尾帧与事件水位），再从
  索引的 `refcounts` 表**流式**读出当前所有已提交版本引用的存活哈希集合——
  索引在该快照点是日志的精确派生品，因此无需把整条日志读进内存；
- 与每个活跃 pin 的排他锁尝试取交集：取锁失败说明备份仍在进行，pin 中列出
  的哈希全部保留；取锁成功说明 pin 已失效，直接删除；
- 因此 GC 只会释放"无任何已提交版本引用、且无进行中备份使用"的载荷，
  并顺带清理过期的 tmp 残留与空分桶目录。

### 在线索引重建（rebuild）

1. 取 `rebuild.lock`，再短暂取 `commit.lock` 快照当前日志并确定新代号，
   随后**立即释放 commit 锁**；
2. 在独立的新 SQLite 文件中重放全部历史事件（长耗时阶段，不阻塞任何写入）；
3. 重新获取 `commit.lock` 进入短暂停写期：只重放快照之后产生的**尾部事件**，
   然后原子改写 `index/CURRENT` 指针并释放锁。

停写期间处理的版本/引用记录数只随**待同步的变更事件数**线性增长（事件按
主键 upsert/删除，无全表扫描）；历史规模只影响不阻塞写入的构建阶段。
切换后的查询立刻反映切换前所有成功的新增与删除。

### 强制终止后的恢复

- 重建在提交 `CURRENT` 指针前的任何时刻被杀，都只会留下一个不被引用的
  候选索引文件；旧索引与全部已提交版本继续可用；
- 打开仓库时若 `CURRENT` 缺失、索引文件丢失或不是合法 SQLite，会自动依据
  日志重建；
- 候选残留文件在后续重建中按代号保留策略清理。

## 自动化验证

测试全部使用仓库内自带的本地夹具，不访问网络、不依赖第三方包：

```bash
python3 run_checks.py          # 全量验证（约 45 秒，预算 80 秒）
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
| `tests/test_resource_limits.py` | 每进程 64 MiB 地址空间（`RLIMIT_AS`）下数千扩展汉字路径版本的保存/列出/恢复、两个受限进程并发各封存一个版本且重开一致、断电撕裂封存不可见而旧封存完整、删除版本重建后不复活 |
| `tests/test_concurrency.py` | 4 进程并发备份、备份/删除/GC 交错、GC 不能回收进行中备份的载荷、重建与持续写入并行且结果与日志重放一致 |
| `tests/test_cli.py` | CLI 全生命周期、JSON 输出、损坏时退出码 1、仓库错误退出码 2 |

## 设计取舍

- 只支持普通文件：符号链接、设备文件等在 `save` 时显式报错，避免恢复时
  产生歧义；空目录不单独记录（回放关注文件载荷）。
- 事件日志无限增长问题由"日志即权威、索引可重建"的模型隔离：后续可在
  停写点做日志压缩，当前版本保留完整审计轨迹。
- 恢复目标必须不存在或为空目录，防止静默覆盖同事的现有数据。
