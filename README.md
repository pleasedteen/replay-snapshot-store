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
  - 校验与恢复共用同一个**读视图**：打开时在同一时点固定版本集合与
    文件清单，之后的保存、删除、回收和索引重建都不影响在途读取；新打开
    的读视图立即反映删除；
  - 校验按 `版本:相对路径` 报告每个**缺失 / 损坏**的载荷，其余版本与文件
    仍可正常恢复；恢复到新目录时相对路径与字节与保存时完全一致。
- **多进程并发**：多个进程可同时打开同一仓库进行备份、删除、回收、
  校验与恢复；在途读视图通过读租约保护其需要的载荷。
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
├── reads/                 # 在途读视图的读租约（共享 flock 保护载荷）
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

# 需要跨多次读取保持同一时点时，显式持有一个读视图：
with repo.read_view("run-42") as view:
    files = view.list_files()          # 打开时固定的文件清单
    assert view.verify().ok
    view.restore("/tmp/recovered-run-42")  # 期间的 delete/gc/rebuild 不影响它

repo.delete("run-42")
repo.gc()
repo.rebuild_index()
```

关键数据类型：`FileEntry(path, hash, size)`、`VersionInfo(...)`、
`VerifyReport`（含 `errors` 与 `affected_paths()`）、`RestoreReport`、
`GCReport`、`ReadView`（固定时点的只读视图，可用 `with` 管理生命周期）。

## 并发与一致性保证

### 写入路径（save / delete）

1. `save` 先创建事务 pin（`pins/` 下的共享 `flock` 文件），每发现一个哈希
   就记入 pin，再把载荷原子放入对象库；
2. 提交阶段获取 `locks/commit.lock` 排他锁，把一条带 CRC 的事件
   （`commit` 或 `delete`）追加到 `log/append.log` 并 `fsync`，然后在同一
   串行点把事件应用到 SQLite 索引。
3. 进程被杀时 `flock` 由内核自动释放，pin 不会永久存在；日志最多留下一个
   不完整尾帧，下次任何操作在 commit 锁内截断到最后一个完整帧。

### 读路径（verify / restore）与读视图

校验和恢复不再各自随手查询索引，而是统一经过同一个**读视图**
（`Repository.read_view()`，`verify`/`restore` 内部也使用它）：

1. 打开读视图时在 `commit` 锁内一次性完成日志追平、版本集合解析与所选
   版本的文件清单读取，**版本集合和文件清单在同一时点固定**；清单物化
   到内存，随后的载荷读取不再访问 SQLite；
2. 同一临界区内创建**读租约**（`reads/` 下的共享 `flock` 文件），把清单
   引用的全部哈希写入租约。租约在视图关闭（或进程退出）前持续有效；
3. 视图打开之后发生的 save/delete/rebuild 都不会改变它：在途读取始终按
   原清单读完；而删除对**新打开**的读视图立即生效（新版本解析不到已删除
   的版本）；
4. 索引重建切换代号、甚至旧索引文件被清理时，在途读取也不受影响，因为
   清单已在内存、载荷受读租约保护。

### 垃圾回收（gc）

- GC 采用两阶段，避免长耗时回收阻塞写入与新读：
  1. **快照阶段（短暂持 commit 锁）**：校准日志，记录日志有效尾偏移，
     并扫描全部活跃 pin 与读租约；随后**释放锁**，在锁外重放权威日志
     （而不是可能滞后的索引）得到存活哈希集合、枚举对象库并圈定候选
     待删载荷；
  2. **定案阶段（再次短暂持 commit 锁）**：只重放快照之后产生的日志
     尾部事件、重新扫描租约，仅删除在定案时点仍无任何引用的候选载荷。
- 所有租约都在 `commit` 锁内创建，因此一个载荷要么在快照阶段已被某个
  活跃 pin / 读租约 / 已提交版本覆盖，要么在定案阶段被重新确认；GC
  只会释放"无任何已提交版本引用、无进行中备份、且无在途读视图使用"的
  载荷，并顺带清理过期的 tmp 残留与空分桶目录。
- 读进程被 `kill -9` 时内核自动释放 `flock`，其读租约成为失效文件；
  下一轮 GC 扫描时删除该租约，并回收仅为该读视图保留的载荷。
- 写路径在提交前还会防御性地复查每个待引用载荷是否存在，缺失则按
  pin 中记录的源文件重新入库，保证已提交版本永远不会引用缺失载荷。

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
python3 run_checks.py          # 全量验证（约 46 秒，预算 80 秒）
python3 run_checks.py -v       # 详细输出
python3 run_checks.py tests.test_core   # 单个模块
```

覆盖内容：

| 模块 | 覆盖点 |
| --- | --- |
| `tests/test_core.py` | 保存/列出/恢复字节一致、跨版本去重、重名拒绝、符号链接拒绝、缺失与损坏载荷的逐路径报告、共享载荷损坏影响全部相关版本 |
| `tests/test_gc.py` | 空仓库回收、失效 pin 清理与活跃 pin 保护、tmp 残留宽限期清理、重复 GC 稳定性与空分桶清理 |
| `tests/test_read_views.py` | 读视图固定版本集合与清单、视图不受后续 save/delete/gc/rebuild 影响、新读立即反映删除、读租约保护与释放、缺失/损坏逐路径报告 |
| `tests/test_rebuild.py` | 重建结果等价、仅靠日志自动重建、损坏索引自动重建、损坏日志尾帧截断、重建中被 `kill -9` 后仓库仍可用且可再次重建 |
| `tests/test_rebuild_linearity.py` | 重建停写期成本只随尾部变更线性增长，与历史版本总量无关 |
| `tests/test_concurrency.py` | 4 进程并发备份、备份/删除/GC 交错、GC 不能回收进行中备份的载荷、重建与持续写入并行且结果与日志重放一致 |
| `tests/test_read_concurrency.py` | 在途恢复穿越 delete/GC/索引切换、删除立即对新读生效、读进程被 `kill -9` 后下轮 GC 回收仅为其保留的载荷、持续读与 save/delete/gc/rebuild 混合负载 |
| `tests/test_cli.py` | CLI 全生命周期、JSON 输出、损坏时退出码 1、仓库错误退出码 2 |

## 设计取舍

- 只支持普通文件：符号链接、设备文件等在 `save` 时显式报错，避免恢复时
  产生歧义；空目录不单独记录（回放关注文件载荷）。
- 事件日志无限增长问题由"日志即权威、索引可重建"的模型隔离：后续可在
  停写点做日志压缩，当前版本保留完整审计轨迹。
- 恢复目标必须不存在或为空目录，防止静默覆盖同事的现有数据。
