# rehearsal_assets

演出库（asset library）的分支化存储：管理员在当前正式版 `main` 上开出两套排练库
（分支），各场组独立改写；正式库继续收资料、删除退役版本并整理（compact）。
分支之间、分支与父库之间在 fork 确认之后的写入与删除彼此隔离；父库删除资料不会
让仍可查询的分支丢失原版。

仅依赖 Python 3.11 标准库（`sqlite3`、`hashlib`、`fcntl` 等），无需安装第三方包。

## 运行清单

- 核验（单元/并发/强停恢复/资源门禁，本机约 5 秒，磁盘繁忙时更久）：

  ```bash
  python3 -B -m unittest discover -s tests -v
  ```

- 终端演示（语义隔离、规模比例、SIGKILL 恢复、三进程并发）：

  ```bash
  python3 -B scripts/demo.py
  ```

- 完整 100 万份 × 512 字节验收（fork 写盘 ≤512 KiB、RSS ≤128 MiB、
  整理后合计 ≤ 初始 1.15×，并含删除保留与重开校验）：

  ```bash
  python3 -B scripts/scale_check.py \
      --path /tmp/ra-scale-1m --assets 1000000 \
      --branch-changes 1000 --batch 4000
  ```

  脚本最后输出 `RA_REPORT {...}`，任一门禁失败时退出码非零。

## Python 接口

```python
import rehearsal_assets as ra

store = ra.open_store("/path/to/library-dir")   # 不存在则创建，自动建立 main

# 批写：changes 为 {资产名: 内容} 或 (name, value) 可迭代对
store.apply("main", {"asset-1": b"bytes", "empty": b""})
store.apply("main", {"asset-1": None})          # None / ra.DELETE 表示删除

store.get("main", "asset-1")                    # bytes；缺项/已删 -> None；b"" 是真实空内容

handle = store.open_branch("venue-a")            # 可跨调用持有的读写句柄
handle.apply({"x": b"y"})
handle.get("x")
handle.close()

store.fork("main", "venue-a")                   # 元数据级分支；重名 -> ValueError
store.drop("venue-a")                           # 删除分支；共享内容仍被子分支保留
store.branches()                                # ["main", "venue-a", ...]
store.compact()                                 # GC + VACUUM，返回回收统计
store.close()
```

约定与异常：

- 资产内容只接受 `bytes`/`bytearray`/`memoryview`；`b""` 是有效资产，`None` 或
  `ra.DELETE` 是删除标记，二者与“缺项返回 `None`”严格区分。
- 资产名按 Python 字符串（UTF-8）处理；分支名是普通字符串标识，正式库固定为
  `main`。
- 分支或资产不存在：`get` 对缺项返回 `None`；对未知分支调用
  `apply/get/fork/drop/open_branch` 抛 `KeyError`。
- `fork(parent, name)` 中 `name` 已存在（含 `main`）时抛 `ValueError`，且整笔
  拒绝、不产生任何副作用。
- `open_branch(name)` 返回的句柄绑定分支的内部 id + uuid 世代；分支被
  `drop` 后，或同名分支被删除并重新创建后，旧句柄的任何读写都抛 `KeyError`，
  绝不会触及新分支。
- `drop` 一个中间分支后，从它创建的子分支仍可正常读写（共享的不可变覆盖层与
  内容按可达性保留）。

## 存储设计（如何满足量化与可靠性约束）

目录内核心文件：

- `rehearsal_assets.db`：单个 SQLite 数据库（WAL、`synchronous=FULL`、
  16 MiB 页缓存上限）。
- `rehearsal_assets.db-wal` / `-shm`：SQLite WAL 附属文件。
- `.rehearsal.lock`：跨进程 `fcntl.flock` 咨询锁，串行化复合写操作与
  compact。

数据模型：

- `blob`：按 SHA-256 内容寻址的去重字节表（`WITHOUT ROWID` 聚簇主键），
  所有分支共享同一份内容，fork 不复制任何资产字节。
- `entry(layer_id, name, hash)`：覆盖层条目；`hash IS NULL` 为删除墓碑。
- `layer`：覆盖层。分支有一个可变活动层；fork 父分支时把其活动层**原地封存**
  为不可变层，并挂到父分支与子分支的有序链上——只写少量元数据（实测 fork 的
  `write()` 字节数约 25 KiB，远低于 512 KiB）。
- `snapshot` / `snapshot_entry`：完整基础索引（初始批量载入与后续整理可使用）。
- `branch`：分支行（唯一 name + 随机 uuid 世代）；`branch_layer` 记录有序封存链。

读取顺序：分支活动层（最高优先）→ `branch_layer` 有序链（新→旧）→ 基础
`snapshot_entry`；墓碑命中即返回 `None`。

隔离与保留：fork 确认后，父/子各自写入自己的活动层；父库删除只写墓碑，旧内容
仍被 fork 时锚定的封存层/快照引用。`compact()` 在一个事务内按所有存活分支
（含已删除中间分支的子分支）的锚点计算可达集，删除不可达的 entry/layer/
snapshot/blob，随后 `VACUUM` 重排。因此两套分支各改 1000 份后，总体积只增加
约 2000 份新内容与少量索引，比例远低于 1.15。

崩溃与并发：

- 每个 `apply`（无论批多大）、`fork`、`drop` 都是单个原子事务；强杀进程
  （SIGKILL）后 SQLite WAL 自动恢复：已确认提交的批写/分支完整成立，未提交的
  大批写整笔回滚。
- 跨进程写入经 `.rehearsal.lock` 与 SQLite 写锁 + `busy_timeout` 双重串行化；
  三个独立进程同时操作 main / 两套分支已由 `tests/test_concurrency.py` 覆盖。
- 强停 fork/drop/compact 后同目录重开的恢复由 `tests/test_crash.py` 以
  SIGKILL 子进程方式覆盖。

## 测试布局

- `tests/test_api.py`：全部语义、异常、句柄世代、中间分支删除、重开持久化。
- `tests/test_concurrency.py`：三进程并发 + 父删原版保留 + compact。
- `tests/test_crash.py`：在大批写 / fork / drop / compact 进行中 SIGKILL，
  重开校验原子性与完整性。
- `tests/test_resources.py`：以缩小规模运行 `scripts/scale_check.py`，断言
  512 KiB / 128 MiB / 1.15× 门禁。
- `scripts/ra_worker.py`：测试与演示使用的独立进程工作器。
