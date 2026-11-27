# 大页连续内存整理演练（Flask + SQLite）

一个可交互的内存整理/页缓存回源演练台：用 SQLite 表模拟 16 个 4 KiB 内存槽和后备盘，
演示连续 4 槽目标区、干净页释放、脏页搬迁/写回、整理暂停期间虚拟机读写、缺页重缓存、
直读直写、写回失败后的整批事务回滚，以及四槽腾齐后立即分配给新虚拟机。

本版还模拟“来宾只改几个字节也整页落盘”的写放大治理：

- 后备盘页有 `legacy`（旧库/旧页）与 `delta1`（新格式）两种格式；
- 新格式页**等长改写**、且全部 UTF-8 字节差异落在一段连续 **64 字节**窗口内时，
  按紧凑增量记录计入实际写量，**每页最多计 256 字节正文**；
- 变长改写、差异窗口超过 64 字节时按完整最新正文计；旧页首次改写按**整页格式转换**计，
  转换正文同样计入；
- 网页/API 可设置**本批正文字节上限** `byte_budget`（别名 `byte_quota`/`byte_limit`/
  `body_byte_limit`/`max_body_bytes`），落盘暂存也占额度；规划在搬页、写回页数、
  字节三重限额内用子集最优选择“尽可能多腾槽”；
- 可把**首个待写回页的改动落盘暂存**（`writeback_staging` 表）后暂停提交：
  提交前槽位照旧、`disk_pages` 上的已生效原文不变，因此“回源”仍读旧的已生效盘页；
  暂停期间区外无空槽时，另一未缓存页仍可直接写盘；
- 继续时按**最新槽内页文、盘上原文、当前槽位**重算，仍有效（页文与暂存一致、
  盘上原文未变）且重算入选的暂存直接复用、只计一次字节；
- 顶栏与“实际结果”显示**直写**和**成功整理**实际写入的 UTF-8 正文字节累计
  （`direct_write_utf8_bytes` / `compaction_write_utf8_bytes`，元数据与 SQLite
  文件开销不计）；
- 完整最新正文始终以一行 `disk_pages` 保存，读取单页恒为 1 行 / `O(1)`，
  不随改写次数增长；
- 旧 SQLite 库可直接打开（自动 `ALTER TABLE` 加列/建暂存表）；
- 模拟写回失败，或暂存未提交时重启进程，启动恢复会删除暂存并把批次置为
  `rolled_back`：本批正文计费、格式转换、字节计数与槽位改动全部撤销
  （失败路径由事务回滚保证，重启路径由启动恢复保证），而暂停期间已独立提交的
  来宾改写仍然可读，批次清故障/直接继续即可走到正确终态。

## 启动

### Docker Compose

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据保存在 Compose 命名卷 `memory-drill-data` 中，数据库文件为容器内 `/data/sim.db`。
宿主机端口可用 `PORT=18000 docker compose up --build` 覆盖。

### 本地 Python

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python app.py
# 默认 http://127.0.0.1:8000；也可：
DB_PATH=/tmp/memory-drill.db PORT=8000 python app.py
```

运行自动化测试：

```bash
python -m unittest discover -s tests -v
```

测试只依赖标准库即可运行核心测试；安装 Flask 后会额外运行 HTTP/模板测试。

## 初始样例

| 槽 | 归属 | 磁盘页 | 状态 |
|---:|---|---:|---|
| 0 | 原 VM 缓存 | P00 | 脏 |
| 1 | 原 VM 缓存 | P01 | 干净 |
| 2 | 原 VM 缓存 | P02 | 脏 |
| 3 | 空 | — | 目标区内空槽 |
| 4–14 | 原 VM 干净缓存 | P03–P13 | 干净 |
| 15 | 空 | — | 默认目标 0–3 的区外唯一空槽 |

后备盘初始化 P00–P31；P14 起没有缓存槽，可用于演示缺页。

目标首槽只能是 `0/4/8/12`，即编号必须为 4 的倍数。

## 推荐演练：暂停期改写 + 第二次写回失败

1. 点击“重置样例”。
2. 选择目标 `0 — 3 槽`，搬页限额 `1`，写回限额 `2`，勾选“模拟第 `2` 次写回失败”，
   然后点击“选定本批动作并暂停整理”。
   - 选定时只有两个脏页，因此初定方案是搬 1、写回 1、释放干净页 1。
3. 在“原虚拟机按磁盘页号读写”中：
   - 向 P01 写入 `PAUSE-DIRTY-P1`：干净页在暂停期间变脏；
   - 向 P00 写入 `PAUSE-LATEST-P0`：更新待搬页的最新内容。
4. 点击“继续：重算并执行本批”。
   - 继续时会重新规划为：P00 搬到槽 15，P01、P02 写回；
   - 第 2 次写回（P02）触发模拟错误；
   - 整个批次在一个 SQLite `BEGIN IMMEDIATE` 事务中回滚：
     槽 0/1/2 仍是原 VM 页，槽 15 仍空，事务内的第一次写回也撤销；
   - 但暂停期间已经独立提交的 P00/P01 改写仍保留。
5. 点击“清除故障后继续”。
   - 系统再次按当前三个脏页和一个区外空槽规划；
   - 实际搬页 1、写回 2、干净释放 0；
   - 槽 0–3 立即变为 `new-vm / hugepage`，原 VM 的 `page_id` 映射被清空。
6. 再让原 VM 读 P01：
   - P01 的缓存槽已分配给新 VM，槽 15 又被 P00 占用，因此结果是 `direct_disk`；
   - 读 P00 会在槽 15 命中，并看到暂停期间写入的最新内容。

缺页路径可单独验证：重置并创建目标 0 的批次后，读 P14 会重缓存到区外槽 15；
再读/写 P15 时区外已无空槽，会直接读/写后备盘且不占用受保护的目标槽。

## HTTP/JSON API

```bash
curl -s http://127.0.0.1:8000/api/state | jq

curl -s -X POST http://127.0.0.1:8000/api/batches \
  -H 'Content-Type: application/json' \
  -d '{"target_start":0,"move_quota":1,"writeback_quota":2,"fail_on_writeback_index":2}'

curl -s -X POST http://127.0.0.1:8000/api/guest/write \
  -H 'Content-Type: application/json' \
  -d '{"page_id":1,"content":"pause edit"}'

curl -s -X POST http://127.0.0.1:8000/api/batches/1/resume \
  -H 'Content-Type: application/json' -d '{}'

curl -s -X POST http://127.0.0.1:8000/api/batches/1/resume \
  -H 'Content-Type: application/json' -d '{"clear_fault":true}'

curl -s -X POST http://127.0.0.1:8000/api/guest/read \
  -H 'Content-Type: application/json' -d '{"page_id":14}'

curl -s -X POST http://127.0.0.1:8000/api/reset
```

字节上限 / 暂存 / 重启恢复：

```bash
# 创建批次时给出本批 UTF-8 正文字节上限（字段名可写作 byte_quota/byte_limit/...）
curl -s -X POST http://127.0.0.1:8000/api/batches \
  -H 'Content-Type: application/json' \
  -d '{"target_start":0,"move_quota":1,"writeback_quota":2,"byte_budget":4096}'

# 把首个待写回页落盘暂存，随后可在网页暂停提交（状态仍兼容为 paused，
# 但 phase=staged、has_staging=true、status 与 "staged" 相等）
curl -s -X POST http://127.0.0.1:8000/api/batches/1/stage -d '{}'

# 继续时自动重算并复用仍有效且入选的暂存
curl -s -X POST http://127.0.0.1:8000/api/batches/1/resume -d '{}'

# 显式执行“进程重启恢复”：清理未提交暂存并把批次置为 rolled_back
curl -s -X POST http://127.0.0.1:8000/api/recover
```

`GET /api/state` 的 `stats`/`byte_stats`/`byte_counters` 中包含
`direct_write_utf8_bytes` 与 `compaction_write_utf8_bytes`（及多个同义键）；
`disk_pages[*].format` 为 `legacy`/`delta1`，并带 `write_bytes` 正文字节累计。
核心函数另提供同义入口：`stage_first_writeback`（别名 `stage_writeback`、
`stage_first_pending_writeback`、`create_staging` 等）、
`recover_uncommitted_staging`（别名 `recover_after_restart`、
`simulate_restart(db_path)`）、`plan_body_write`/`body_write_cost`。

HTML 表单路由为 `/ui/batches`、`/ui/batch/stage`、`/ui/batch/resume`、
`/ui/batch/fault`、`/ui/guest`、`/ui/recover-restart`、`/ui/cancel`、`/ui/reset`。

## 实现说明

### SQLite 表

- `slots`：16 个槽，字段包括 `owner`（`old-vm` / `new-vm` / `NULL`）、
  `role`、`page_id`、`dirty`、`content`。
- `disk_pages`：后备盘页号、完整最新内容、写盘次数、`format`（`legacy`/`delta1`）、
  `write_bytes` 等计费正文字节累计。
- `writeback_staging`：落盘暂存的待写回页、差异类型/偏移/窗口、计费正文数、
  盘上原文快照 `base_content` 与完整新文 `staged_content`；提交或重启恢复后清理。
- `batches`：每批的目标、限额（含 `byte_budget`）、故障序号、状态、初定方案、
  继续时执行方案和实际结果。
- `events`：页面事件日志。
- `kv`：当前批次、活动目标区、最近一次新 VM 分配。
- 部分唯一索引保证同一个磁盘页在原 VM 下最多只有一个缓存槽。

### 限额内最大化腾槽

设目标区内：

- `F` 为原本已空槽数；
- `C` 为干净页数，均可直接释放，不占用搬页/写回限额；
- `D` 为脏页数；
- `E` 为目标区外当前空槽数；
- `M/W` 为搬页/写回限额。

系统先按槽号选择最多 `min(M,E,D)` 个脏页搬到区外空槽，再对剩余脏页写回最多
`min(W,D-moves)` 个。腾出的槽数为：

```text
F + C + moves + writebacks
```

因此在给定限额和区外空槽数下达到最大可释放数。当前平局策略是“能搬则先搬”，
随后写回；执行时不使用旧方案快照，而是重新读取已提交的脏位、内容和空槽。

### 暂停、读写与事务边界

- “选定本批动作并暂停”只生成并保存初定方案，不执行整理。
- 暂停期间的 VM 读/写是独立 SQLite 语句/事务，写入成功后立即落库。
- 继续时调用 `compute_plan()` 重算；搬移和写回都读取槽内当前最新文本。
- 真正执行批次时开启 `BEGIN IMMEDIATE`：干净释放、搬迁、盘页更新、源槽清理、
  四槽后的新 VM 分配和批次结果在同一事务中。
- 若指定序号的写回触发 `WritebackSimulated`，执行 `ROLLBACK`。
  因此本批中已经做过的释放、搬迁和第一次写回全部撤销；
  暂停期间在另一个事务中成功提交的 VM 改写不会回滚。
- 回滚后批次状态为 `rolled_back`，可保留故障重试以复现，或清除故障后继续。

### VM 地址翻译

按磁盘页号查找 `owner='old-vm'` 的槽：

1. 命中：读/写当前槽；写入置脏。
2. 未命中且目标区外有空槽：读取后备盘并在区外槽重建干净缓存；写缺页则建脏缓存。
3. 未命中且无区外空槽：读直接返回盘内容，写直接 upsert 后备盘。
4. 四槽腾齐后，同事务把四槽改成 `owner='new-vm', role='hugepage'` 并清空 `page_id`。
   原 VM 按页号不可能再命中这些槽，之后只能搬迁命中、区外重缓存或直读直写盘。

## 实测记录

在本机用临时依赖目录安装 Flask 3.1.3 后执行：

```text
# 安装 Flask 后（PYTHONPATH 指向依赖目录）执行：
Ran 27 tests ... OK   # 其中 3 个 Flask/HTTP 用例在未安装 Flask 时自动 skip
```

新增 `tests/test_delta_staging.py` 覆盖：

- 64 B 连续窗口 / 等长改写 → 增量且 `<=256`，超窗/变长 → 全正文，旧页 → 整页转换；
- UTF-8 多字节按字节计费；直写计数“先整页转换、后小差异增量”；
- 字节上限下的最大页数子集选择；大额度位置参数的兼容签名；
- 暂存后槽位/已生效盘页不变、重复暂存幂等、暂停期耗尽区外槽后仍可直写；
- 继续时复用有效暂存且字节只计一次；写回失败清理已提交暂存并归零成功计数；
- 未提交暂存 + 重启恢复：清暂存、批次可重试、来宾改写保留；旧 SQLite 库迁移与转换；
- 重启后缺页读到完整最新正文，读取工作量恒为 1 行 / `O(1)`。

原有 11 个测试与推荐演练流程保持不变并继续通过。另用临时 `DB_PATH` 实际启动
`python app.py` 与 `gunicorn --preload --workers 2` 验证 `/healthz`、暂存/直写/继续，
以及 kill 进程后重启的启动恢复；`compose.yaml` 已用 PyYAML 解析校验。
当前执行环境没有 `docker`/`docker compose` 可执行程序和守护进程，因此没有在这里
实际执行 `docker compose up --build`（Dockerfile 与 compose 定义未破坏）。

还实际启动 `python app.py`（临时 `DB_PATH`，端口 8011）并用 `curl` 试跑：

```text
创建批次：status=paused, outside=[15], clean=1, moves=1, wbs=1
暂停写入：P1=hit_dirty(slot 1), P0=hit_dirty(slot 0)
继续失败：HTTP 409，“第 2 次写回（P02，槽 2）模拟失败；本批整理已全部撤销……”
回滚检查：slot0/1/2 仍为 old-vm 且保留 PAUSE-LATEST/PAUSE-EDIT，slot15 为空；
          P0/P1/P2 的 write_count 均为 0，证明事务内第一次写回也已撤销。
清故障重试：moves=1, writebacks=2, allocated=true；
          slot0–3=new-vm/hugepage，slot15=old-vm/P0/dirty 且含最新内容。
分配后读 P1：mode=direct_disk, slot_no=null
分配后读 P0：mode=hit, slot_no=15, content=PAUSE-LATEST-P0-20261126
缺页 P14：miss_recached -> slot15
再访问 P15：read=direct_disk，write=direct_disk_write
target_start=7：HTTP 400，“首槽编号必须是 4 的倍数……”
```

HTML 表单流程也用带 Cookie 的 curl 跟随重定向验证：暂停页、暂停改写展示、
失败回滚 flash、清除故障后“四槽腾齐，已立即分配给新虚拟机”均通过。

`compose.yaml` 已用 PyYAML 解析校验；当前执行环境没有 `docker`/`docker compose`
可执行程序和守护进程，因此没有在这里实际执行 `docker compose up --build`。

## 已知简化和缺项

- 这是状态/事务演练，不是 Linux 内核、KVM 或真实 2 MiB 大页分配；没有真实 mmap、
  DMA、页表项或进程地址空间。
- “4 KiB 页”用短文本内容和 4096 字节写入上限模拟，没有把每页填充到完整 4096 字节。
- “暂停整理”是批次执行前的持久状态；批次内部仍由一个同步 SQLite 事务原子完成，
  没有模拟每条搬页/写回操作之间的任意并发交错。
- 写回失败是指定序号的应用层注入；没有模拟真实磁盘部分写、掉电、坏块或崩溃恢复。
- 为了演练清晰，没有加入登录鉴权、多租户权限、CSRF 防护或生产级 WSGI 调优；
  Compose/Gunicorn 适合本机或可信演练网络。
- 没有浏览器端 E2E 截图测试；当前验证由单元/HTTP 测试和 curl 表单流程组成。
- 当前平局策略固定为先搬移后写回；尚未提供“优先写回以保留区外槽”等可选策略。
