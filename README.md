# 分布式数据库系统课程大作业

用户可以跨库查询阅读记录、查看榜单、阅读文章、播放视频，也可以通过表单新增或修改数据。独立的监控页展示各节点的数据分布和负载。

Python 协调器运行在宿主机上。Docker Compose 管理 7 个容器。两个 PostgreSQL 节点各配一个 Redis 实例，HDFS 使用 1 个 NameNode 和 2 个 DataNode。

[答辩 PPT](分布式数据库系统课程大作业-答辩.pptx) · [中文报告与操作手册](Report-and-Manual.pdf) · [操作演示](演示步骤.md) · [性能实验](results/runs/README.md) · [功能验收](results/validation/) · [工作清单](WORKLIST.md)

![当前原始数据的日榜与文章](paper/ranking.png)

## 首次使用

从本仓库目录执行。已在 macOS、Python 3.12 和 Docker Desktop 上验证。Python 需 3.10 以上。Apple Silicon 需要支持运行 amd64 的 Hadoop 镜像。首次运行会创建本地 `.venv`、`.env` 和 `run/`。保留 `.env` 中随机生成的数据库口令和 `run/` 中的提交决定，不要提交到 Git。

1. 准备老师原版生成器的完整输出。默认读取相邻的 `../db-generation/`，可以用 `READLAB_DATA` 指向其他目录。已有 `user.dat`、`article.dat`、`read.dat` 和 `articles/` 就跳过生成。需要重新生成时，在单独解压的干净素材目录中安装 numpy 和 Pillow 并执行老师的 `python3 genTable_mongoDB10G.py`。该脚本会写入当前目录，切勿在要保留的输出上重跑。
2. 按实际输入估算磁盘空间。HDFS 数据块占用约为原文件和预览总长的两倍，另需预留源文件、Hadoop 元数据、数据库及镜像空间。本轮原始媒体约 16.67 GB，独立 MP4 预览约 6.23 GB，双副本负载约 45.79 GB。该数值仅适用于本轮输入。
3. 执行以下命令。已有数据库时跳过 `load`。在未写入新数据的原始库上运行 `verify`。

```bash
./launch.sh start
./launch.sh load
./launch.sh verify
./launch.sh serve --open
```

[业务页](http://127.0.0.1:8765/) 和 [监控页](http://127.0.0.1:8765/monitor) 只监听本机。无登录认证，仅供本地演示。按 Ctrl+C 退出协调器，容器继续保留。执行 `./launch.sh stop` 停止容器。以后可双击 `启动演示.command` 启动已有数据库。管理命令和网页服务互斥，同一对数据库须始终用同一 `READLAB_HOME`。

### 分开上传与装载

`load` 默认先上传媒体，逐路径校验 SHA-256、长度及每块的两个不同 DataNode，再在一次双库事务中装载、建索引、生成统计并记录媒体根路径。也可先 `./launch.sh upload`，再 `./launch.sh load --media-id <上传结果中 root 的最后一段>`。命令检查原文章清单和本地文件校验值。上传记录位于 `run/<id>.json` 和 `run/<id>.jsonl`。用 `./launch.sh verify-media` 重新读取 HDFS 全量复核。

每次上传使用独立目录。正文、图片和 FLV 保留 `articles/article{aid}/` 相对路径，预览在独立的 `previews/` 下按文章与文件名保存。内容相同的文件也逐个上传。文件可用后，浏览和媒体播放不再访问本地素材。缺失输入会报错。只有明确指定 `load --replace` 才允许替换现有业务表。失败上传或替换后的旧媒体目录会保留，以便检查和恢复快照。

## 查询、并行与缓存

默认使用 RBO。Redis、查询内并行、查询间并行和通信模拟分别默认关闭。切换时先退出正在运行的协调器，再选择一条命令启动。实验参数仅在服务端设置。

```bash
./launch.sh serve --strategy baseline
./launch.sh serve --strategy rbo --redis --intra --inter
./launch.sh serve --strategy cbo --simulate --rtt-ms 10 --bandwidth 12500000
```

| 选项 | 行为 |
| --- | --- |
| `baseline` | 用户和阅读记录固定查两库，Article 和 Be-Read 固定查 PG2。查询阅读明细时，两库分别在本地连接 User 和 Read，协调器按文章编号匹配 PG2 返回的目录，再合并、排序和分页。无筛选条件时会传输全部阅读记录。 |
| `rbo` | 按地区选择阅读分片。查询北京用户的 `science` 阅读记录时，PG1 直接在本地连接三张表。查询 `technology` 时，先从 PG2 取文章编号，交给 PG1 过滤，再向 PG2 查询当前页所需的标题。不限类别时，先分页，再补齐缺失的标题。 |
| `cbo` | 复用 RBO 的分片规则，在协调器内存中按统计信息、RTT 和带宽估算候选计划的通信代价。普通查询规划不访问数据库。估算可能有误，不能保证耗时最优。 |
| `--intra`、`--inter` | 分别允许同一请求内的独立分支并行、多个只读请求并行。使用独立的数据库连接，`--readers` 默认 4，范围 1 到 16。 |
| `--redis` | 两个节点各缓存自己的查询结果，按版本、SQL、参数与分页区分。有效期 60 秒，超过 4 MiB 的条目不回填。写入和恢复切换缓存版本，重启后使用新版本。断线时回退到 PostgreSQL。 |
| `--simulate` | 逻辑 Agent 为每次调用增加一次 RTT 和按总字节数计算的传输等待。带宽单位为字节/秒。并行时累计等待可以大于实际耗时。 |

### 监控与性能实验

监控页可见时每 5 秒刷新一次。“连接”显示当前数据库的会话数（`pg_stat_database.numbackends`），包括活跃和空闲的连接。业务请求和节点调用分开统计，保留最近 60 秒内至多 10,000 次请求。监控轮询与耗时上报不计入业务量。

浏览器回传收到并解析响应的耗时。协调器另计锁等待、规划、节点调用、合并和模拟等待。通信量为逻辑消息的 JSON 字节数，写入按每个事务参与者的一次请求和确认估算。SQL 执行、缓存访问和 PostgreSQL 协议细节不单独加模拟 RTT。

| 答辩页码 | 实验设置 | 数据 |
| --- | --- | --- |
| 第 17 页 · 查询策略 | 单客户端，关闭并行和 Redis，改变 RTT 和带宽，对比 Baseline、RBO 和 CBO 的查询中位耗时。 | [查询耗时与执行计划](results/runs/query-network-local/comparison.csv) |
| 第 18 页 · 并行与缓存 | 固定 RBO，关闭网络模拟，4 个客户端重复访问 4 个预热页面，对比串行、并行、并行加 Redis 的吞吐量。 | [吞吐量与缓存命中次数](results/runs/20261226T142251Z-2bb852b9/summary.csv) |

### CBO 统计信息

[本地统计复测和原始结果对照](results/runs/query-network-local/README.md)

`load` 和 `restore` 是离线命令。随后启动 CBO 协调器时，一次性读取 PG1 的阅读统计和 PG2 的文章分类统计。Baseline 和 RBO 不采集。统计快照在一个进程内由所有读请求共享，无需 Redis，也没有跨进程的统计文件。

- 使用阅读行数、UID/AID 不同值个数与最高频的 256 个键、128 个等宽时间桶估算过滤后的行数。其他键用剩余行数的均值估算。多个条件暂按独立分布合并。
- 按实际查询字段采样阅读行的 JSON 长度，并在 PG2 按分类汇总文章目录及键的字节数。只估算通信代价，未建模磁盘、CPU 或排队。统计不参与过滤、路由正确性或结果生成。
- 每次成功保存计 1，跨区迁移额外计入移动的阅读数。累计达到 100、完成统计重建或事务恢复时，在写锁内刷新。刷新会增加该次操作的耗时。采集发生数据库异常时使用 RBO 规则，等下次刷新再尝试。执行计划中的 `stats` 标记为 `local` 或 `unavailable`。
- 用 `.venv/bin/python -B bench_rtt.py` 在已装载且没有其他协调器占用的库对上复现。每次新建运行目录，`setup.csv` 单列每次 CBO 启动时统计采集的实际耗时。启动和刷新用本机 SQL，未加模拟网络等待。查询计时包括本地规划及各业务节点的模拟通信。

## 数据与事务

| 表 | 北京 PG1 | 香港 PG2 |
| --- | --- | --- |
| User / Read | 北京用户及其阅读 | 香港用户及其阅读 |
| Article / Be-Read | science 副本 | 全部文章及统计 |
| Popular-Rank | 日榜 | 周榜、月榜 |

榜单按北京时间划分周期，每周从周一开始。PG1 的辅助表 `scores` 汇总两库中每篇文章的日、周、月阅读次数，包括榜外文章。每期按阅读次数降序取前五名，次数相同时按文章编号升序排列。

- 修改用户地区时，用户和关联阅读记录一起迁移到目标节点。
- 修改文章类别时，PG1 同步增删 Article 和 Be-Read 副本。
- 新增或更正阅读记录时，系统按受影响的文章重算 Be-Read，按周期增量更新 `scores`，只刷新计数发生变化的榜单。

读写锁允许多个读者，等待中的写者优先，写入独占。两库先 PREPARE，协调器将提交决定同步到 `READLAB_HOME/commit` 再逐库提交。中断后先恢复，缺少持久化提交决定的未决分支回滚。禁止多个协调器或直接改库绕开该约束。不要在存在未决事务时删除或更换决定目录。HDFS 通过独立上传目录及数据库中的引用发布，未加入 PostgreSQL 的两阶段提交。

## 备份、恢复与验证

先退出协调器。快照在持有协调器锁并完成恢复后执行。仅恢复可信快照。以下用新数据库名演示，已存在时换一个未使用的名称。两个容器中的原数据库保留。

```bash
./launch.sh snapshot run/saved-pair
(
  set -e
  export READLAB_DB=readlab_demo_copy READLAB_HOME="$PWD/run/demo-copy"
  docker compose exec -T pg1 createdb -U readlab "$READLAB_DB"
  docker compose exec -T pg2 createdb -U readlab "$READLAB_DB"
  ./launch.sh restore run/saved-pair
  ./launch.sh verify
  .venv/bin/python test_queries.py
  .venv/bin/python test_system.py --test-copy
)
```

`verify` 按记录 ID 将新装载的库和原始输入逐字段核对，含分片与所有榜位。已发生业务变更的快照不能直接同原始输入比较。`test_queries.py` 对比三种策略及四种并行模式，实际使用两个 Redis，还会模拟一次 Redis 连接异常。`test_system.py` 会写入测试数据并中断子进程，仅可对可丢弃副本执行。

快照只包含两个 PostgreSQL 业务 schema，引用仍指向原 HDFS 目录。需另存对应媒体、原始输出、上传清单和协调器目录。可在 NameNode 容器中用 `hdfs dfs -get /readlab/<id> /tmp/<id>` 后执行 `docker compose cp namenode:/tmp/<id> <备份目录>`，移到独立存储。恢复媒体时先复制回容器，再用 `hdfs dfs -put /tmp/<id> /readlab/` 还原到原路径并检查副本。两个 DataNode 运行在同一宿主机，双副本无法抵御整机丢失。

## 配置与代码位置

| 变量或路径 | 用途 |
| --- | --- |
| `READLAB_HOME` / `READLAB_DATA` | 本地协调器目录，默认本仓库的 run。只读输入目录，默认 ../db-generation。 |
| `READLAB_PORT` / `READLAB_DB` | HTTP 端口默认 8765，容器数据库名默认 readlab。 |
| `READLAB_DSN1` / `READLAB_DSN2` | 同时指定时使用外部专用 PostgreSQL，外部实例单独管理，开启预备事务。外部快照需宿主机有匹配版本的 pg_dump 和 pg_restore。 |
| `READLAB_REDIS_URL1` / `READLAB_REDIS_URL2` | 默认回环地址 56381 / 56382。PG 端口为 57431 / 57432，WebHDFS 使用 59870、59864、59865。 |
| `dataset.py`、`media.py`、`engine.py` | 只读输入、WebHDFS、装载及派生表维护。独立合成样例仅见 sample.py。 |
| `cluster.py`、`maintenance.py` | 连接、两阶段提交、故障恢复与双库快照。 |
| `planner.py`、`planner_stats.py`、`runtime.py`、`query_cache.py` | 模板和计划选择、协调器统计目录、锁与执行、逻辑 Agent、指标采集、节点缓存。 |
| `app.py`、`service.py`、`web/` | HTTP 和命令行、写入与查询、独立监控页面。 |
| `paper/build.py` | 在具有 Georgia、Arial、Arial Unicode、Andale Mono 和 ReportLab 的 macOS 上生成报告草稿。可用 `--team team.json` 传入姓名、学号和分工三列组成的数组。 |
