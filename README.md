# 分布式数据库系统课程大作业

用户可以跨库查询阅读记录、查看榜单、阅读文章、播放视频，也可以通过表单新增或修改数据。独立的监控页展示各节点的数据分布和负载。

Python 协调器运行在宿主机上。默认 Docker Compose 启动 9 个容器，包含 2 个 PostgreSQL 主库、2 个同步热备、2 个 Redis、1 个 NameNode 和 2 个 DataNode。可按需再启动 PG3 和 PG4。日常使用和演示共用同一套数据，自动化测试创建独立项目。

[历史报告与操作手册](Report-and-Manual.pdf) · [原答辩 PPT（25 页）](分布式数据库系统课程大作业-答辩.pptx) · [当前操作演示](演示步骤.md) · [性能实验](results/runs/README.md) · [功能验收](results/validation/) · [第三轮改造清单](WORKLIST3.md)

**请使用本页和当前演示步骤部署。** 旧手册附录 D 中的临时演示环境已停用。直接运行 `demo_cluster.py` 会打开日常集群的管理界面，对数据和主备角色的修改会保留。

![当前原始数据的日榜与文章](paper/ranking.png)

## 热备与节点管理

第一次部署请先看[首次使用](#完整系统首次使用)。已有旧版双库时，先停协调器并备份原数据库、运行目录、媒体清单与 HDFS 卷。保留原项目名、口令和 `READLAB_HOME`。新版首次连接会先恢复旧事务，核对两份媒体配置，转换目录及表约束。升级后请勿交替运行新旧版本。

| 逻辑中心 | 初始主库 | 交叉热备 | 可选节点 | 其他组件 |
| --- | --- | --- | --- | --- |
| DC1 | PG1 | PG6 复制 PG2 | PG3 | Python 协调器、Redis1、NameNode、DataNode1 |
| DC2 | PG2 | PG5 复制 PG1 | PG4 | Redis2、DataNode2 |

中心是单机模拟。自定义节点归属可在首次注册前设置 `READLAB_DC3` 等变量，或在加入时指定 `--site`。同一中心的不同实例也需要跨库访问。物理热备不参与业务查询，science 的两份业务副本独立维护。

### 扩缩容与迁移

用 `./launch.sh start --extras` 启动 PG3、PG4，再用 `./launch.sh serve --admin` 打开[管理页](http://127.0.0.1:8765/monitor)。也可退出网页服务后执行命令。启动空容器、注册节点、迁移分片、下线注册是四个独立操作。

```bash
./launch.sh join --target 3 --site DC1
./launch.sh migrate --slot 2 --target 3 --units technology weekly monthly
./launch.sh status
./launch.sh migrate --slot 3 --target 2 --units technology weekly monthly
./launch.sh drop --slot 3
```

- 可选单元为 `Beijing`、`HongKong`、`science1`、`science2`、`technology`、`daily`、`weekly`、`monthly`、`scores`。地区随迁 User 与 Read，文章随迁 Article 与 Be-Read。两份 science 须落在不同实例。用 `move --slot 2 --target 3` 可一次迁走源节点的全部单元。
- 目标需要已注册，可以已有其他分片。迁移取得全局写锁，按主键进行二进制 COPY，读回校验行数、字节数和 SHA-256，再删除源端相应记录。所有分支完成提交后发布新目录。下线前须先迁空并解除主备绑定，下线保留容器和卷。
- 选择 `join --target 3 --standby 4` 可在加入时为 PG3 设置 PG4 热备。也可先分别加入两个空节点，再 `arm --slot 3 --target 4`。用 `disarm --slot 3` 解除热备，或对已迁空的主库用 `drop --slot 3 --with-standby` 成对下线。解除后的备库保持隔离。复用该编号时，先确认旧数据已不再使用，再执行 `reset-empty --slot 4`，该命令保留原卷并分配新空卷。

### 故障和计划切换

高可用由 Python 协调器负责。`serve` 默认监视，命令行在恢复和写入期间也会监视。所有协调器进程退出时没有自动切换，重新启动后先检查主备再恢复事务。未建热备的集群可用 `start --no-ha` 做对照。已有绑定须先显式解除。

1. 热备持续掉线时先持久化撤销接管资格，再解除对应主库的同步等待。主库继续持久化本地 WAL。这段时间主库也损坏可能丢失已确认的写入，禁止自动提升落后的热备。重连追平并通过同步检查后恢复保护。复制槽保留上限为 2 GiB，所需 WAL 已清理时需解除并重建热备。
2. 主库故障时检查受管容器身份、停机状态、旧端点、备库身份和日志位置。仅网络超时不会升主。旧主隔离后将当前路由、未发布的目录和未决事务参与者一并替换。每个主库只配置一台热备。
3. 例如 PG5 接管后，用 `./launch.sh arm --slot 5 --target 1 --reseed` 将已隔离的 PG1 在新卷上重建为 PG5 的热备。同步完成后继续使用 PG5。需要恢复原布局时执行 `./launch.sh switchover --slot 5`，将 PG1 切回主库，PG5 在新卷上重新建备。切换过程中读写排队，旧卷保留，需预留额外空间。
4. 使用 `./launch.sh start`、`./launch.sh stop` 管理已部署集群。保留运行目录中的 `routes`、`volumes`、`guard/`、`fenced`、`standbys`、`promoting`、`changing` 和 `commit` 等状态。不要手工替换卷、删除隔离标志或直接修改业务表。单机部署无法容忍整机或协调器存储丢失。

自动建备与隔离面向本项目管理的 Docker 容器。外部 DSN 由管理员建立同步复制，并自行隔离旧主。手动 `promote --slot 1 --fenced` 仅在已验证外部主备、管理员已确认隔离且旧端点不可用时使用。

首次部署假定两组建备均已成功。请先用 `./launch.sh status` 核对，首次建备异常需人工检查。后续主备探测仍使用单线程轮询，监视 SQL 的执行超时为 3 秒，不限制业务 SQL。热备追赶验证失败后，若已确认主库可写并解除同步等待，主库继续降级运行，15 秒后重新尝试。解除热备途中重启时，协调器继续完成解除。

业务主库离线且不能安全接管时，网页服务会暂停写入和拓扑操作。在没有未完成的事务恢复任务时，允许能够返回完整结果的查询，science 可改用另一份业务副本。缺少必要分片时会拒绝该查询。无业务分片且未参与迁移的空节点离线，不影响已有业务。普通写入仍由所有业务主库参加 2PC，分片迁移由源和目标参加。

正常写入、重建或迁移期间，监控页标记当前操作，保留最近一次同版本的采样并标明暂未刷新。HDFS 文件仍使用已发布的媒体路径。确有未决事务且无法恢复时，暂停业务并保留监控。

### 自动化回归

```bash
.venv/bin/python -B -m unittest test_recovery test_network
# 以下为独立 Docker 回归，按需选择其中一项
.venv/bin/python demo_cluster.py --check --compact
.venv/bin/python demo_cluster.py --check
.venv/bin/python demo_cluster.py --check --media
```

首条单元测试不启动容器。其余三条分别启动独立的测试项目，使用隔离的端口、数据卷、运行目录与样例数据。结束后清理测试容器和卷，成功时核对结果留在 `run/tests/<项目名>/result.json`。如有其他集群运行，建议先做单元测试。

| Docker 测试模式 | 测试服务 | 启动前预留 |
| --- | --- | --- |
| `--check --compact` | 4 个 PostgreSQL、2 个 Redis，覆盖单组热备、迁移和只读降级 | 2 GiB |
| `--check` | 6 个 PostgreSQL、2 个 Redis，覆盖两组热备和多种布局 | 2.5 GiB |
| `--check --media` | 再增加 3 个 HDFS 容器，验证媒体和快照 | 5.5 GiB |

建备期间可能额外出现一个临时复制容器。内存预检包含这个容器和余量，各项上限见 [测试配置](compose.test.yaml)。预检无法预测其他服务在执行期间的内存增长。

[原始实验](results/operations/README.md)、报告和答辩文件保留原版本及历史测量口径。新部署请使用本页命令。

## 完整系统首次使用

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
| `baseline` | 用户和阅读记录覆盖所有地区分片。Article 和 Be-Read 每个类别只读一份。查询阅读明细时，各阅读节点在本地连接 User 和 Read，协调器按文章编号匹配各文章节点返回的目录，再合并、排序和分页。无筛选条件时会传输全部阅读记录。 |
| `rbo` | 按地区选择阅读分片，同节点同类扫描合并。初始布局下查询北京用户的 `science` 阅读记录时，PG1 直接在本地连接三张表。查询 `technology` 时，先从 PG2 取文章编号，交给 PG1 过滤，再向 PG2 查询当前页所需的标题。不限类别时，先分页，再补齐缺失的标题。 |
| `cbo` | 复用 RBO 的分片规则，在协调器内存中按统计信息、RTT 和带宽估算候选计划的通信代价。普通查询规划不访问数据库。估算可能有误，不能保证耗时最优。 |
| `--intra`、`--inter` | 分别允许同一请求内的独立分支并行、多个只读请求并行。使用独立的数据库连接，`--readers` 默认 4，范围 1 到 16。 |
| `--redis` | PG1、PG2 各缓存自己的查询结果，额外节点可用 READLAB_REDIS_URL 加节点编号配置，无缓存时直查 PostgreSQL，按版本、SQL、参数与分页区分。有效期 60 秒，超过 4 MiB 的条目不回填。写入和恢复切换缓存版本，重启后使用新版本。断线时回退到 PostgreSQL。 |
| `--simulate` | 逻辑 Agent 为每次调用增加一次 RTT 和按总字节数计算的传输等待。带宽单位为字节/秒。并行时累计等待可以大于实际耗时。 |

网络参数按协调器到实际节点的路径选择。例如 `./launch.sh serve --strategy cbo --simulate --coordinator-dc DC1 --local-rtt-ms 1 --remote-rtt-ms 30 --local-bandwidth 125000000 --remote-bandwidth 12500000`。未单独指定的值逐项沿用 `--rtt-ms`、`--bandwidth`。同样的选项适用于 `bench_rtt.py`，其中 `--rtt` 用于扫描通用 RTT。关闭模拟后 CBO 仍按配置估算。

### 监控与性能实验

监控页可见时每 5 秒刷新一次。“连接”显示当前数据库的会话数（`pg_stat_database.numbackends`），包括活跃和空闲的连接。业务请求和节点调用分开统计，保留最近 60 秒内至多 10,000 次请求。监控轮询与耗时上报不计入业务量。

浏览器回传收到并解析响应的耗时。协调器另计锁等待、规划、节点调用、合并和模拟等待。通信量为逻辑消息的 JSON 字节数，写入按每个事务参与者的一次请求和确认估算。SQL 执行、缓存访问和 PostgreSQL 协议细节不单独加模拟 RTT。

| 答辩页码 | 实验设置 | 数据 |
| --- | --- | --- |
| 第 17 页 · 查询策略 | 单客户端，关闭并行和 Redis，改变 RTT 和带宽，对比 Baseline、RBO 和 CBO 的查询中位耗时。 | [查询耗时与执行计划](results/runs/query-network-local/comparison.csv) |
| 第 18 页 · 并行与缓存 | 固定 RBO，关闭网络模拟，4 个客户端重复访问 4 个预热页面，对比串行、并行、并行加 Redis 的吞吐量。 | [吞吐量与缓存命中次数](results/runs/20261226T142251Z-2bb852b9/summary.csv) |
| 第 19 页 · 同步热备 | 同机停止主库一次，记录读回已确认写入的时间与失败次数，检查新主可写。 | [故障切换](results/operations/failover.json) |
| 第 20–21 页 · 扩缩容 | 在两个与三个节点之间往返三轮，另在提交决定落盘前和首库提交后中断协调器。 | [迁移耗时](results/operations/scale.json) · [恢复核验](results/operations/crash.json) · [下线地区节点](results/operations/drop-base.json) |
| 第 22 页 · 整片迁移 | 香港分片从本机迁至站点 A，再到站点 B，最后迁回本机。各段独立计时并核对六张表。 | [跨机迁移](results/operations/migration.json) |
| 第 23 页 · 单用户迁移 | 固定用户和 107 条阅读，每组预热一个往返，再测五个往返。 | [同机](results/operations/user-local.json) · [跨机](results/operations/user-remote.json) |

查询实验和节点管理实验使用两份独立生成的百万条阅读数据。第 23 页另用同一份小样例比较两种部署。详见[输入与计时方法](results/operations/README.md)。

### CBO 统计信息

[本地统计复测和原始结果对照](results/runs/query-network-local/README.md)

`load` 和 `restore` 是离线命令。随后启动 CBO 协调器时，按当前目录分别采集北京和香港阅读统计及两个文章类别的统计。Baseline 和 RBO 不采集。统计快照在一个进程内由所有读请求共享，无需 Redis，也没有跨进程的统计文件。

- 使用阅读行数、UID/AID 不同值个数与最高频的 256 个键、128 个等宽时间桶估算过滤后的行数。其他键用剩余行数的均值估算。多个条件暂按独立分布合并。
- 按实际查询字段采样阅读行的 JSON 长度，并按类别各选一份副本汇总文章目录及键的字节数。只估算通信代价，未建模磁盘、CPU 或排队。统计不参与过滤、路由正确性或结果生成。
- 每次成功保存计 1，跨区迁移额外计入移动的阅读数。累计达到 100、完成统计重建或事务恢复时，在写锁内刷新。刷新会增加该次操作的耗时。采集发生数据库异常时使用 RBO 规则，等下次刷新再尝试。执行计划中的 `stats` 标记为 `local` 或 `unavailable`。
- 用 `.venv/bin/python -B bench_rtt.py` 在已装载且没有其他协调器占用的库对上复现。每次新建运行目录，`setup.csv` 单列每次 CBO 启动时统计采集的实际耗时。启动和刷新用本机 SQL，未加模拟网络等待。查询计时包括本地规划及各业务节点的模拟通信。

统一通信实验让所有调用使用相同的 RTT 与带宽。跨中心实验固定中心内参数，扫描跨中心 RTT，每轮选择一个跨中心带宽。带宽单位为字节/秒。

```bash
.venv/bin/python -B bench_rtt.py --mode uniform --rtt 0 5 20 --bandwidth 12500000
.venv/bin/python -B bench_rtt.py --mode dc --local-rtt-ms 1 --local-bandwidth 125000000 --remote-rtt-ms 0 5 20 --remote-bandwidth 12500000
```

指定任一链路专属参数会默认选择 `dc`。中心内默认固定为 10 ms 和 12,500,000 B/s。`dc` 中的 `--rtt` 和 `--bandwidth` 分别是跨中心参数的简写，不能同时传入同一项的两种写法。`summary.csv` 记录两条链路生效的参数，`node_calls.csv` 记录实际访问。用 `plot_rtt.py` 合并带宽实验时，分片位置、节点所属中心、协调器位置、查询和其他固定条件必须一致。历史实验仅能按其已有元数据核对。

## 数据与事务

下表为首次装载的布局，迁移后以当前分片目录为准。

| 表 | 北京 PG1 | 香港 PG2 |
| --- | --- | --- |
| User / Read | 北京用户及其阅读 | 香港用户及其阅读 |
| Article / Be-Read | science 副本 | 全部文章及统计 |
| Popular-Rank | 日榜 | 周榜、月榜 |

榜单按北京时间划分周期，每周从周一开始。PG1 的辅助表 `scores` 汇总两库中每篇文章的日、周、月阅读次数，包括榜外文章。每期按阅读次数降序取前五名，次数相同时按文章编号升序排列。

- 修改用户地区时，用户和关联阅读记录一起迁移到目标节点。
- 修改文章类别时，按分片目录同步增删 Article 和 Be-Read 副本。
- 新增或更正阅读记录时，系统按受影响的文章重算 Be-Read，按周期增量更新 `scores`，只刷新计数发生变化的榜单。

读写锁允许多个读者，等待中的写者优先，写入独占。参与实例先 PREPARE，协调器将提交决定同步到 `READLAB_HOME/commit` 再逐库提交。中断后先恢复，缺少持久化提交决定的未决分支回滚。禁止多个协调器或直接改库绕开该约束。不要在存在未决事务时删除或更换决定目录。HDFS 文件独立上传。协调器在装载提交后随分片目录发布媒体根路径，回滚时保留旧路径。文件访问无需向 PG2 查询根路径。

## 备份、恢复与验证

恢复命令仅接受完成标记为 `ReadLab 3` 的快照。旧版快照缺少目录和清单，需要在旧环境中还原后再升级已有数据库。

先退出协调器。装载与快照支持初始双库分片布局，包括由热备接管后的等价布局。执行 `./launch.sh snapshot run/saved-pair` 备份到新目录。只在两个空库上用 `./launch.sh restore run/saved-pair` 恢复可信快照。恢复前需要原始输入、可访问的 HDFS 文件和同一份媒体清单。恢复逐库执行，中断后需检查两个库再决定如何重试。自动化测试可用 `--check --media` 验证这一流程。

`verify` 按记录 ID 将新装载的库和原始输入逐字段核对，含分片与所有榜位。已发生业务变更的快照不能直接同原始输入比较。`test_queries.py` 对比三种策略及四种并行模式，实际使用两个 Redis，还会模拟一次 Redis 连接异常。`test_system.py` 会写入测试数据并中断子进程，仅可对可丢弃副本执行。

快照包含两个 PostgreSQL 业务 schema、目录、媒体根路径和对应的 JSON、JSONL 清单，引用仍指向原 HDFS 目录。需另存对应媒体、原始输出、上传清单和协调器目录。可在 NameNode 容器中用 `hdfs dfs -get /readlab/<id> /tmp/<id>` 后执行 `docker compose cp namenode:/tmp/<id> <备份目录>`，移到独立存储。恢复媒体时先复制回容器，再用 `hdfs dfs -put /tmp/<id> /readlab/` 还原到原路径并检查副本。两个 DataNode 运行在同一宿主机，双副本无法抵御整机丢失。

## 配置与代码位置

| 变量或路径 | 用途 |
| --- | --- |
| `READLAB_HOME` / `READLAB_DATA` | 本地协调器目录，默认本仓库的 run。只读输入目录，默认 ../db-generation。 |
| `READLAB_PORT` / `READLAB_DB` | HTTP 端口默认 8765，容器数据库名默认 readlab。 |
| `READLAB_DSN1` / `READLAB_DSN2` | 同时指定时使用外部专用 PostgreSQL，外部实例单独管理，开启预备事务。外部快照需宿主机有匹配版本的 pg_dump 和 pg_restore。 |
| `READLAB_REDIS_URL1` / `READLAB_REDIS_URL2` | 默认回环地址 56381 / 56382。PG 端口为 57431 / 57432，WebHDFS 使用 59870、59864、59865。 |
| `dataset.py`、`media.py`、`engine.py` | 只读输入、WebHDFS、装载及派生表维护。独立合成样例仅见 sample.py。 |
| `cluster.py`、`maintenance.py` | 连接、路由、两阶段提交、故障恢复与双库快照。 |
| `placement.py`、`docker_admin.py`、`standby.py`、`test_operations.py` | 数据迁移、热备切换、故障和扩缩容验收。 |
| `planner.py`、`planner_stats.py`、`runtime.py`、`query_cache.py` | 模板和计划选择、协调器统计目录、锁与执行、逻辑 Agent、指标采集、节点缓存。 |
| `app.py`、`service.py`、`web/` | HTTP 和命令行、写入与查询、独立监控页面。 |
| `paper/build.py` | 用 Python 3.10 以上和完整 TeX Live（XeLaTeX、ctex、Fandol、PGFPlots）重算表格并编译。执行 `python3 paper/build.py --output Report-rebuilt.pdf`。署名取自提交包的 paper/team.json 或 --team 指定的姓名、学号数组。 |
