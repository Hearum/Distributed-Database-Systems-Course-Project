# 故障与迁移实验

对应[报告](../../Report-and-Manual.pdf)第 10 节表 13–16 和[答辩 PPT](../../分布式数据库系统课程大作业-答辩.pptx)第 19–23 页。原始查询实验仍用 [原主数据集](../validation/inputs.json)，本目录单独记录拓扑变更。执行 `python3 -B paper/operations.py` 即可离线检查日志、重算表格。

## 全量输入与环境

- [输入标识](inputs.json)记录脚本和三个输出文件的 SHA-256。在含老师原始素材的空工作目录中，安装 numpy、Pillow，运行 `python3 -c "import random,runpy; random.seed(20261228); runpy.run_path('genTable_mongoDB10G.py')"`。该命令会改写当前目录下的输出文件。生成器源码未改动。此次只装载关系数据和路径，未复制 HDFS 文件。使用已有输出时可跳过生成。
- [装载](load.json)与[独立核验](audit.json)记录 10,000 位用户、10,000 篇文章、1,000,000 条阅读、14,531 行 Be-Read 和 695 个榜位。核对每条阅读的唯一编号、字段、所属分片、各类 UID 列表与全部榜位。得分另按主键排序，对 PostgreSQL 二进制 COPY 流求摘要。媒体计数来自本地文件。关系库测试的媒体根路径是占位配置。
- macOS arm64、Python 3.12、PostgreSQL 16.2。物理实例 1、2 起初对应北京、香港，5 是 1 的同步热备，3 是扩容目标。1 停机后路由变为 [5, 2]。本机 east、west 标签只表示逻辑位置。6 和 7 分别在两台独立 Linux 主机上，由协调器通过两条 SSH 隧道连接。各实例仅监听回环地址，使用独立数据目录、UTF-8、C 排序和 16 个预备事务槽。没有使用 GPU。
- 管理实验使用 `Runtime`，规则优化、允许读并行，关闭模拟网络等待和 Redis。所有计时均为协调器进程的单调时钟，单位 ms。切换、跨机整片和下线地区节点各场景只执行一次，不据此推断延迟分布。

## 记录与计数

| 记录 | 操作和核对方法 |
| --- | --- |
| [热备](failover.json) | 先写随机姓名，确认可读。用 pg_ctl immediate 真实停库。监视器检查主进程，提升热备。停库命令返回后轮询，记录发令及首次失败到读回标记的两段时间。验证新主可写并恢复姓名。 |
| [扩缩容](scale.json) | 3 次往返，6 次迁移，每次 888,623 行。表 14 使用 through_gate_ms，计到连接池更新。每次核对得分、三类榜单摘要及查询结果。每次扩容后改变一条阅读的日期，确认得分变化，再改回并比对。 |
| [中断](crash.json) | 在迁移的全部 PREPARE 后及首库 COMMIT 后强制结束协调子进程。核对路由、目标 schema、预备事务数，独立审计。再在三节点上重建并全量核验。 |
| [下线地区实例](drop-base.json) | 分别移出北京、香港实例，另一地区角色不动。先收回排行，再将待移出的地区角色搬到腾出的实例，核验后迁回。rows 统计实际复制次数，部分得分可能经过两次传输。最后再次[核对原始输入](returned.json)。 |
| [跨站点整片](migration.json) | 物理实例 2 → 6 → 7 → 2。三段每段 459,014 行。逐表记录 SHA-256、行数、COPY 字节数。表 15 的 ms 含建表、传输、校验、建索引、提交和路由切换。单份数据字节数不含读回和协议开销。逐段核对同一用户首 100 条与最后一天对应的日周月榜，迁回后全量核对。 |
| [同机](user-local.json)和[跨主机](user-remote.json)改区 | 同一份 sample.py 输入，4 位用户、7 篇文章、120 条阅读。UID 7 携 107 条阅读往返，预热 1 个往返再测 5 个，每组 10 个计时样本。逐次检查源端、目标端所有事件和三个榜单，计时不含检查。 |
| [小样例查询](sample-queries.json)、[小样例写入](sample-writes.json)、[全量查询](full-queries.json) | 复跑原 test_queries.py 和 test_system.py。查询回归使用两个本机 Redis 7.4.2，覆盖 10 组查询、4 种并行组合、缓存与异常回退。写入测试使用可丢弃的小样例副本。 |

## 复现

在项目根目录按 [README](../../README.md) 创建虚拟环境。以下命令创建隔离实例、自动建立热备并运行停机、扩缩容、中断恢复和下线地区节点测试。结果目录须不存在。省略 `--data` 使用小样例。该脚本不用 Docker 或 HDFS。

```bash
.venv/bin/python demo_cluster.py --check run/check-01 --data ../db-generation
```

跨机实验单独运行。以下均使用可丢弃库。让每个 PG 的管理用户能创建 schema、读取 pg_control_system 和执行预备事务。用 SSH 本地转发或 TLS 连接两个独立的空实例，在协调器环境中配置 READLAB_DSN6 和 READLAB_DSN7，分别设置 READLAB_DC6、READLAB_DC7。保留原来的两个地区角色、READLAB_HOME、READLAB_DATA 与连接配置，停止网页后运行下列第一条命令。目标必须不含 readlab，程序会迁出香港角色并在结束时迁回。请勿对生产库或需要保留的演示库执行测试。

```bash
.venv/bin/python test_operations.py migrate --test-copy --target 6 --remote 7 --out run/move-01.json
```

改区比较另建两对空数据库，分别在同机及两台主机上。每组单独设置 READLAB_HOME、READLAB_DSN1 和 READLAB_DSN2。两组都令 READLAB_DATA 指向同一份样例。第一组用 `export READLAB_DATA="$READLAB_HOME/data"` 后执行 `.venv/bin/python sample.py`，第二组直接引用这份数据。每组在新空库中运行下列命令。

```bash
.venv/bin/python -c "from cluster import Cluster,exclusive; from engine import load
with exclusive(): load(Cluster(),'/readlab/sample')"
.venv/bin/python test_operations.py user-move --test-copy --rounds 5 --out "$READLAB_HOME/timing.json"
```
