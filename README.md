# ReadLab 分布式阅读系统

ReadLab 把用户和阅读历史按地区分到两个独立的 PostgreSQL 实例上，按文章类别维护副本，并计算日榜、周榜和月榜。网页可以看文章原文、图片和视频，查询跨库阅读明细，新增或修改记录，查看节点状态。

[英文项目报告和操作手册](Report-and-Manual.pdf) · [中文演示步骤](演示步骤.md) · [原始测试数据](results/)

![2018 年 1 月 11 日的阅读排行榜](paper/ranking.png)

## 启动

在 macOS Apple Silicon、Python 3.12 上完成测试。使用普通用户运行，首次安装依赖需要联网。默认使用随 `pgserver` 分发的两套 PostgreSQL 16.2 进程，通过本机 TCP 连接。系统不会修改全局 PostgreSQL 配置。请从本项目根目录执行命令。

### 无需课程数据的快速体验

```bash
git clone https://github.com/Hearum/Distributed-Database-Systems-Course-Project.git
cd Distributed-Database-Systems-Course-Project
READLAB_HOME="$PWD/../sample-run" bash launch.sh serve --sample --open
```

样例有 20 位用户、10 篇纯文本文章和 1,200 条阅读，覆盖两库与三种榜单。浏览器打开 [本机页面](http://127.0.0.1:8765/)，按 Ctrl+C 关闭服务及两个托管实例。样例与全量数据使用不同的运行目录。首次装载时选择数据集，以后启动复用原库。

### 复现实验

课程原始素材和本机运行数据不随代码发布。将课程的 `db-generation.rar` 放在项目目录旁，或用 `READLAB_SOURCE` 指向压缩包或解压后的根目录。解压目录中应有 `bbc_news_texts`、`image`、`video`。macOS 自带的 bsdtar 可以解开本次课程包。

```bash
export READLAB_SOURCE="/absolute/path/to/db-generation.rar"
bash launch.sh serve --open
```

也可以双击 `启动演示.command`。脚本优先使用同级目录中的 `../run/env`，首次启动会创建虚拟环境。可设置 `PYTHON` 指定 Python 3.12 的路径。数据和 PostgreSQL 文件留在 `../run`，请保留这一目录。硬链接可用时建议预留至少 4 GiB，不能创建硬链接时预留 22 GiB 以上。首次启动包括依赖下载、解压、数据生成、批量导入和两张派生表的构建。已初始化的数据库不会自动覆盖。

`dataset.py` 按课程 10G 生成器的采样顺序和概率生成三份 JSON Lines 数据，固定随机种子 2026，并排序素材文件名。图片数量采用脚本实际的 1–3 张。正文、图片和原始视频在 `articles/article{aid}/` 中。相同文件以硬链接共享，按只读数据使用。另用 FFmpeg 将 FLV 中的音视频流封装为 MP4，支持拖动播放。实验只运行 10G 配置。

如果已运行课程 MongoDB 版本的生成脚本，可设置 `READLAB_DATA` 指向包含 `user.dat`、`article.dat`、`read.dat` 和 `articles/` 的现成目录，用新的 `READLAB_HOME` 启动。外部目录仅供读取。没有 `preview.mp4` 的外部视频可直接下载原始 FLV。校验器按课程生成顺序读取事件，要求 `read.dat` 按时间及 ID 排序。

## 数据放在哪里

| 逻辑表 | DBMS 1 · 北京 | DBMS 2 · 香港 |
| --- | --- | --- |
| User | 5,956 位北京用户 | 4,044 位香港用户 |
| Article | 4,497 篇 science | 全部 10,000 篇 |
| Read | 北京用户的 565,340 条记录 | 香港用户的 434,660 条记录 |
| Be-Read | 4,497 行 science 统计 | 全部 10,000 行 |
| Popular-Rank | 117 个日榜 | 17 个周榜、5 个月榜 |

- 两库均使用 `readlab` schema。`schema.sql` 给出物理字段。`ts` 为毫秒时间戳，`duration` 为 readTimeLength，`agreed/commented/shared` 表示点赞、评论、分享。Be-Read 的四个数组按 UID 排序，重复行为重复计入，评论以标记位判断。
- 无条件文章查询只读完整目录。北京用户读取 technology 时，先把本地用户和阅读记录连接起来，再向香港批量取本页缺失的文章。修改地区会迁移用户及全部阅读记录，修改分类会同步调整 Article 和 Be-Read 副本。
- 北京时间自然日、周一开始的自然周、自然月均采用左闭右开区间。每条阅读计一次，先按阅读次数降序，再按数值 AID 升序取前五。DBMS 1 的辅助表 `scores` 保存每个非空周期的文章计数。编辑阅读时只更新受影响的文章和新旧周期。
- 应用串行处理请求，通过两阶段提交与持久化决定文件处理跨库写入。请让一个协调器独占这对库。程序重启时自动收尾尚未完成的提交。不要单独删除决定文件或在两套协调器之间共享实例。媒体用本机只读目录存放。快照可手动恢复到另一对实例，没有自动热切换。

## 管理、验证和测试

先用 Ctrl+C 退出网页服务。以下命令会启动所需的托管实例，最后用 `stop` 关闭。若要在空库单独测装载时间，用 `bash launch.sh load`。重建统计可用 `bash launch.sh rebuild`，已有业务记录会保留。仅在明确要用原始输入替换业务表时使用 `load --replace`，这会丢弃后续写入。

```bash
bash launch.sh status
bash launch.sh verify
bash launch.sh bench
../run/env/bin/python evidence.py
bash launch.sh stop
```

`verify` 适用于刚装载且尚未做演示写入的数据。它独立重放源文件，逐字段比对两库事件，检查分片、文章副本、媒体文件、四类用户列表及全部榜位。`bench` 对照实时聚合和预计算查询。`evidence.py` 统计先截断各节点前五名会遗漏多少全局候选。命令默认在终端输出结果，不覆盖报告附带的测量数据。

### 备份、恢复和故障测试

以下命令假设已有完整的 `../run`，并使用一对新目录。快照是两份只包含业务 schema 的 PostgreSQL 逻辑转储。另行保留不可变的媒体和源数据。仅恢复可信快照。

```bash
bash launch.sh snapshot ../saved-pair
bash launch.sh stop
(
  export READLAB_DATA="$PWD/../run/data"
  export READLAB_HOME="$PWD/../restored"
  export READLAB_PG_PORT=57531
  bash launch.sh restore ../saved-pair
  bash launch.sh verify
  "$READLAB_HOME/env/bin/python" test_system.py --test-copy
  bash launch.sh stop
)
```

`test_system.py` 会在还原副本上写入测试数据，两次强制退出测试子进程，并在恢复后检查用户归属、阅读记录和未决事务。最后将增量结果与全量重建逐行比较。请勿在需要保留的演示库上运行此测试。需要原始状态时，将快照恢复到另一组空目录。

### 配置

| 环境变量 | 默认值或用途 |
| --- | --- |
| `READLAB_HOME` | `../run`，含虚拟环境、数据库、节点日志、口令和提交决定 |
| `READLAB_SOURCE` | `../db-generation.rar`，首次全量生成使用 |
| `READLAB_DATA` | `$READLAB_HOME/data`，也可指向已有数据 |
| `READLAB_PORT` | 本机 HTTP 端口 8765 |
| `READLAB_PG_PORT` | 初始化时的第一个端口 57431，第二个加一。后续启动沿用同一设置 |
| `READLAB_DSN1` 和 `READLAB_DSN2` | 同时指定时连接外部 PostgreSQL，生命周期由管理员负责 |

外部模式要求两套独立、专用、编码一致的 PostgreSQL 16 数据库，连接用户有建 schema 权限，`max_prepared_transactions` 建议至少 8。跨主机请使用受保护的数据库连接。托管实例的快照助手不管理外部实例。Web 端仅监听回环地址，没有用户认证，请勿将其暴露到公网。遇到端口冲突检查 `node1.log` 和 `node2.log`。若首次数据生成中断，保留原目录排查，换一个空的 `READLAB_HOME` 重新开始。

### 接口示例

```bash
curl 'http://127.0.0.1:8765/api/browse?table=reads&region=Beijing&uid=7579&aid=247'
curl 'http://127.0.0.1:8765/api/rank?grain=daily&day=2018-01-11'
curl 'http://127.0.0.1:8765/api/article?aid=247'
curl 'http://127.0.0.1:8765/api/status'
```

`GET /api/browse` 支持 `users/articles/reads/be_read`、`offset` 和 `size`。阅读查询另可传入毫秒级 `since` 和 `until`。`POST /api/save` 接受 JSON，指定 `table`、`mode`（`insert` 或 `update`）、主键及待写入字段。只允许通过业务表写入，`POST /api/rebuild` 携带空 JSON 对象重建派生表。

## 文件索引

| 路径 | 作用 |
| --- | --- |
| `app.py`、`web/` | 管理命令、HTTP 接口、静态网页与媒体传输 |
| `dataset.py`、`sample.py` | 课程数据复现和独立体验样例 |
| `cluster.py`、`maintenance.py` | 双实例管理、两阶段提交、恢复、快照 |
| `schema.sql`、`engine.py`、`service.py` | 物理表、装载、聚合、查询、在线写入与监控 |
| `verify.py`、`test_system.py` | 全量核验、写入测试与故障注入 |
| `benchmark.py`、`evidence.py`、`results/` | 性能对照、局部排名反例及原始测量 |
| `paper/` | 排版源码与实测截图。在有 Georgia、Arial、Arial Unicode、Andale Mono 字体的 macOS 环境中另装 ReportLab，执行 `python3 paper/build.py` 生成公开版报告 |

完整实验在单台主机上运行两个独立 PostgreSQL 进程。性能数字反映本机回环网络下的单客户端测量，未测跨机网络代价。报告内含基线定义、采样口径和限制。
