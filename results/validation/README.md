# Docker 版功能验收

本目录对应以 `b697c11` 为基础的 Docker 版工作区。这里记录一次功能回归，未开展正式性能实验。上级目录中的旧 JSON 来自原型，不用于当前报告。

| 条目 | 方法与结果 |
| --- | --- |
| G1–G3、D3 | [输入标识](inputs.json)、[装载](load.json)、[部署与 HDFS 检查](deployment.json)。原版生成器输出 30,442 个原始媒体引用，另生成 502 份 MP4。每个文件上传时按其自身路径读回校验长度、SHA-256 和两处块位置。对本次目录执行 HDFS fsck，30,944 块均为双副本。 |
| G4、G5、G7、D1、D2、A3 | [独立核验](audit.json)。主数据执行 upload、load --media-id 和 verify。重启两个 PostgreSQL 容器后检查行数，在两座空库 restore 快照并 verify。两份核验一致。第二份数据由同一原始脚本在独立目录重新生成，逐条打乱 read.dat 后重新装载和审计，结果相同。其本地引用全部检查，HDFS 仅抽取一份正文、一张图片和一段视频及预览。第二份完整输入和乱序副本验收后已清理。 |
| G6、Q1–Q3、D4–D5、C1、C3、R2–R3、E1–E4 | [查询验证](queries.json)。运行 `test_queries.py`。比较业务字段、顺序和是否有下一页。检查四种并行组合、模拟等待公式、实时和预计算榜单、缓存命中与到期。注入 Redis 客户端连接异常并恢复，验证单节点回退。注入查询分支异常，检查下次读取两侧均未命中。旧实验入口改为从库中选参数，正式 Benchmark 留待后续。 |
| G4、C2、C4、R3、A1、A3 | [隔离副本写入](writes.json)。`test_system.py --test-copy` 在三个专用数据库对中创建记录，测试迁移、分类变更、读取并发、增量统计和重建。在两库准备后及首库提交后中断子进程，核对恢复后的归属和未决事务。 |
| R4、M1–M3、A1–A2 | [网页检查](web.json)。用 Chrome 访问业务页和监控页，切换榜单、翻页、筛选视频、拖动播放。Range 返回 206，缺失文件返回 404。非法编号返回 400 且原数据未变。轮询不增加业务请求量。首轮将 READLAB_DATA 指向不存在的目录，此文件记录最终版本复测。 |
| A4 | [报告草稿](../../Report-and-Manual.pdf) 由当前结果和截图生成。正式实验、组员姓名、学号及实际分工待补。 |

## 复现

原始输入按 [操作手册](../../README.md) 装载。使用原始生成器时每轮数据都可能不同，检查逻辑一致性与差异数，不使用历史计数作为断言。若需验证读取顺序，在独立目录复制三份数据文件，保留原文章目录，将 read.dat 行随机重排后载入专用空库，比较两次 verify 的 JSON 字段。

以下在项目目录中创建全新的隔离样例。已有同名测试库时应换一个名称。服务容器需先通过 `./launch.sh start` 启动。

```bash
(
  set -e
  export READLAB_DB=readlab_sample_check READLAB_HOME="$PWD/run/sample-check"
  export READLAB_DATA="$READLAB_HOME/data"
  docker compose exec -T pg1 createdb -U readlab "$READLAB_DB"
  docker compose exec -T pg2 createdb -U readlab "$READLAB_DB"
  .venv/bin/python sample.py
  ./launch.sh load
  ./launch.sh verify
  ./launch.sh verify-media
  .venv/bin/python test_queries.py
  .venv/bin/python test_system.py --test-copy
)
```

样例使用非连续 ID、闰日窗口、倾斜阅读、乱序与相同时间戳、重复正文和两段不同视频。该路径仅用于功能验证。
