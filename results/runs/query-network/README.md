# Baseline、RBO 和 CBO 在不同网络条件下的查询性能

[总耗时图](latency.png) · [合并数据](comparison.csv) · [压测脚本](../../../bench_rtt.py) · [绘图脚本](../../../plot_rtt.py)

> 这是逐次访问 PostgreSQL 进行代价估算的旧版本记录。当前实现和复现步骤见[使用本地统计目录的复测](../query-network-local/README.md)。旧记录保留供对照。

## B1 查询策略对比

本轮只对比三种查询策略。两条查询、三档模拟带宽和五档模拟 RTT 构成 30 个测试条件。在每个条件下分别运行三种策略，每种测量 24 次。共 2,160 次测量，返回记录、顺序和分页标志全部通过校验。按同一条件下的查询耗时中位数计算，RBO 在 25 个条件下最快，Baseline 在 5 个条件下最快，CBO 未取得最低中位耗时。

| 查询范围 | 50 Mbps | 100 Mbps | 1,000 Mbps |
| --- | --- | --- | --- |
| 单个用户 | RBO | RBO | Baseline |
| 最近 24 小时 | RBO | RBO | RBO |

表中每格列出的策略在五档 RTT 上都取得了该条件下的最低中位耗时。例子取 100 Mbps、20 ms RTT 下的单用户查询。Baseline 为 132.39 ms，RBO 为 126.12 ms，CBO 为 205.63 ms。此时 CBO 的规划耗时中位数为 101.15 ms，其中四次额外往返仅 RTT 一项就增加了 80 ms。结论仅适用于本轮查询和实现，未进行显著性检验。

## 如何读图

每个点对应同一查询、网络条件和策略下 24 次测量的中位耗时，越低越好。横轴是模拟的往返时间，列按带宽区分。三条线对应 Baseline、RBO、CBO。Join 由协调器自动选择，仅在请求记录和汇总中保留，用于解释耗时差异。

![三种策略的总耗时中位数](latency.png)

## 测量方法

- 数据来自经 `verify` 核验的独立 PostgreSQL 快照。北京 576,642 条阅读，香港 423,358 条。两条查询均筛选北京地区的科技类阅读，按时间降序、记录编号升序返回前 12 条并检查是否有下一页。
- 单用户查询按北京活跃用户的阅读条数、UID 排序，取中间位置的用户。本轮选到 UID 5421。时间窗口查询以北京库最后一条阅读为终点，取最近 24 小时。CBO 在应用文章分类过滤前估计的行数分别为 95 和 5,118。
- 每档带宽下都设置 0、5、10、20、50 ms 的模拟 RTT。每次逻辑节点调用在本机实测时间上额外等待 `RTT + (请求字节 + 响应字节) / 带宽`。0 ms 时仍计传输时间。字节数按逻辑消息的 JSON 编码计算。模拟等待会受操作系统计时精度和调度影响。
- 固定一个客户端，关闭查询内并行、查询间并行及 Redis。每个组合预热两次，测量时在三种策略的六种执行顺序间轮换四次。每次与首个 Baseline 结果比较有序记录和分页标志。总耗时包括 Python 协调器的规划、查询、模拟通信和合并，未经过 HTTP。
- Baseline 取 PG2 的科技文章目录并查询两侧的阅读记录。RBO 裁剪香港阅读分片，向 PG2 取文章键，查询 PG1 后再向 PG2 补全本页信息。两者都发起 3 次逻辑调用。CBO 同样裁剪分片，先做 3 次 EXPLAIN 和 1 次统计查询，再选择 Direct Join（2 次业务调用）或 Semi-Join（3 次业务调用）。

## 复现

在项目根目录执行。当前机器已用两库快照建立独立的 `readlab_bench` 和对应的 `run/bench` 协调器目录。若使用其他环境，请指定匹配的数据库与协调器目录，同一对库已有服务时需先关闭服务。带宽参数使用字节/秒，1 Mbps 对应 125,000 字节/秒。

```bash
(
  set -e
  export READLAB_DB=readlab_bench READLAB_HOME="$PWD/run/bench"
  for mbps in 100 1000 50
  do
    .venv/bin/python -B bench_rtt.py --bandwidth "$((mbps * 125000))" \
      --rtt 0 5 10 20 50 --samples 24
  done
)
```

各次实验独立保存 `config.json`、`requests.csv`、`node_calls.csv` 和 `summary.csv`。用 `run_id` 和 `request_id` 关联请求与节点明细，只汇总 `phase=measure`。P50 用中位数，P95 取耗时升序后的第 ⌈0.95n⌉ 项。离线绘图需要 Matplotlib。重新跑实验后，把下方的三个目录替换成新打印的路径。

```bash
uv run --no-project --with matplotlib==3.10.7 python plot_rtt.py \
  results/runs/20261226T142925Z-rtt-13da791f \
  results/runs/20261226T142552Z-rtt-fe46c530 \
  results/runs/20261226T142753Z-rtt-2c55c053 \
  --out results/runs/query-network
```

| 模拟带宽 | 原始数据 | 按策略汇总 |
| --- | --- | --- |
| 50 Mbps | [运行目录](../20261226T142925Z-rtt-13da791f/) | [CSV](../20261226T142925Z-rtt-13da791f/summary.csv) |
| 100 Mbps | [运行目录](../20261226T142552Z-rtt-fe46c530/) | [CSV](../20261226T142552Z-rtt-fe46c530/summary.csv) |
| 1,000 Mbps | [运行目录](../20261226T142753Z-rtt-2c55c053/) | [CSV](../20261226T142753Z-rtt-2c55c053/summary.csv) |
