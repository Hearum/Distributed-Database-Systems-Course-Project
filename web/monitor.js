"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) =>
  String(s ?? "").replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c],
  );
const fmt = (n) => Number(n).toLocaleString("en-US");
const roles = ["", "北京", "香港", "排行"];
const names = ["User", "Article", "Read", "Be-Read", "Popular-Rank"];
function server(n) {
  let title = `<h2>PG${n.slot} · ${roles[n.i]}　${esc(n.dc)}</h2>`;
  if (!n.online)
    return `<div class="panel pad">${title}<div class="alert">节点不可用，请检查 PostgreSQL 进程。</div></div>`;
  const locations =
    n.i === 3 ? ["", "", "", "", "日、周、月榜"] : n.i === 1
      ? ["北京", "科学副本", "北京用户", "科学副本", "日榜"]
      : ["香港", "科学与科技", "香港用户", "科学与科技", "周榜与月榜"];
  const hit = n.disk + n.cache ? ((100 * n.cache) / (n.disk + n.cache)).toFixed(2) : "—";
  const m = n.metrics;
  const cache = !n.redis.enabled ? "已关闭" : n.redis.online ? "在线" : "回退到 PostgreSQL";
  return `<div class="panel pad"><span class="online"> 正常</span>${title}
  <p>PostgreSQL ${esc(n.version)}　·　${esc(n.host)}:${n.port}</p>
  <div class="metrics">${[
    ["数据库 MiB", (n.bytes / 1048576).toFixed(1)],
    ["连接", n.sessions],
    ["提交", fmt(n.commits)],
    ["缓冲区命中", hit + "%"],
  ]
    .map(([k, v]) => `<span><b>${v}</b>${k}</span>`)
    .join("")}</div>
  ${metrics([["调用 / 秒",m.rate],["错误率",errorRate(m)],["P50",duration(m.p50)],["P95",duration(m.p95)]])}
  ${n.standby ? `<p>备库 PG${n.standby} · ${n.replication ? esc(n.replication.sync_state)+" · 重放相差 "+fmt(n.replication.lag)+" B" : "复制连接中断"}</p>` : ""}
  <p>Redis · ${cache}</p>
  ${metrics([["命中",m.hit],["未命中",m.miss],["回退",m.fallback],["缓存耗时",duration(m.cache_ms)]])}
  <p>节点请求 ${fmt(m.count)} 次 · SQL ${fmt(m.sql)} 次 · 模拟等待 ${duration(m.delay_ms)}</p>
  <p>上行 ${fmt(m.sent)} B · 下行 ${fmt(m.received)} B · 节点执行 ${duration(m.db_ms)}</p>
  <table><thead><tr><th>表</th><th>分片</th><th>行数</th></tr></thead><tbody>
  ${["users", "articles", "reads", "be_read", "popular_rank"].map((k, i) => !(k in n.tables) ? "" : `<tr><td>${names[i]}</td><td>${locations[i]}</td><td>${fmt(n.tables[k])}</td></tr>`).join("")}</tbody></table>
  <div class="note">累计插入 ${fmt(n.inserted)} 行，更新 ${fmt(n.updated)} 行，删除 ${fmt(n.deleted)} 行。<br>回滚 ${n.rollbacks} 次。${n.scores ? "辅助计数表 " + fmt(n.scores) + " 行。" : ""}</div></div>`;
}
const duration = n => n == null ? "—" : n.toFixed(2) + " ms";
const errorRate = m => m.count ? (m.errors*100/m.count).toFixed(1)+"%" : "—";
const metrics = rows => `<div class="metrics">${rows.map(([title,value]) =>
  `<span><b>${esc(value)}</b>${esc(title)}</span>`).join("")}</div>`;
let loading = false;
async function monitor() {
  if (loading) return;
  loading = true;
  try {
    const node = $("node").value;
    const query = new URLSearchParams({node, run_id:$("run").value.trim()});
    const response = await fetch("/api/status?" + query);
    if (!response.ok) throw new Error("status");
    const data = await response.json();
    const up = data.nodes.filter(n => n.online).length;
    $("health").classList.toggle("off", up !== data.nodes.length || data.pending);
    $("health").textContent = data.pending ? "事务待恢复" : up + " / " + data.nodes.length + " 节点在线";
    $("clock").textContent = "每 5 秒刷新　·　" + new Date().toLocaleTimeString() + "　·　采集 " + duration(data.sampling_ms);
    $("manage").hidden = !data.admin;
    if (data.admin) {
      const slots = data.nodes.map(n => n.slot);
      $("routes").textContent = data.nodes.map(n => roles[n.i]+" → PG"+n.slot+" ("+n.dc+")").join("　");
      const options = slots.map(s => `<option value="${s}">PG${s}</option>`).join("");
      if ($("from").innerHTML !== options) $("from").innerHTML = options;
    }
    const rankOption = $("node").querySelector('[value="3"]');
    rankOption.disabled = data.nodes.length !== 3;
    if (rankOption.disabled && node === "3") {
      $("node").value = "";
      setTimeout(monitor, 0);
    }
    const m = data.metrics.requests;
    $("overview").innerHTML = metrics([["业务请求",m.count],["请求 / 秒",m.rate],["错误率",errorRate(m)],["P50",duration(m.p50)],["P95",duration(m.p95)]]);
    $("nodes").innerHTML = data.nodes.filter(n => !node || String(n.i) === node)
      .map(n=>server({...n,metrics:data.metrics.nodes[n.i]})).join("");
    $("requests").innerHTML = data.metrics.recent.map(e => {
      const plan = [e.plan.strategy,e.plan.join].filter(Boolean).join(" · ");
      const nodes = e.calls.map(c=>c.node).join(" → ");
      const values = [new Date(e.timestamp*1000).toLocaleTimeString(),e.operation+" "+(e.table||"")+(e.ok?"":" 失败"),plan,nodes||"—",
        ...[e.lock_ms,e.planning_ms,e.merge_ms,e.delay_ms,e.ms,e.client_ms].map(duration)];
      return "<tr>"+values.map(x=>`<td>${esc(x)}</td>`).join("")+"</tr>";
    }).join("") || '<tr><td colspan="10">暂无请求</td></tr>';
  } catch {
    $("health").classList.add("off");
    $("health").textContent = "连接中断";
    $("clock").textContent = "无法获取最新数据";
  } finally {
    loading = false;
  }
}
$("action").onchange = () => {
  $("fromLabel").hidden = $("action").value === "join";
  $("toLabel").hidden = $("to").disabled = $("action").value === "drop";
};
$("placement").onsubmit = async e => {
  e.preventDefault();
  const action = $("action").value, slot = Number($("from").value), target = Number($("to").value);
  const task = action === "join" ? `把得分和榜单迁到 PG${target}` :
    action === "drop" ? `迁出并下线 PG${slot}` : `将 PG${slot} 的业务表迁往 PG${target}`;
  if (!confirm(task+"？操作期间请求会等待。")) return;
  $("apply").disabled = true;
  $("result").textContent = "正在迁移并核验数据…";
  try {
    const r = await fetch("/api/topology", {method:"POST",headers:{"Content-Type":"application/json"},
      body: JSON.stringify({action,slot,target})});
    const data = await r.json();
    $("result").textContent = r.ok ? `已核验并转移 ${fmt(data.rows)} 行，用时 ${duration(data.ms)}。` : data.error;
  } catch {
    $("result").textContent = "连接中断，请先刷新并检查当前路由。";
  } finally {
    $("apply").disabled = false;
    await monitor();
  }
};
$("refresh").onclick = $("node").onchange = $("run").onchange = monitor;
monitor();
setInterval(() => { if (!document.hidden) monitor(); }, 5000);
