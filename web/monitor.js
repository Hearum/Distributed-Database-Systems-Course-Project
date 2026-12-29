"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) =>
  String(s ?? "").replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c],
  );
const fmt = (n) => Number(n).toLocaleString("en-US");
const roles = {primary:"主库",standby:"热备",isolated:"隔离",empty:"空闲"};
const sync = {sync:"正常同步",degraded:"已降级",catching:"追赶中",verifying:"恢复同步",reseed:"需要重建",detaching:"解除中"};
const activity = {save:"正在写入",rebuild:"正在重建统计",migrate:"正在迁移分片",move:"正在迁移分片",switchover:"正在切换主备",arm:"正在建立热备",disarm:"正在解除热备"};
const labels = {Beijing:"北京",HongKong:"香港",science1:"science ①",science2:"science ②",technology:"technology",daily:"日榜",weekly:"周榜",monthly:"月榜",scores:"scores"};
const names = ["User", "Article", "Read", "Be-Read", "Popular-Rank"];
function server(n) {
  const title = `<h2>PG${n.slot} · ${roles[n.role]} ${n.primary ? "← PG"+n.primary : ""}</h2>`;
  const container = n.container ? `<p>Docker · ${esc(n.container)}${n.disk_available != null?" · 可用 "+(n.disk_available/1073741824).toFixed(1)+" GiB":""}</p>` : "";
  const retry = n.retry_at*1000>Date.now() ? " · 下次重试 "+new Date(n.retry_at*1000).toLocaleTimeString() : "";
  const hint = n.reason ? `<p>${esc(n.reason)} ${n.changed ? " · "+new Date(n.changed*1000).toLocaleTimeString() : ""}${retry}</p>` : "";
  if (n.online===null) return `<div class="panel pad">${title}${hint}<p>暂未采集，等待刷新</p></div>`;
  if (!n.online)
    return `<div class="panel pad">${title}${container}${hint}<p>${n.role==="isolated"?"已禁止原实例启动":"暂无实时连接"}</p></div>`;
  const list = keys => n.units.filter(x=>keys.includes(x)).map(x=>labels[x]).join("、") || "—";
  const users = list(["Beijing","HongKong"]), articles = list(["science1","science2","technology"]);
  const locations = [users,articles,users,articles,list(["daily","weekly","monthly"])];
  const hit = n.disk + n.cache ? ((100 * n.cache) / (n.disk + n.cache)).toFixed(2) : "—";
  const m = n.metrics || {count:0,rate:0,hit:0,miss:0,fallback:0,sql:0,sent:0,received:0};
  const cache = !n.redis.enabled ? "已关闭" : n.redis.online ? "在线" : "回退到 PostgreSQL";
  return `<div class="panel pad"><span class="online">${n.stale?"上次采集":"正常"}</span>${title}
  ${container}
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
  ${n.standby ? `<p>热备 PG${n.standby} · ${sync[n.ha] || "待核验"} · ${n.eligible?"可接管":"禁止接管"}</p>
    <p>WAL 积压 ${n.replication?.lag == null ? "未知":fmt(n.replication.lag)+" B"} · 重放位置 ${esc(n.replication?.replay_lsn||"—")}</p>
    <p>复制槽剩余 WAL 额度 ${n.replication?.safe_wal_size==null?"—":fmt(n.replication.safe_wal_size)+" B"}</p>` : n.role==="primary"?"<p>暂无热备</p>":""}
  ${hint}
  <p>Redis · ${cache}</p>
  ${metrics([["命中",m.hit],["未命中",m.miss],["回退",m.fallback],["缓存耗时",duration(m.cache_ms)]])}
  <p>节点请求 ${fmt(m.count)} 次 · SQL ${fmt(m.sql)} 次 · 模拟等待 ${duration(m.delay_ms)}</p>
  <p>上行 ${fmt(m.sent)} B · 下行 ${fmt(m.received)} B · 节点执行 ${duration(m.db_ms)}</p>
  ${n.units.length ? `<table><thead><tr><th>表</th><th>分片</th><th>行数</th></tr></thead><tbody>
  ${["users", "articles", "reads", "be_read", "popular_rank"].map((k, i) => !(k in n.tables) ? "" : `<tr><td>${names[i]}</td><td>${locations[i]}</td><td>${fmt(n.tables[k])}</td></tr>`).join("")}</tbody></table>` : ""}
  <div class="note">累计插入 ${fmt(n.inserted)} 行，更新 ${fmt(n.updated)} 行，删除 ${fmt(n.deleted)} 行。<br>回滚 ${n.rollbacks} 次。${n.scores ? "辅助计数表 " + fmt(n.scores) + " 行。" : ""}</div></div>`;
}
const duration = n => n == null ? "—" : n.toFixed(2) + " ms";
const errorRate = m => m.count ? (m.errors*100/m.count).toFixed(1)+"%" : "—";
const metrics = rows => `<div class="metrics">${rows.map(([title,value]) =>
  `<span><b>${esc(value)}</b>${esc(title)}</span>`).join("")}</div>`;
let loading = false, state = null, busy = false;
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
    $("health").classList.toggle("off", Boolean(data.pending || data.unavailable.length || (!data.stale && up !== data.nodes.length)));
    $("health").textContent = data.pending ? "事务待恢复" : data.activity ? (activity[data.activity] || "正在变更拓扑") :
      data.unavailable.length ? "只读 · 暂不可用 PG"+data.unavailable.join("、PG") :
      data.stale ? "等待采集" : up + " / " + data.nodes.length + " 节点在线";
    $("clock").textContent = data.stale ? "节点数据暂未刷新" : "每 5 秒刷新　·　" + new Date().toLocaleTimeString() + "　·　采集 " + duration(data.sampling_ms);
    const changed = !state || data.version!==state.version;
    state = data;
    $("manage").hidden = !data.admin;
    if (data.blocked) $("health").textContent = data.blocked;
    if (changed) {
      const options = data.nodes.map(n=>`<option value="${n.slot}">PG${n.slot} · ${esc(n.dc)}</option>`).join("");
      $("node").innerHTML = '<option value="">全部节点</option>'+options;
      $("node").value = data.nodes.some(n=>String(n.slot)===node) ? node : "";
      $("from").innerHTML = options;
      controls(true);
    }
    if (!changed) controls();
    const last = data.migration;
    $("routes").textContent = "目录版本 "+data.version+(last ? ` · 上次迁移 PG${last.source} → PG${last.target} · ${last.units.join("、")} · ${fmt(last.rows)} 行 · ${fmt(last.bytes)} B · ${duration(last.ms)} · 已校验` : "");
    if (data.last_switch) {
      const sw=data.last_switch;
      $("routes").textContent+=` · 最近${sw.planned?"计划切换":"故障接管"} PG${sw.previous} → PG${sw.promoted} · ${duration(sw.ms)}`;
    }
    const cfg = data.config;
    $("links").textContent = "协调器 "+cfg.coordinator_dc+" · 通信模拟"+(cfg.simulate?"开启":"关闭")+"　"+["local","remote"].map(k=>{
      const v=data.metrics.links[k];
      return `${k==="local"?"中心内":"跨中心"} ${cfg[k+"_rtt_ms"]??cfg.rtt_ms} ms / ${fmt(cfg[k+"_bandwidth"]??cfg.bandwidth)} B/s · ${v.calls} 次 · ↑${fmt(v.sent)} B ↓${fmt(v.received)} B · ${duration(v.delay_ms)}`;
    }).join("　");
    const m = data.metrics.requests;
    $("overview").innerHTML = metrics([["业务请求",m.count],["请求 / 秒",m.rate],["错误率",errorRate(m)],["P50",duration(m.p50)],["P95",duration(m.p95)]]);
    const shown = data.nodes.filter(n=>!$("node").value||String(n.slot)===$("node").value);
    $("nodes").innerHTML = [...new Set(shown.map(n=>n.dc))].sort().map(dc=>
      `<h2>${esc(dc)}</h2><div class="split equal">${shown.filter(n=>n.dc===dc)
        .map(n=>server({...n,stale:data.stale,metrics:data.metrics.nodes[n.i]})).join("")}</div>`).join("");
    $("requests").innerHTML = data.metrics.recent.map(e => {
      const plan = [e.plan.strategy,e.plan.join].filter(Boolean).join(" · ");
      const nodes = e.calls.map(c=>"PG"+c.node+" · "+c.dc).join(" → ");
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
function controls(reset=false) {
  if (!state) return;
  const a=$("action").value, i=Number($("from").value), j=Number($("to").value);
  const src=state.nodes.find(n=>n.slot===i), dst=state.nodes.find(n=>n.slot===j);
  $("fromLabel").hidden=a==="join";
  $("toLabel").hidden=$("to").disabled=!["join","migrate","arm"].includes(a);
  $("siteLabel").hidden=$("pairLabel").hidden=a!=="join";
  $("extraLabel").hidden=$("extra").disabled=a!=="join"||!$("pair").checked;
  $("unbindLabel").hidden=a!=="drop";
  $("reseedLabel").hidden=a!=="arm";
  if (reset) $("units").innerHTML = a==="migrate" ? src.units.map(u=>
      `<label><input type="checkbox" value="${esc(u)}"> ${labels[u]}</label>`).join("") : "";
  const units=[...$("units").querySelectorAll("input:checked")].map(e=>e.value);
  const request={action:a,version:state.version};
  if (a!=="join") request.slot=i;
  if (!$("to").disabled) request.target=j;
  let issue="", task="";
  if (a==="join") {
    request.site=$("site").value.trim();
    task="加入空节点 PG"+j;
    if (dst) issue="目标已注册";
    if ($("pair").checked) {
      request.standby=Number($("extra").value);
      task+="，同时配置热备 PG"+request.standby;
      if (request.standby===j) issue="主备不能为同一节点";
    }
  } else if (a==="migrate") {
    request.units=units;
    if (!dst || !["primary","empty"].includes(dst.role) || i===j) issue="请选择另一个已注册的可写节点";
    else if (!units.length) issue="请勾选要迁移的分片";
    else if (units.some(u=>u.startsWith("science")) && dst.units.some(u=>u.startsWith("science")))
      issue="目标已持有另一份 science 副本";
    else task=`${src.dc===dst.dc?"中心内":"跨中心"}迁移 · PG${i}（${src.dc}）→ PG${j}（${dst.dc}） · ${units.map(u=>labels[u]).join("、")}${units.some(k=>["Beijing","HongKong"].includes(k))?"，用户随迁全部 Read":""}${units.some(k=>k.startsWith("science")||k==="technology")?"，文章随迁 Be-Read":""}`;
  } else if (a==="drop") {
    request.with_standby=$("unbind").checked;
    task="下线 PG"+i+(request.with_standby?" 及其热备":"");
    if (src.units.length) issue="请先迁空源节点";
    if (src.standby && !request.with_standby) issue="请先解除绑定或选择同时下线热备";
  } else if (a==="arm") {
    request.reseed=$("reseed").checked;
    task=`为 PG${i} 配置热备 PG${j}，在新卷上执行全量复制`;
  } else if (a==="disarm") {
    task="解除 PG"+i+" 的热备关系";
  } else if (a==="switchover") {
    if (!src.eligible) issue="请选择已通过同步验证的主库";
    task=`计划切换 PG${i} → PG${src.standby}，暂停读写并在新卷上重建原主库为热备`;
  } else {
    task="为隔离节点 PG"+i+" 创建新空卷，保留原卷";
  }
  $("previewText").textContent=issue||task;
  $("apply").disabled=Boolean(issue||busy||state.pending||state.activity||state.unavailable.length);
  return {task,request};
}
$("action").onchange=$("from").onchange=()=>controls(true);
$("placement").oninput=()=>controls();
$("placement").onsubmit=async e=>{
  e.preventDefault();
  const {task,request}=controls();
  if ($("apply").disabled || !confirm(task+"？操作期间请求会等待。")) return;
  busy=true;
  $("apply").disabled=true;
  $("result").textContent="正在执行并核验…";
  try {
    const r=await fetch("/api/topology",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(request)});
    const data=await r.json();
    $("result").textContent=r.ok ? (data.copies?.length ? `已核验并迁移 ${fmt(data.rows)} 行，${fmt(data.bytes)} B，用时 ${duration(data.ms)}。` : "操作完成，已刷新目录。") : data.error;
  } catch {
    $("result").textContent="连接中断，请先刷新并检查当前路由。";
  } finally {
    busy=false;
    await monitor();
    controls();
  }
};
$("refresh").onclick=$("node").onchange=$("run").onchange=monitor;
monitor();
setInterval(()=>{if(!document.hidden) monitor();},5000);
