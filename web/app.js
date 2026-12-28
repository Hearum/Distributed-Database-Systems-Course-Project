"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) =>
  String(s ?? "").replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c],
  );
const fmt = (n) => Number(n).toLocaleString("en-US");
const pretty = (o) => `<pre>${esc(JSON.stringify(o, null, 2))}</pre>`;
const cat = (s) => (s === "science" ? "科学" : "科技");
const media = (a, name) => `/media/${Number(a.aid)}/${encodeURIComponent(name)}`;
const timeText = (ts) => new Date(Number(ts) + 8 * 3600000).toISOString().slice(0, 19).replace("T", " ");
let page = "rank",
  grain = "daily",
  offset = 0,
  rankSeq = 0,
  detailSeq = 0,
  querySeq = 0;
function notice(s = "") {
  $("notice").textContent = s;
  $("notice").hidden = !s;
}
window.onunhandledrejection = (e) => {
  notice(e.reason.message);
  window.scrollTo(0, 0);
};
async function api(path, params = {}, post = false) {
  const url = "/api/" + path + (post ? "" : "?" + new URLSearchParams(params));
  const start = performance.now();
  const res = await fetch(
    url,
    post
      ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(params) }
      : {},
  );
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || "请求失败");
  if (data.request_id) {
    fetch("/api/timing", {
      method: "POST", headers: {"Content-Type":"application/json"},
      body: JSON.stringify({id:data.request_id, elapsed:performance.now()-start}),
    }).catch(() => {});
  }
  return data;
}
function openPage(name) {
  if (page !== name) document.querySelectorAll("video").forEach((v) => v.pause());
  notice();
  page = name;
  document.querySelectorAll("section").forEach((s) => (s.hidden = s.id !== name));
  document
    .querySelectorAll("nav button")
    .forEach((b) => b.classList.toggle("active", b.dataset.page === name));
  if (name === "browse") query(0);
  if (name === "rank") ranks();
}
$("tabs").onclick = (e) => {
  if (e.target.dataset.page) openPage(e.target.dataset.page);
};

function renderArticle(a, hits) {
  const text = a.body.trim().split(/\r?\n\s*\n/);
  const title = text.length > 1 ? text.shift() : a.title;
  const imgs = a.image.split(",").filter(Boolean);
  const metrics = [
    ["累计阅读", a.read_num],
    ["点赞", a.agree_num],
    ["评论", a.comment_num],
    ["分享", a.share_num],
  ];
  if (hits !== undefined) metrics.unshift(["本期阅读", hits]);
  return `<div class="sub"><em>${cat(a.category)}</em> ${esc(a.title)}　·　AID ${a.aid}　·　${esc(a.authors)}</div>
  <h2 class="headline">${esc(title)}</h2>
  <div class="metrics">${metrics.map(([k, v]) => `<span><b>${fmt(v)}</b>${k}</span>`).join("")}</div>
  <div class="body">${esc(text.shift() || a.abstract)}</div>
  ${text.length ? `<details><summary>展开全文</summary><div class="body">${esc(text.join("\n\n"))}</div></details>` : ""}
  <div class="media">${imgs.map((n) => `<a href="${media(a, n)}" target="_blank" rel="noopener"><img src="${media(a, n)}" alt="${esc(n)}"></a>`).join("")}</div>
  ${a.preview ? `<video controls preload="metadata" playsinline src="/preview/${Number(a.aid)}/${encodeURIComponent(a.video)}"></video>` : ""}
  <div class="note">${a.missing_body ? "正文暂时不可用，已显示摘要。<br>" : ""}
  ${a.body_file ? `<a href="${media(a, a.body_file)}" target="_blank" rel="noopener">正文原件</a>　` : ""}
  ${a.video ? `<a href="${media(a, a.video)}" download>原始视频</a>　` : ""}${a.relational_only ? "关系库演示仅显示摘要" : "课程生成数据，图文随机配对"}</div>`;
}
async function selectArticle(a, i) {
  const seq = ++detailSeq;
  document.querySelectorAll(".entry").forEach((el, j) => el.classList.toggle("chosen", i === j));
  const result = await api("article", { aid: a.aid });
  if (seq === detailSeq) $("feature").innerHTML = renderArticle(result, a.hits);
}
async function ranks() {
  if (!$("day").value) return;
  notice();
  const seq = ++rankSeq;
  detailSeq++;
  let r = await api("rank", { day: $("day").value, grain });
  if (seq !== rankSeq) return;
  let end = new Date(r.period + "T00:00:00Z");
  if (grain === "weekly") end.setUTCDate(end.getUTCDate() + 6);
  if (grain === "monthly") end.setUTCMonth(end.getUTCMonth() + 1, 0);
  let period = r.period + (grain === "daily" ? "" : " 至 " + end.toISOString().slice(0, 10));
  $("range").textContent = period + "　·　北京时间　·　按阅读次数排序";
  $("route").textContent = "阅读次数相同时按文章编号升序排列。";
  $("list").innerHTML =
    r.rows
      .map(
        (a, i) => `<button class="entry"><span class="position">0${i + 1}</span>
   ${a.image ? `<img alt="" src="${media(a, a.image.split(",")[0])}">` : ""}
   <div><strong>${esc(a.title)}</strong><small>${cat(a.category)} · ${esc(a.authors)}${a.video ? " · 视频" : ""}</small></div>
   <b>${a.hits}</b></button>`,
      )
      .join("") || '<div class="empty">该周期没有阅读记录</div>';
  $("feature").hidden = !r.rows.length;
  $("feature").innerHTML = "";
  document.querySelectorAll(".entry").forEach((el, i) => (el.onclick = () => selectArticle(r.rows[i], i)));
  if (r.rows.length) await selectArticle(r.rows[0], 0);
}
$("grain").onclick = (e) => {
  if (!e.target.value) return;
  grain = e.target.value;
  [...$("grain").children].forEach((b) => b.classList.toggle("active", b.value === grain));
  ranks();
};
$("day").onchange = ranks;

const region = '<option value="Beijing">北京</option><option value="HongKong">香港</option>';
const category = '<option value="science">科学</option><option value="technology">科技</option>';
function field(name, label, options) {
  return options
    ? `<select aria-label="${label}" name="${name}"><option value="">全部${label}</option>${options}</select>`
    : `<input placeholder="${label}" aria-label="${label}" name="${name}">`;
}
function filters() {
  const t = $("search").elements.table.value;
  const uid = field("uid", "UID"),
    aid = field("aid", "AID"),
    loc = field("region", "地区", region),
    catg = field("category", "分类", category);
  $("filters").innerHTML =
    t === "users"
      ? uid + loc + field("name", "姓名") + field("dept", "部门")
      : t === "reads"
        ? uid + aid + loc + catg + field("id", "阅读 ID")
        : aid + catg + field("title", "标题") + field("video", "媒体", '<option value="yes">含视频</option>');
}
const columns = {
  reads: {
    id: "记录",
    name: "用户",
    region: "地区",
    title: "文章",
    category: "分类",
    ts: "时间（北京时间）",
    duration: "阅读时长",
  },
  users: {
    uid: "UID",
    name: "姓名",
    region: "地区",
    dept: "部门",
    grade: "年级",
    language: "语言",
    obtained_credits: "积分",
  },
  articles: {
    aid: "AID",
    title: "标题",
    category: "分类",
    authors: "作者",
    language: "语言",
    video: "视频",
  },
  be_read: {
    aid: "AID",
    title: "标题",
    category: "分类",
    read_num: "阅读",
    comment_num: "评论",
    agree_num: "点赞",
    share_num: "分享",
  },
};
async function showRow(row) {
  let info = pretty(row);
  if (row.aid !== undefined) {
    const a = await api("article", { aid: row.aid });
    info = `<details open><summary>记录字段</summary>${info}</details><br>` + renderArticle(a);
  }
  $("modal").innerHTML = "<h2>记录详情</h2>" + info;
  $("dialog").showModal();
  $("dialog").scrollTop = 0;
}
$("dialog").onclose = () => {
  $("modal").innerHTML = "";
};
async function query(n) {
  notice();
  const seq = ++querySeq;
  const q = Object.fromEntries(new FormData($("search")));
  const r = await api("browse", { ...q, offset: n, size: 12 });
  if (seq !== querySeq) return;
  offset = n;
  const fields = columns[q.table];
  const cell = (x, k) => (k === "ts" ? timeText(x[k]) : esc(x[k]) || "—");
  $("grid").innerHTML =
    `<thead><tr>${Object.values(fields)
      .map((s) => `<th>${s}</th>`)
      .join("")}</tr></thead><tbody>` +
    (r.rows
      .map(
        (x, i) =>
          `<tr data-i="${i}" tabindex="0">${Object.keys(fields)
            .map((k) => `<td>${cell(x, k)}</td>`)
            .join("")}</tr>`,
      )
      .join("") || '<tr><td colspan="8" class="empty">没有匹配的记录</td></tr>') +
    "</tbody>";
  $("grid")
    .querySelectorAll("tr[data-i]")
    .forEach((el, i) => {
      el.onclick = () => showRow(r.rows[i]);
      el.onkeydown = (e) => {
        if (e.key === "Enter") el.click();
      };
    });
  $("prev").disabled = !n;
  $("next").disabled = !r.more;
  $("explain").textContent = `第 ${1 + n / 12} 页`;
}
$("search").onsubmit = (e) => {
  e.preventDefault();
  query(0);
};
$("search").elements.table.onchange = () => {
  filters();
  query(0);
};
$("clear").onclick = () => {
  filters();
  query(0);
};
$("prev").onclick = () => query(offset - 12);
$("next").onclick = () => query(offset + 12);
$("rebuild").onclick = async () => {
  if (!confirm("从当前阅读明细重建统计和榜单。期间其他查询会等待，是否继续？")) return;
  $("rebuild").disabled = true;
  $("rebuild").textContent = "正在重建…";
  try {
    let r = await api("rebuild", {}, true);
    await query(0);
    $("explain").textContent += "　重建完成 " + r.ms + " ms";
  } finally {
    $("rebuild").disabled = false;
    $("rebuild").textContent = "重建统计与榜单";
  }
};

const form = $("editor");
const specs = {
  users: [
    ["uid", "UID", "number"],
    ["name", "姓名", "text"],
    ["region", "地区", region],
    ["obtained_credits", "积分", "number", 0],
  ],
  articles: [
    ["aid", "AID", "number"],
    ["title", "标题", "text"],
    ["category", "分类", category],
    ["authors", "作者", "text", ""],
    ["abstract", "摘要", "text", ""],
  ],
  reads: [
    ["id", "阅读 ID", "text", ""],
    ["ts", "北京时间", "datetime-local", new Date(Date.now()+28800000).toISOString().slice(0,19)],
    ["uid", "UID", "number"],
    ["aid", "AID", "number"],
    ["duration", "阅读时长", "number", 60],
    ["agreed", "点赞", "bool"],
    ["commented", "评论", "bool"],
    ["shared", "分享", "bool"],
    ["detail", "评论内容", "text", ""],
  ],
};
function editor() {
  const t = form.elements.table.value,
    upd = form.elements.mode.value === "update";
  $("fields").innerHTML = specs[t]
    .map(([k, label, type, v], i) => {
      let el = type.includes("<")
        ? `<select name="${k}">${type}</select>`
        : type === "bool"
          ? `<select name="${k}"><option value="0">否</option><option value="1">是</option></select>`
          : `<input type="${type}" name="${k}" value="${esc(v)}" ${k === "ts" ? 'step="0.001"' : ""} ${type === "number" ? 'min="0"' : ""}
        ${k === "id" && !upd ? 'placeholder="留空自动生成"' : ""} ${v !== "" || (!i && upd) || k === "ts" ? "required" : ""}>`;
      return (
        `<label>${label}${el}</label>` +
        (!i && upd ? '<button type="button" class="secondary" id="lookup">读取原记录</button>' : "")
      );
    })
    .join("");
  $("submit").disabled = upd;
  if (upd) {
    const pk = specs[t][0][0];
    form.elements[pk].oninput = () => {
      $("submit").disabled = true;
    };
    $("lookup").onclick = async () => {
      const key = form.elements[pk].value;
      if (!key) throw new Error("请先填写编号");
      const r = await api("browse", { table: t, [pk]: key });
      if (
        form.elements.table.value !== t ||
        form.elements[pk].value !== key ||
        form.elements.mode.value !== "update"
      )
        return;
      if (!r.rows.length) throw new Error("未找到该编号");
      notice();
      for (const [k, , type] of specs[t]) {
        const v = r.rows[0][k];
        form.elements[k].value =
          k === "ts"
            ? new Date(Number(v) + 28800000).toISOString().slice(0, -1)
            : type === "bool"
              ? Number(v)
              : v;
      }
      $("submit").disabled = false;
    };
  }
}
form.elements.table.onchange = form.elements.mode.onchange = editor;
form.onsubmit = async (e) => {
  e.preventDefault();
  notice();
  const q = Object.fromEntries(new FormData(form));
  for (const [k, , type] of specs[q.table]) {
    if (type === "bool") q[k] = q[k] === "1";
    if (type === "number") q[k] = Number(q[k]);
    if (k === "ts") q.ts = Date.parse(q.ts + "+08:00");
  }
  $("submit").disabled = true;
  try {
    const r = await api("save", q, true);
    $("receipt").innerHTML =
      `<p>已保存</p>` +
      (r.moved ? `<p>同步更新 ${r.moved} 条阅读记录。</p>` : "") +
      pretty(r.record);
  } catch (err) {
    $("receipt").innerHTML = "<p>本次写入未确认，请先查询。</p>";
    throw err;
  } finally {
    $("submit").disabled = false;
  }
};

filters();
editor();
(async () => {
  const d = await api("dates");
  if (d.last) {
    $("day").value = d.last;
    await ranks();
  } else {
    $("list").textContent = "暂无阅读记录";
    $("feature").hidden = true;
  }
})();
