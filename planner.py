"""Fixed templates. Relations, identifiers and operators never come from the caller."""

from itertools import product
from time import perf_counter

from cluster import CATEGORIES, REGIONS
from engine import REGION, region_node
from planner_stats import Articles
from runtime import Query, ms


def num(x):
    if type(x) is not int and not (isinstance(x, str) and x.isascii() and x.isdecimal()):
        raise ValueError("编号须为非负整数")
    v = int(x)
    if not 0 <= v <= 2147483647:
        raise ValueError("编号或数值超出非负整数范围")
    return v


def where(conditions):
    return " WHERE " + " AND ".join(conditions) if conditions else ""


def estimate(q, params, k, regions, categories, rules):
    """Compare complete plans. Shared directory calls occur once per stage."""
    stats = q.catalog
    if stats is None:
        q.event["plan"]["stats"] = "unavailable"
        return rules
    c = q.cluster
    article = stats.articles.get(params.get("category") or "all", Articles())
    ratio = article.rows / max(1, stats.articles["all"].rows)
    branches = {}
    for i in rules:
        parts = [stats.regions[r] for r in regions if c.shards[r] == i]
        counts = [p.cardinality(params) for p in parts]
        n = sum(counts)
        width = sum(x * p.read_width for x, p in zip(counts, parts)) / max(1, n)
        branches[i] = (n, width, sum(p.aids.distinct for p in parts))
    costs, plans, estimates = {}, {}, {}
    remote = [i for i, m in rules.items() if m != "local"]
    for choices in product(*[("direct", rules[i]) for i in remote]):
        modes = {**rules, **dict(zip(remote, choices))}
        label = choices[0] if len(set(choices)) == 1 else "+".join(choices)
        plans[label] = modes
        phases = [{}, {}, {}]

        def charge(phase, i, size, phases=phases):
            phases[phase][i] = phases[phase].get(i, 0) + size

        if "direct" in choices or "semi" in choices:
            for i, cats in c.article_groups(categories).items():
                for cat in cats:
                    a = stats.articles.get(cat, Articles())
                    charge(
                        0, i, a.catalog_bytes if "direct" in choices else a.ids_bytes + a.rows * 8
                    )
        missing = {}
        for i, mode in modes.items():
            n, w, distinct = branches[i]
            rows = min(k, n * ratio)
            if mode == "direct":
                charge(1, i, (n if len(categories) == 1 else min(n, k)) * w)
            elif mode == "semi":
                charge(1, i, article.ids_bytes + rows * w)
            else:
                charge(1, i, rows * (w + article.width))
            if mode in ("semi", "late") and "direct" not in choices:
                skip, size = q.page
                keys = min(
                    distinct,
                    article.rows,
                    size,
                    max(0, n * ratio - skip) if len(modes) == 1 else rows,
                )
                if params.get("aid") not in (None, ""):
                    keys = min(keys, 1)
                for cat in categories:
                    if i not in c.replicas(cat):
                        missing[cat] = missing.get(cat, 0) + keys * stats.articles.get(
                            cat, Articles()
                        ).rows / max(1, article.rows)
        for i, cats in c.article_groups(missing).items():
            for cat in cats:
                a = stats.articles.get(cat, Articles())
                count = min(missing[cat], a.rows, q.page[1])
                if count:
                    charge(2, i, count * (a.width + a.ids_bytes / max(1, a.rows)))
        total = 0
        calls = []
        for stage, phase in enumerate(phases):
            times = []
            for i, size in phase.items():
                site = c.site(i)
                delay = q.cfg.delay(size, site) * 1000
                times.append(delay)
                calls.append(
                    dict(
                        stage=stage,
                        node=i,
                        bytes=round(size),
                        ms=round(delay, 4),
                        **q.cfg.network(site),
                    )
                )
            total += max(times, default=0) if q.cfg.intra else sum(times)
        costs[label] = round(total, 4)
        estimates[label] = calls
    winner = min(costs, key=costs.get)
    q.event["plan"].update(
        stats="local",
        estimated_ms=costs,
        candidates=estimates,
        estimated_rows={i: round(b[0], 3) for i, b in branches.items()},
        choice=winner,
    )
    return plans[winner]


def browse(c, params):
    q = c if isinstance(c, Query) else Query(c)
    c = q.cluster
    start = perf_counter()
    table = params["table"]
    size = min(100, max(1, num(params.get("size", 12))))
    skip = num(params.get("offset", 0))
    k = skip + size + 1
    q.page = (skip, size)
    baseline = q.cfg.strategy == "baseline"
    cond, args = [], []
    cat = params.get("category")
    if cat and cat not in CATEGORIES:
        raise ValueError("无效的文章分类")
    categories = (cat,) if cat else CATEGORIES
    regions = REGIONS
    if table in ("users", "reads") and params.get("region"):
        region = REGION[region_node(params["region"])]
        cond.append("u.region=%s")
        args.append(region)
        if not baseline:
            regions = (region,)
    dests = tuple(dict.fromkeys(c.shards[r] for r in regions))
    groups = {}

    def add(key, clause, convert=str):
        if params.get(key) not in ("", None):
            cond.append(clause)
            args.append(convert(params[key]))

    if table == "users":
        base, order = "SELECT u.* FROM users u", "uid"
        add("uid", "uid=%s", num)
        add("name", "name ILIKE %s", lambda x: "%" + x + "%")
        add("dept", "dept=%s")
    elif table in ("articles", "be_read"):
        groups = c.article_groups(categories)
        dests = tuple(groups)
        if table == "articles":
            base = "SELECT a.* FROM articles a"
        else:
            base = "SELECT b.*,a.title,a.category FROM articles a JOIN be_read b USING(aid)"
        order = "a.aid"
        add("aid", "a.aid=%s", num)
        add("title", "a.title ILIKE %s", lambda x: "%" + x + "%")
        if params.get("video"):
            cond.append("a.video<>''")
    elif table == "reads":
        base = "SELECT r.*,u.name,u.region FROM reads r JOIN users u ON r.uid=u.uid"
        order = 'r.ts DESC,r.id COLLATE "C"'
        add("id", "r.id=%s")
        add("uid", "r.uid=%s", num)
        add("aid", "r.aid=%s", num)
        add("since", "r.ts>=%s", int)
        add("until", "r.ts<%s", int)
    else:
        raise ValueError("表名错误")

    modes = dict.fromkeys(dests, "local")
    if table == "reads":
        for i in dests:
            if baseline:
                modes[i] = "direct"
            elif any(i not in c.replicas(a) for a in categories):
                modes[i] = "semi" if cat else "late"
        if q.cfg.strategy == "cbo" and set(modes.values()) != {"local"}:
            modes = estimate(q, params, k, regions, categories, modes)
    limited = [i for i in dests if not baseline and not (cat and modes[i] == "direct")]
    joins = list(dict.fromkeys(m for m in modes.values() if m != "local"))
    q.event["plan"].update(
        strategy=q.cfg.strategy,
        nodes=dests,
        join="+".join(joins) or "local",
        limit_nodes=limited,
        branches=modes,
        version=c.state["version"],
        fragments={
            i: [r for r in regions if c.shards[r] == i]
            if table in ("reads", "users")
            else groups[i]
            for i in dests
        },
        filters=cond,
    )
    q.event["planning_ms"] = ms(start)

    def fetch(mapping, tag, ids=None):
        def call(i):
            cols = "aid" if tag == "keys" else "aid,title,category"
            sql = f"SELECT {cols} FROM articles WHERE category=ANY(%s)"
            values = [mapping[i]]
            if ids is not None:
                sql += " AND aid=ANY(%s)"
                values.append(ids)
            return q.select(i, sql, values, tag=tag)

        return {r["aid"]: r for part in q.parallel(mapping, call).values() for r in part}

    catalog = {}
    if "direct" in joins or "semi" in joins:
        groups = c.article_groups(categories)
        catalog = fetch(groups, "catalog" if "direct" in joins else "keys")

    def scan(i):
        sql, clauses, values = base, cond.copy(), args.copy()
        mode = modes[i]
        if table in ("articles", "be_read"):
            clauses.append("a.category=ANY(%s)")
            values.append(groups[i])
        if table == "reads":
            if mode == "semi":
                clauses.append("r.aid=ANY(%s)")
                values.append(list(catalog))
            elif mode in ("local", "late") and any(i in c.replicas(a) for a in categories):
                join = "LEFT JOIN" if mode == "late" else "JOIN"
                sql = f"""SELECT r.*,u.name,u.region,a.title,a.category FROM reads r
                      JOIN users u ON r.uid=u.uid {join} articles a ON r.aid=a.aid"""
                if cat:
                    clauses.append("a.category=%s")
                    values.append(cat)
        sql += where(clauses) + " ORDER BY " + order
        if i in limited:
            sql += " LIMIT %s"
            values.append(k)
        return q.select(
            i,
            sql,
            values,
            cut=None if i in limited else k,
            catalog=catalog if mode == "direct" else None,
            tag="scan",
        )

    parts = q.parallel(dests, scan)
    t = perf_counter()
    data = [dict(row, source=i) for i, part in parts.items() for row in part]

    def sort_key(row):
        if table == "reads":
            return -row["ts"], row["id"]
        return row["uid" if table == "users" else "aid"]

    page = sorted(data, key=sort_key)[skip:k]
    rows = page[:size]
    missing = [r for r in rows if table == "reads" and r.get("title") is None]
    ids = sorted({r["aid"] for r in missing})
    q.event["merge_ms"] = ms(t)
    if missing:
        needed = [a for a in categories if any(r["source"] not in c.replicas(a) for r in missing)]
        remote = catalog if "direct" in joins else fetch(c.article_groups(needed), "complete", ids)
        for row in missing:
            if row["aid"] not in remote:
                raise RuntimeError("缺少关联文章")
            row.update(remote[row["aid"]])
    return {"rows": rows, "more": len(page) > size, "nodes": dests, "remote": len(ids)}
