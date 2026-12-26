"""Fixed templates. Relations, identifiers and operators never come from the caller."""

from time import perf_counter

from cluster import NODES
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


def estimate(q, params, k, nodes, category):
    """Pure planning: use the runtime snapshot, with no network round trips."""
    stats = q.catalog
    alternative = "semi" if category else "late"
    if stats is None:
        q.event["plan"]["stats"] = "unavailable"
        return alternative

    n, w = stats.cardinality(params), stats.read_width
    full = stats.articles["all"]
    articles = stats.articles.get(category or "all", Articles())
    a, aw = articles.rows, articles.width
    ratio = a / max(1, full.rows)
    selected = min(k, n * ratio)
    skip, size = q.page
    page = min(size, max(0, selected - skip))
    keys = min(a, page, stats.aids.distinct)
    if params.get("aid") not in ("", None):
        keys = min(keys, 1)
    cost = q.cfg.delay
    hong_kong = cost(k * (w + aw)) if 2 in nodes else 0

    def scans(beijing):
        return max(beijing, hong_kong) if q.cfg.intra else beijing + hong_kong

    direct = cost(articles.catalog_bytes) + scans(cost((n if category else min(n, k)) * w))
    # The semi-join ships a JSON list of key objects and returns their integer
    # ids as parameters. Only the visible page needs full article metadata.
    if category:
        key_objects = articles.ids_bytes + a * len(b'{"aid":}')
        other = cost(key_objects) + scans(cost(articles.ids_bytes + selected * w))
    else:
        # PG1 has local science articles. Only missing titles need a round trip.
        remote_fraction = stats.articles.get("technology", Articles()).rows / max(1, full.rows)
        keys *= remote_fraction
        other = scans(cost(selected * (w + aw)))
    if keys > 0:
        other += cost(keys * (aw + articles.ids_bytes / max(1, a)))
    costs = {"direct": direct, alternative: other}
    q.event["plan"].update(
        stats="local",
        estimated_ms={key: round(value * 1000, 4) for key, value in costs.items()},
        read_rows=round(n, 3),
        read_width=round(w, 2),
        article_rows=a,
        article_width=round(aw, 2),
        distinct_keys=round(keys, 3),
        selectivity=ratio,
    )
    return min(costs, key=costs.get)


def browse(c, params):
    q = c if isinstance(c, Query) else Query(c)
    start = perf_counter()
    table = params["table"]
    size = min(100, max(1, num(params.get("size", 12))))
    skip = num(params.get("offset", 0))
    k = skip + size + 1
    q.page = (skip, size)
    baseline = q.cfg.strategy == "baseline"
    dests = NODES
    cond, args = [], []
    cat = params.get("category")
    region = params.get("region")
    if cat and cat not in ("science", "technology"):
        raise ValueError("无效的文章分类")
    if table in ("users", "reads") and region:
        i = region_node(region)
        if not baseline:
            dests = (i,)
        cond.append("u.region=%s")
        args.append(REGION[i])

    def add(key, clause, convert=str):
        if params.get(key) not in ("", None):
            cond.append(clause)
            args.append(convert(params[key]))

    mode = "local"
    if table == "users":
        base, order = "SELECT u.* FROM users u", "uid"
        add("uid", "uid=%s", num)
        add("name", "name ILIKE %s", lambda x: "%" + x + "%")
        add("dept", "dept=%s")
    elif table in ("articles", "be_read"):
        dests = (1,) if not baseline and cat == "science" else (2,)
        if table == "articles":
            base = "SELECT a.* FROM articles a"
        else:
            base = "SELECT b.*,a.title,a.category FROM articles a JOIN be_read b USING(aid)"
        order = "a.aid"
        add("aid", "a.aid=%s", num)
        add("category", "a.category=%s")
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
        filters = [cat] if cat else []
        catalog_sql = "SELECT aid,title,category FROM articles" + (
            " WHERE category=%s" if cat else ""
        )
        if baseline:
            mode = "direct"
        elif 1 in dests and cat != "science":
            mode = "semi" if cat else "late"
            if q.cfg.strategy == "cbo":
                mode = estimate(q, params, k, dests, cat)
    else:
        raise ValueError("表名错误")
    q.event["plan"].update(
        strategy=q.cfg.strategy,
        nodes=dests,
        join=mode,
        limit_nodes=[
            i for i in dests if not baseline and not (mode == "direct" and cat and i == 1)
        ],
    )
    q.event["planning_ms"] = ms(start)
    catalog, keys = None, None
    if mode == "direct":
        catalog = {x["aid"]: x for x in q.select(2, catalog_sql, filters, tag="catalog")}
    elif mode == "semi":
        keys = [
            x["aid"]
            for x in q.select(2, "SELECT aid FROM articles WHERE category=%s", filters, tag="keys")
        ]

    def scan(i):
        sql, clauses, values = base, cond.copy(), args.copy()
        direct = mode == "direct" and (baseline or i == 1)
        if table == "reads" and not direct:
            if i == 1 and mode == "semi":
                clauses.append("r.aid=ANY(%s)")
                values.append(keys)
            else:
                join = "LEFT JOIN" if i == 1 and mode == "late" else "JOIN"
                sql = f"""SELECT r.*,u.name,u.region,a.title,a.category FROM reads r
                          JOIN users u ON r.uid=u.uid {join} articles a ON r.aid=a.aid"""
                if cat:
                    clauses.append("a.category=%s")
                    values.append(cat)
        sql += where(clauses) + " ORDER BY " + order
        if baseline or (direct and cat):
            return q.select(i, sql, values, cut=k, catalog=catalog, tag="scan")
        return q.select(
            i, sql + " LIMIT %s", values + [k], catalog=catalog if direct else None, tag="scan"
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
    missing = {r["aid"] for r in rows if table == "reads" and r.get("title") is None}
    q.event["merge_ms"] = ms(t)
    if missing:
        remote = {
            x["aid"]: x
            for x in q.select(
                2,
                "SELECT aid,title,category FROM articles WHERE aid=ANY(%s)",
                (sorted(missing),),
                tag="complete",
            )
        }
        for row in rows:
            if row.get("title") is None:
                if row["aid"] not in remote:
                    raise RuntimeError("缺少关联文章")
                row.update(remote[row["aid"]])
    return {"rows": rows, "more": len(page) > size, "nodes": dests, "remote": len(missing)}
