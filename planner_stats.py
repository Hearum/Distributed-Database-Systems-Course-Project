"""Coordinator-local statistics for the alternative Beijing read plans."""

from dataclasses import dataclass, field

from psycopg import sql

BUCKETS = 128
HOT_KEYS = 256
REFRESH_AFTER = 100


@dataclass(frozen=True)
class Frequencies:
    distinct: int
    hot: dict[int, int]
    other_mean: float

    def count(self, value):
        return self.hot.get(int(value), self.other_mean)


def frequencies(db, column, total):
    # Keep bounded statistics even when every read has a different key.
    rows = db.execute(
        sql.SQL("""SELECT {key} AS key, count(*) AS n, count(*) OVER () AS ndv
                   FROM reads GROUP BY {key} ORDER BY n DESC, {key} LIMIT %s""").format(
            key=sql.Identifier(column)
        ),
        (HOT_KEYS,),
    ).fetchall()
    hot = {r["key"]: r["n"] for r in rows}
    distinct = rows[0]["ndv"] if rows else 0
    average = (total - sum(hot.values())) / max(1, distinct - len(hot))
    return Frequencies(distinct, hot, average)


@dataclass(frozen=True)
class Articles:
    rows: int = 0
    catalog_bytes: int = 0
    ids_bytes: int = 0

    @property
    def width(self):
        return self.catalog_bytes / max(1, self.rows)


@dataclass(frozen=True)
class Catalog:
    reads: int
    read_width: float
    users: Frequencies
    aids: Frequencies
    first: int
    bucket_ms: int
    histogram: tuple[int, ...]
    articles: dict[str, Articles] = field(repr=False)

    def before(self, ts):
        """Estimate count(ts < bound) by interpolating inside one time bucket."""
        index, rest = divmod(max(0, int(ts) - self.first), self.bucket_ms)
        if index >= len(self.histogram):
            return self.reads
        return sum(self.histogram[:index]) + self.histogram[index] * rest / self.bucket_ms

    def cardinality(self, params):
        def present(key):
            return params.get(key) not in ("", None)

        start = self.before(params["since"]) if present("since") else 0
        end = self.before(params["until"]) if present("until") else self.reads
        count = max(0, end - start)
        # Combine predicates under an independence assumption. An id is unique.
        for key, dist in (("uid", self.users), ("aid", self.aids)):
            if present(key):
                count *= dist.count(params[key]) / max(1, self.reads)
        return min(count, 1) if present("id") else count

    @classmethod
    def collect(cls, cluster):
        # PG1 is the only read shard lacking some articles. PG2 owns the
        # authoritative catalog. Send aggregates, never the raw read history.
        db = cluster[1]
        bounds = db.execute(
            "SELECT count(*) AS n, min(ts) AS lo, max(ts) AS hi FROM reads"
        ).fetchone()
        total = bounds["n"]
        first = bounds["lo"] or 0
        width = ((bounds["hi"] or 0) - first) // BUCKETS + 1
        buckets = [0] * BUCKETS
        for r in db.execute(
            """SELECT (ts - %s::bigint) / %s::bigint AS bucket, count(*) AS n
               FROM reads GROUP BY 1""",
            (first, width),
        ):
            buckets[r["bucket"]] = r["n"]
        # Same projection as the agent's read stream, including JSON keys.
        # Sample physical rows independently of timestamps and business ids.
        row = db.execute(
            """SELECT avg(octet_length(row_to_json(s)::text)+1) AS bytes
               FROM (SELECT r.*, u.name, u.region
                     FROM reads AS r TABLESAMPLE BERNOULLI (%s) REPEATABLE (1)
                     JOIN users u USING(uid)) AS s""",
            (min(100.0, 100.0 * 2048 / max(1, total)),),
        ).fetchone()
        articles = {}
        for r in cluster[2].execute(
            """SELECT category, count(*) AS n,
                      sum(octet_length(row_to_json(a)::text)+1) AS bytes,
                      sum(octet_length(aid::text)+1) AS ids
               FROM (SELECT aid,title,category FROM articles) a GROUP BY category"""
        ):
            articles[r["category"]] = Articles(r["n"], r["bytes"], r["ids"])
        articles["all"] = Articles(
            sum(a.rows for a in articles.values()),
            sum(a.catalog_bytes for a in articles.values()),
            sum(a.ids_bytes for a in articles.values()),
        )
        return cls(
            total,
            float(row["bytes"] or 0),
            frequencies(db, "uid", total),
            frequencies(db, "aid", total),
            first,
            width,
            tuple(buckets),
            articles,
        )
