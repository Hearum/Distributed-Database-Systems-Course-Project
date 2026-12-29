"""Coordinator-local statistics for the two logical read shards."""

from dataclasses import dataclass

from psycopg import sql

from cluster import REGIONS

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


def frequencies(db, column, total, region):
    # Keep bounded statistics even when every read has a different key.
    rows = db.execute(
        sql.SQL("""SELECT {key} AS key, count(*) AS n, count(*) OVER () AS ndv
                   FROM reads r JOIN users u USING(uid) WHERE u.region=%s GROUP BY {key} ORDER BY n DESC, {key} LIMIT %s""").format(
            key=sql.Identifier(column)
        ),
        (region, HOT_KEYS),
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
class ReadStats:
    reads: int
    read_width: float
    users: Frequencies
    aids: Frequencies
    first: int
    bucket_ms: int
    histogram: tuple[int, ...]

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
    def collect(cls, db, region):
        bounds = db.execute(
            "SELECT count(*) AS n, min(r.ts) AS lo, max(r.ts) AS hi FROM reads r JOIN users u USING(uid) WHERE region=%s",
            (region,),
        ).fetchone()
        total = bounds["n"]
        first = bounds["lo"] or 0
        width = ((bounds["hi"] or 0) - first) // BUCKETS + 1
        buckets = [0] * BUCKETS
        for r in db.execute(
            """SELECT (r.ts - %s::bigint) / %s::bigint AS bucket, count(*) AS n
               FROM reads r JOIN users u USING(uid) WHERE region=%s GROUP BY 1""",
            (first, width, region),
        ):
            buckets[r["bucket"]] = r["n"]
        # Same projection as the agent's read stream, including JSON keys.
        # Sample physical rows independently of timestamps and business ids.
        row = db.execute(
            """SELECT avg(octet_length(row_to_json(s)::text)+1) AS bytes
               FROM (SELECT r.*, u.name, u.region
                     FROM reads AS r TABLESAMPLE BERNOULLI (%s) REPEATABLE (1)
                     JOIN users u USING(uid) WHERE u.region=%s) AS s""",
            (min(100.0, 100.0 * 2048 / max(1, total)), region),
        ).fetchone()
        return cls(
            total,
            float(row["bytes"] or 0),
            frequencies(db, "uid", total, region),
            frequencies(db, "aid", total, region),
            first,
            width,
            tuple(buckets),
        )


@dataclass(frozen=True)
class Catalog:
    regions: dict[str, ReadStats]
    articles: dict[str, Articles]

    @classmethod
    def collect(cls, cluster):
        articles = {}
        for i, cats in cluster.article_groups().items():
            for r in cluster[i].execute(
                """SELECT category, count(*) AS n,
                    sum(octet_length(row_to_json(a)::text)+1) AS bytes,
                    sum(octet_length(aid::text)+1) AS ids
                    FROM (SELECT aid,title,category FROM articles WHERE category=ANY(%s)) a GROUP BY category""",
                (cats,),
            ):
                articles[r["category"]] = Articles(r["n"], r["bytes"], r["ids"])
        articles["all"] = Articles(
            sum(a.rows for a in articles.values()),
            sum(a.catalog_bytes for a in articles.values()),
            sum(a.ids_bytes for a in articles.values()),
        )
        regions = {r: ReadStats.collect(cluster[cluster.shards[r]], r) for r in REGIONS}
        return cls(regions, articles)
