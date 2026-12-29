CREATE TABLE IF NOT EXISTS popular_rank (
    id text PRIMARY KEY, ts bigint NOT NULL, grain text NOT NULL CHECK(grain IN ('daily','weekly','monthly')),
    period date NOT NULL, article_aids integer[] NOT NULL, hits bigint[] NOT NULL,
    UNIQUE(grain,period),
    CHECK(cardinality(hits) = cardinality(article_aids) AND cardinality(hits) BETWEEN 1 AND 5)
);
