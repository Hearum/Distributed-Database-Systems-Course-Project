CREATE SCHEMA IF NOT EXISTS readlab;
SET search_path TO readlab;
CREATE TABLE IF NOT EXISTS users (
    uid integer PRIMARY KEY, id text UNIQUE NOT NULL, ts bigint NOT NULL,
    name text NOT NULL, gender text, email text, phone text, dept text, grade text,
    language text, region text NOT NULL CHECK(region IN ('Beijing','HongKong')), role text,
    prefer_tags text, obtained_credits integer NOT NULL CHECK(obtained_credits >= 0)
);
CREATE TABLE IF NOT EXISTS articles (
    aid integer PRIMARY KEY, id text UNIQUE NOT NULL, ts bigint NOT NULL,
    title text NOT NULL, category text NOT NULL CHECK(category IN ('science','technology')),
    abstract text, article_tags text, authors text, language text, body_file text,
    image text, video text
);
CREATE TABLE IF NOT EXISTS reads (
    id text PRIMARY KEY, ts bigint NOT NULL, uid integer NOT NULL REFERENCES users,
    aid integer NOT NULL, duration integer NOT NULL CHECK(duration>=0),
    agreed boolean NOT NULL, commented boolean NOT NULL, shared boolean NOT NULL, detail text
);
CREATE TABLE IF NOT EXISTS be_read (
    aid integer PRIMARY KEY REFERENCES articles ON DELETE CASCADE, id text UNIQUE NOT NULL,
    ts bigint NOT NULL, read_num bigint NOT NULL, read_uids integer[] NOT NULL,
    comment_num bigint NOT NULL, comment_uids integer[] NOT NULL,
    agree_num bigint NOT NULL, agree_uids integer[] NOT NULL,
    share_num bigint NOT NULL, share_uids integer[] NOT NULL,
    CHECK(read_num = cardinality(read_uids) AND comment_num = cardinality(comment_uids)
       AND agree_num = cardinality(agree_uids) AND share_num = cardinality(share_uids))
);
