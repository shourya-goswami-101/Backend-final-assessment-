"""Shared plumbing: config, retry, MinIO, ClickHouse, durable checkpoints."""
import json, os, random, sqlite3, time
from datetime import datetime, timezone
import boto3, requests

env = os.environ.get
MOCK = env("MOCK_URL", "http://127.0.0.1:8100")
S3_URL = env("S3_URL", "http://127.0.0.1:9000")
CH_S3_URL = env("CH_S3_URL", S3_URL)  # MinIO as seen from ClickHouse
KEY, SECRET = env("S3_KEY", "minioadmin"), env("S3_SECRET", "minioadmin")
BUCKET = env("BUCKET", "lake")
CH_URL = env("CH_URL", "http://127.0.0.1:8123")
CH_AUTH = (env("CH_USER", "default"), env("CH_PASSWORD", ""))
STATE_DIR = env("STATE_DIR", "state")
ORG = env("ORG_ID", "org_demo")

def log(tag, msg):
    print(f"{datetime.now(timezone.utc):%H:%M:%S} [{tag}] {msg}", flush=True)

def today():
    return f"{datetime.now(timezone.utc):%Y-%m-%d}"

def request(method, url, tries=8, **kw):
    """HTTP with exponential backoff for rate limits, 5xx and network drops."""
    kw.setdefault("timeout", 60)
    for i in range(tries):
        wait = min(0.2 * 2 ** i, 20) + random.random() * 0.1
        try:
            r = requests.request(method, url, **kw)
            limited = r.status_code == 429 or (r.status_code == 403 and "REQUEST_LIMIT_EXCEEDED" in r.text)
            if not (limited or r.status_code >= 500):
                r.raise_for_status()
                return r
            wait = max(wait, float(r.headers.get("Retry-After", 0)))
            why = f"HTTP {r.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            why = type(e).__name__
        if i < tries - 1:
            log("RETRY", f"{why} on {url.split('?')[0]}; attempt {i+1}, sleeping {wait:.2f}s")
            time.sleep(wait)
    raise RuntimeError(f"gave up after {tries} tries ({why}): {url}")

def s3():
    return boto3.session.Session().client("s3", endpoint_url=S3_URL, aws_access_key_id=KEY,
                                          aws_secret_access_key=SECRET, region_name="us-east-1")

def ensure_bucket():
    c = s3()
    try:
        c.head_bucket(Bucket=BUCKET)
    except Exception:
        try:
            c.create_bucket(Bucket=BUCKET)
        except c.exceptions.BucketAlreadyOwnedByYou:
            pass

def put(key, body):
    s3().put_object(Bucket=BUCKET, Key=key, Body=body)

def keys(prefix):
    pages = s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    return [o["Key"] for p in pages for o in p.get("Contents", [])]

def lit(v):
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"

def s3_fn(key, fmt, structure=None):
    args = [f"{CH_S3_URL}/{BUCKET}/{key}", KEY, SECRET, fmt] + ([structure] if structure else [])
    return f"s3({', '.join(map(lit, args))})"

def ch(sql, **settings):
    r = requests.post(CH_URL, params=settings, data=sql.encode(), auth=CH_AUTH, timeout=120)
    if r.status_code != 200:
        raise RuntimeError(f"ClickHouse: {r.text[:600]}")
    return r.text

def ch_rows(sql):
    return json.loads(ch(sql + " FORMAT JSON", output_format_json_quote_64bit_integers=0))["data"]

def create_table(name, columns, order, partition=None, version=None):
    """ReplacingMergeTree collapses re-reads; the dedup window drops replayed inserts."""
    cols = ", ".join(f"`{k}` {v}" for k, v in columns.items())
    ch(f"CREATE TABLE IF NOT EXISTS {name} ({cols}) ENGINE = ReplacingMergeTree({version or ''}) "
       + (f"PARTITION BY {partition} " if partition else "")
       + f"ORDER BY ({order}) SETTINGS non_replicated_deduplication_window = 10000")

def load(table, columns, key, fmt, token, extra=None, where=None):
    """Insert one MinIO object into ClickHouse exactly once (token = idempotency key)."""
    extra = extra or {}
    structure = ", ".join(f"{k} {v}" for k, v in columns.items() if k not in extra)
    names = [k for k in columns if k not in extra] + list(extra)
    select = [f"`{k}`" for k in columns if k not in extra] + [lit(v) for v in extra.values()]
    ch(f"INSERT INTO {table} ({', '.join(f'`{n}`' for n in names)}) SELECT {', '.join(select)} "
       f"FROM {s3_fn(key, fmt, structure)}" + (f" WHERE {where}" if where else ""),
       insert_deduplication_token=token, insert_deduplicate=1, date_time_input_format="best_effort",
       input_format_parquet_allow_missing_columns=1)

class State:
    """SQLite (WAL): every write is atomic, so kill -9 cannot corrupt a checkpoint."""
    def __init__(self):
        os.makedirs(STATE_DIR, exist_ok=True)
        with self._db() as d:
            d.execute("PRAGMA journal_mode=WAL")
            d.execute("CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)")

    def _db(self):
        return sqlite3.connect(f"{STATE_DIR}/state.db", timeout=30)

    def get(self, k, default=None):
        with self._db() as d:
            row = d.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return json.loads(row[0]) if row else default

    def set(self, k, v):
        with self._db() as d:
            d.execute("INSERT INTO kv VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, json.dumps(v)))

    def delete(self, k):
        with self._db() as d:
            d.execute("DELETE FROM kv WHERE k=?", (k,))

    def items(self, prefix):
        with self._db() as d:
            rows = d.execute("SELECT k,v FROM kv WHERE k LIKE ? ORDER BY k", (prefix + "%",)).fetchall()
        return {k[len(prefix):]: json.loads(v) for k, v in rows}

    def paused(self, *names):
        return any(self.get(f"pause:{n}", False) for n in names)

    def wait_if_paused(self, *names, on_pause=None):
        if self.paused(*names):
            log("PAUSE", f"{names[-1]} paused at checkpoint")
            if on_pause: on_pause(True)
            while self.paused(*names):
                time.sleep(0.3)
            if on_pause: on_pause(False)
            log("RESUME", f"{names[-1]} resumed")
