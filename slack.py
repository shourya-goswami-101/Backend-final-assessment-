"""Task 3: Slack backfill and Socket Mode streaming -> Parquet in MinIO -> ClickHouse."""
import hashlib, io, json, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
import pyarrow as pa, pyarrow.parquet as pq
from websockets.sync.client import connect
from . import core, views
from .core import State, create_table, env, load, log, put, request

BASE = env("SLACK_URL", f"{core.MOCK}/api")
BOT, APP = env("SLACK_BOT_TOKEN", "xoxb-demo"), env("SLACK_APP_TOKEN", "xapp-demo")
PAGE = int(env("SLACK_PAGE", "20"))
state = State()

TABLES = {
    "slack_messages": {"channel_id": "String", "ts": "String", "thread_ts": "String", "user_id": "String",
                       "text": "String", "subtype": "String", "files": "String", "reactions": "String",
                       "source": "String"},
    "slack_channels": {"id": "String", "name": "String"},
    "slack_users": {"id": "String", "name": "String", "real_name": "String"},
}

def setup():
    core.ensure_bucket()
    for t, cols in TABLES.items():
        create_table(t, cols, "channel_id, ts" if t == "slack_messages" else "id")

def api(method, token=BOT, **params):
    while True:
        body = request("POST", f"{BASE}/{method}", data=params,
                       headers={"Authorization": f"Bearer {token}"}).json()
        if body.get("ok"):
            return body
        if body.get("error") != "ratelimited":
            raise RuntimeError(f"Slack {method}: {body.get('error')}")
        time.sleep(1)

def paged(method, field, **params):
    cursor = ""
    while True:
        body = api(method, cursor=cursor, limit=PAGE, **params)
        yield from body[field]
        cursor = body.get("response_metadata", {}).get("next_cursor", "")
        if not cursor:
            return

def write(table, prefix, rows):
    """Deterministic key from content: replaying a batch overwrites and is deduplicated."""
    if not rows:
        return
    cols = TABLES[table]
    digest = hashlib.sha1(json.dumps(rows, sort_keys=True).encode()).hexdigest()[:20]
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema([(c, pa.string()) for c in cols])),
                   buf, compression="zstd")
    key = f"{prefix}/{digest}.parquet"
    put(key, buf.getvalue())
    load(table, cols, key, "Parquet", key)

def row(channel, m, source):
    inner = m.get("message") or m.get("previous_message") or m  # edits and deletions
    ts = m.get("deleted_ts") or inner.get("ts", "")
    return {"channel_id": channel, "ts": ts, "thread_ts": inner.get("thread_ts", ""),
            "user_id": inner.get("user", ""), "text": inner.get("text", ""),
            "subtype": m.get("subtype", ""), "files": json.dumps(inner.get("files", [])),
            "reactions": json.dumps(inner.get("reactions", [])), "source": source}

def store(mode, channel, rows):
    write("slack_messages", f"slack/{mode}/channel_id={channel}/processing_date={core.today()}", rows)

def directory():
    chans = [{"id": c["id"], "name": c["name"]} for c in paged("conversations.list", "channels")]
    users = [{"id": u["id"], "name": u["name"], "real_name": u.get("real_name", "")}
             for u in paged("users.list", "members")]
    write("slack_channels", "slack/dimensions/channels", chans)
    write("slack_users", "slack/dimensions/users", users)
    return chans

def backfill_channel(ch_id):
    key = f"slackbf:{ch_id}"
    cp = state.get(key) or {"cursor": "", "latest": f"{time.time():.6f}", "count": 0, "status": "InProgress"}
    def status(paused):
        state.set(key, {**cp, "status": "Paused" if paused else "InProgress"})
    while cp["status"] != "JobComplete":
        state.wait_if_paused("backfill", on_pause=status)
        # 'latest' is frozen at the first run so pages stay stable across restarts
        body = api("conversations.history", channel=ch_id, limit=PAGE, cursor=cp["cursor"], latest=cp["latest"])
        rows = []
        for m in body["messages"]:
            rows.append(row(ch_id, m, "historical"))
            if m.get("reply_count"):
                rows += [row(ch_id, r, "historical") for r in
                         paged("conversations.replies", "messages", channel=ch_id, ts=m["ts"])
                         if r["ts"] != m["ts"]]
        store("historical", ch_id, rows)
        cp["cursor"] = body.get("response_metadata", {}).get("next_cursor", "")
        cp["count"] += len(rows)
        cp["status"] = "InProgress" if cp["cursor"] else "JobComplete"
        state.set(key, cp)
        hwm = max([state.get(f"slackhwm:{ch_id}", "0")] + [r["ts"] for r in rows])
        state.set(f"slackhwm:{ch_id}", hwm)
        log("CHECKPOINT", f"Channel {ch_id} saved at ts={hwm} rows={cp['count']}")

def backfill():
    setup()
    chans = directory()
    with ThreadPoolExecutor(int(env("SLACK_WORKERS", "4"))) as pool:
        list(pool.map(backfill_channel, [c["id"] for c in chans]))
    views.build()
    log("SLACK", "backfill complete")
    return 0

def ingest_event(e):
    r = row(e["channel"], e, "realtime")
    store("realtime", e["channel"], [r])
    hwm = max(state.get(f"slackhwm:{e['channel']}", "0"), e.get("ts", "0"))
    state.set(f"slackhwm:{e['channel']}", hwm)
    log("CHECKPOINT", f"Channel {e['channel']} saved at ts={hwm} (realtime)")

def catch_up():
    """Recover top-level messages sent while the stream process was down."""
    for c in directory():
        hwm = state.get(f"slackhwm:{c['id']}")
        if hwm:
            rows = [row(c["id"], m, "realtime")
                    for m in paged("conversations.history", "messages", channel=c["id"], oldest=hwm)]
            store("realtime", c["id"], rows)
            if rows:
                state.set(f"slackhwm:{c['id']}", max(r["ts"] for r in rows))
                log("CATCHUP", f"{c['id']}: {len(rows)} messages")

def drain():
    """Process the durable inbox. Events keep arriving (and are kept) while paused."""
    while True:
        try:
            for k, event in state.items("inbox:").items():
                if state.paused("stream"):
                    break
                ingest_event(event)
                state.delete(f"inbox:{k}")
        except Exception as e:
            log("ERROR", f"drain: {e}")
            time.sleep(1)
        time.sleep(0.05)

def stream():
    setup()
    views.build()
    threading.Thread(target=drain, daemon=True).start()
    while True:
        try:
            url = api("apps.connections.open", token=APP)["url"]
            with connect(url) as ws:
                log("SLACK", "socket connected")
                if not state.paused("stream"):
                    catch_up()
                for raw in ws:
                    env_ = json.loads(raw)
                    if "envelope_id" not in env_:
                        if env_.get("type") == "disconnect":
                            break
                        continue
                    e = env_.get("payload", {}).get("event", {})
                    if e.get("type") == "message":
                        state.set(f"inbox:{env_['envelope_id']}", e)
                    ws.send(json.dumps({"envelope_id": env_["envelope_id"]}))  # ack after persisting
        except Exception as e:
            log("SLACK", f"reconnecting after {type(e).__name__}: {e}")
        time.sleep(1)

if __name__ == "__main__":
    sys.exit(stream() if sys.argv[1:] == ["stream"] else backfill())
