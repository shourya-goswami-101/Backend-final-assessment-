"""Local stand-in for Salesforce Bulk v2, HubSpot CRM v3 and Slack Web API + Socket Mode."""
import asyncio, csv, io, itertools, json, os, time, uuid
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response
from ingest.schema import HUBSPOT, SALESFORCE

app = FastAPI()
ROWS = int(os.environ.get("MOCK_ROWS", "2000"))
DELAY = float(os.environ.get("MOCK_DELAY", "0.1"))
EVERY = int(os.environ.get("MOCK_429_EVERY", "17"))  # every Nth data call is rate limited
calls, jobs, sockets, unacked = itertools.count(1), {}, set(), {}

@app.middleware("http")
async def throttle(request: Request, call_next):
    p = request.url.path
    if p.startswith(("/services/data", "/crm", "/api")):
        await asyncio.sleep(DELAY)
        if EVERY and next(calls) % EVERY == 0:
            return JSONResponse({"errorCode": "REQUEST_LIMIT_EXCEEDED"}, 429, {"Retry-After": "0.2"})
    return await call_next(request)

# ---- Salesforce
def sf_value(obj, field, kind, i):
    if field == "Id": return f"{obj[:3].upper()}{i:012d}"
    if field == "Website": return f"company{i}.example"
    if field.endswith("Id"): return f"{field[:3].upper()}{i % 500:012d}"
    return {"double": round(1000 + i * 7.5, 2), "boolean": "true" if i % 2 else "false",
            "date": f"2026-{i % 12 + 1:02d}-15", "datetime": "2026-06-01T10:00:00.000+0000"}.get(kind, f"{field} {i}")

@app.post("/services/oauth2/token")
def oauth():
    return {"access_token": "mock-token", "token_type": "Bearer"}

@app.get("/services/data/{v}/sobjects/{obj}/describe")
def describe(obj: str):
    return {"fields": [{"name": n, "type": t} for n, t in SALESFORCE[obj].items()]}

@app.post("/services/data/{v}/jobs/query")
async def create_job(request: Request):
    soql = (await request.json())["query"]
    obj = soql.split(" FROM ")[1].strip()
    jid = f"750-{obj}-{uuid.uuid4().hex[:8]}"  # object name in the id survives mock restarts
    return {"id": jid, "state": "UploadComplete"}

@app.get("/services/data/{v}/jobs/query/{jid}")
def job_status(jid: str):
    jobs[jid] = jobs.get(jid, 0) + 1
    return {"id": jid, "state": "JobComplete" if jobs[jid] > 1 else "InProgress"}

@app.get("/services/data/{v}/jobs/query/{jid}/results")
def results(jid: str, maxRecords: int = 1000, locator: int = 0):
    obj = jid.split("-")[1]
    total = ROWS * 5 if obj == "Account" else ROWS
    end = min(total, locator + maxRecords)
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(SALESFORCE[obj])
    w.writerows([[sf_value(obj, f, t, i) for f, t in SALESFORCE[obj].items()] for i in range(locator, end)])
    return Response(out.getvalue(), media_type="text/csv", headers={
        "Sforce-Locator": "null" if end >= total else str(end), "Sforce-NumberOfRecords": str(end - locator)})

# ---- HubSpot
def hs_record(path, columns, i):
    props = {}
    for name, kind in columns.items():
        if name in ("id", "updated_at"): continue
        props[name] = {"domain": f"company{i}.example", "dealstage": str(i % 5), "email": f"u{i}@example.com"}.get(
            name, str(100 + i) if "Float" in kind else f"{name} {i}")
    rec = {"id": str(i), "properties": props, "updatedAt": f"2026-12-01T00:{i//60%60:02d}:{i%60:02d}Z"}
    if path == "objects/deals":
        rec["associations"] = {"companies": {"results": [{"id": str(i % 300)}]}}
    return rec

@app.get("/crm/v3/{path:path}")
def hubspot(path: str, limit: int = 100, after: int = 0):
    columns = next(c for p, c in HUBSPOT.values() if p == path)
    total = {"pipelines/deals": 5, "owners": 25}.get(path, 1000)
    end = min(total, after + limit)
    body = {"results": [hs_record(path, columns, i) for i in range(after, end)]}
    if path == "pipelines/deals":
        body["results"] = [{"id": "default", "label": "Sales", "stages": body["results"]}]
    if end < total:
        body["paging"] = {"next": {"after": str(end)}}
    return body

# ---- Slack
T0 = 1_750_000_000
CHANNELS = [{"id": f"C{i:03d}", "name": n} for i, n in enumerate(["general", "advisors", "compliance", "deals", "random"])]
USERS = [{"id": f"U{i:03d}", "name": f"user{i}", "real_name": f"User {i}"} for i in range(12)]
HISTORY, REPLIES = {}, {}
for n, c in enumerate(CHANNELS):
    HISTORY[c["id"]] = []
    for i in range(120):
        ts = f"{T0 + i * 60 + n}.000100"
        m = {"type": "message", "ts": ts, "user": f"U{i % 12:03d}", "text": f"{c['name']} message {i}"}
        if i % 10 == 0:
            m.update(reply_count=3, thread_ts=ts)
            REPLIES[(c["id"], ts)] = [{"type": "message", "ts": f"{T0 + i*60 + n + k}.000200", "thread_ts": ts,
                                       "user": "U001", "text": f"reply {k}"} for k in range(1, 4)]
        if i % 15 == 0: m["files"] = [{"id": f"F{n}{i}", "name": "statement.pdf", "size": 1234}]
        if i % 8 == 0: m["reactions"] = [{"name": "eyes", "users": ["U002"], "count": 1}]
        HISTORY[c["id"]].append(m)

def page(items, cursor, limit):
    start = int(cursor or 0)
    nxt = str(start + limit) if start + limit < len(items) else ""
    return items[start:start + limit], {"next_cursor": nxt}

async def deliver(ws, eid, event):
    await ws.send_json({"envelope_id": eid, "type": "events_api", "payload": {"event": event}})

@app.post("/api/{method}")
async def slack(method: str, request: Request):
    f = await request.form()
    cur, limit = f.get("cursor"), int(f.get("limit", 100))
    if method == "apps.connections.open":
        return {"ok": True, "url": f"ws://{request.headers['host']}/socket"}
    if method == "conversations.list": items, key = CHANNELS, "channels"
    elif method == "users.list": items, key = USERS, "members"
    elif method == "conversations.replies": items, key = REPLIES.get((f["channel"], f["ts"]), []), "messages"
    elif method == "conversations.history":
        lo, hi = float(f.get("oldest", 0)), float(f.get("latest", 1e12))
        items = [m for m in reversed(HISTORY[f["channel"]]) if lo < float(m["ts"]) <= hi]
        key = "messages"
    else:
        return {"ok": False, "error": "unknown_method"}
    chunk, meta = page(items, cur, limit)
    return {"ok": True, key: chunk, "response_metadata": meta}

@app.post("/mock/slack/post")
async def post(body: dict):
    m = {"type": "message", "ts": f"{time.time():.6f}", "user": "U003", "text": body.get("text", "live message")}
    channel = body.get("channel", "C000")
    HISTORY[channel].append(m)
    eid, event = uuid.uuid4().hex, {**m, "channel": channel}
    unacked[eid] = event
    for ws in list(sockets):
        try: await deliver(ws, eid, event)
        except Exception: sockets.discard(ws)
    return {"ok": True, "ts": m["ts"]}

@app.websocket("/socket")
async def socket(ws: WebSocket):
    await ws.accept()
    sockets.add(ws)
    try:
        for eid, event in list(unacked.items()):
            await deliver(ws, eid, event)
        while True:
            unacked.pop((await ws.receive_json()).get("envelope_id"), None)
    except WebSocketDisconnect:
        pass
    finally:
        sockets.discard(ws)
