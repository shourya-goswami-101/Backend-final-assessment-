"""Console API: supervises the workers (restarting crashed ones) and serves the UI."""
import os, signal, subprocess, sys, threading, time
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from ingest import core
from ingest.core import State, ch_rows
from ingest.schema import HUBSPOT, SALESFORCE

state = State()
WORKERS = {"salesforce": ["-m", "ingest.salesforce"], "hubspot": ["-m", "ingest.hubspot"],
           "backfill": ["-m", "ingest.slack", "backfill"], "stream": ["-m", "ingest.slack", "stream"]}
procs, restarts, lock = {}, {}, threading.Lock()

def spawn(name):
    os.makedirs(f"{core.STATE_DIR}/logs", exist_ok=True)
    with open(f"{core.STATE_DIR}/logs/{name}.log", "ab") as out:
        procs[name] = subprocess.Popen([sys.executable, *WORKERS[name]], stdout=out, stderr=out)
    state.set(f"wanted:{name}", True)

def alive(name):
    return name in procs and procs[name].poll() is None

def supervise():
    while True:
        time.sleep(1)
        with lock:
            for name, p in list(procs.items()):
                code = p.poll()
                if code is None:
                    continue
                if code in (0, 2) or not state.get(f"wanted:{name}"):
                    state.set(f"wanted:{name}", False)
                    del procs[name]
                elif restarts.get(name, 0) < 5:
                    restarts[name] = restarts.get(name, 0) + 1
                    core.log("SUPERVISOR", f"{name} crashed (exit {code}); restart {restarts[name]}")
                    spawn(name)

@asynccontextmanager
async def lifespan(_):
    for name in WORKERS:  # resume whatever was running if the console itself died
        if state.get(f"wanted:{name}"):
            spawn(name)
    threading.Thread(target=supervise, daemon=True).start()
    yield
    for p in procs.values():
        p.terminate()

app = FastAPI(title="Ingestion console", lifespan=lifespan)

def check(name):
    if name.split(":")[0] not in WORKERS:
        raise HTTPException(404, "unknown pipeline")

@app.get("/")
def index():
    return FileResponse(os.path.join(os.path.dirname(__file__), "ui.html"))

@app.post("/api/{name}/start")
def start(name: str):
    check(name)
    with lock:
        if alive(name):
            raise HTTPException(409, f"{name} is already running")
        restarts[name] = 0
        if name == "backfill":  # a finished backfill starts afresh; an unfinished one resumes
            done = state.items("slackbf:")
            if done and all(v["status"] == "JobComplete" for v in done.values()):
                for k in done: state.delete(f"slackbf:{k}")
        state.set(f"pause:{name}", False)
        spawn(name)
    return {"started": name}

@app.post("/api/{name}/stop")
def stop(name: str):
    check(name)
    with lock:
        state.set(f"wanted:{name}", False)
        if alive(name): procs[name].terminate()
    return {"stopped": name}

@app.post("/api/{name}/kill")
def kill(name: str):
    """kill -9 the worker to demonstrate recovery; the supervisor restarts it."""
    check(name)
    with lock:
        if not alive(name):
            raise HTTPException(409, "not running")
        os.kill(procs[name].pid, signal.SIGKILL)
    return {"killed": name}

@app.post("/api/{name}/{action}")
def pause(name: str, action: str):
    check(name)
    if action not in ("pause", "resume"):
        raise HTTPException(404, "unknown action")
    state.set(f"pause:{name}", action == "pause")
    return {name: action}

def tables():
    return {r["name"]: r["engine"] for r in
            ch_rows("SELECT name, engine FROM system.tables WHERE database=currentDatabase()")}

def count(t):
    return ch_rows(f"SELECT count() AS n FROM {t}" + ("" if t.startswith("v_") else " FINAL"))[0]["n"]

@app.get("/api/status")
def status():
    try:
        counts = {t: count(t) for t in tables()}
    except Exception as e:
        counts = {"error": str(e)[:200]}
    logs = {}
    for name in WORKERS:
        try:
            with open(f"{core.STATE_DIR}/logs/{name}.log", "rb") as f:
                f.seek(max(0, os.path.getsize(f.name) - 4000))
                logs[name] = f.read().decode(errors="replace")
        except OSError:
            logs[name] = ""
    return {"workers": {n: {"running": alive(n), "paused": state.paused(n), "restarts": restarts.get(n, 0)}
                        for n in WORKERS},
            "salesforce": {o: {**v, "seconds": round((v.get("ended") or time.time()) - v["started"], 1),
                               "paused": state.paused(f"salesforce:{o}")}
                           for o, v in state.items("sfjob:").items()},
            "hubspot": state.items("hs:"), "backfill": state.items("slackbf:"),
            "objects": list(SALESFORCE), "resources": list(HUBSPOT), "counts": counts, "logs": logs}

@app.get("/api/tables/{name}")
def inspect(name: str):
    if name not in tables():  # allow-list, so the name is safe to interpolate
        raise HTTPException(404, "no such table yet")
    final = "" if name.startswith("v_") else " FINAL"
    return {"columns": ch_rows(f"SELECT name, type FROM system.columns WHERE table='{name}' "
                               "AND database=currentDatabase()"),
            "rows": ch_rows(f"SELECT * FROM {name}{final} LIMIT 20"), "count": count(name)}

@app.get("/api/files")
def files(prefix: str = ""):
    r = core.s3().list_objects_v2(Bucket=core.BUCKET, Prefix=prefix, Delimiter="/", MaxKeys=200)
    return {"folders": [p["Prefix"] for p in r.get("CommonPrefixes", [])],
            "files": [{"key": o["Key"], "size": o["Size"]} for o in r.get("Contents", [])]}

@app.get("/api/preview")
def preview(key: str):
    if key not in core.keys(key) or any(c in key for c in "*?{"):
        raise HTTPException(404, "no such object")
    if key.endswith(".parquet"):
        return {"text": core.ch(f"SELECT * FROM {core.s3_fn(key, 'Parquet')} LIMIT 20 FORMAT TSVWithNames")}
    body = core.s3().get_object(Bucket=core.BUCKET, Key=key)["Body"].read(3000)
    return {"text": body.decode(errors="replace")}
