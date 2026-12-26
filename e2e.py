"""End-to-end acceptance test. Needs MinIO + ClickHouse running; starts the mock and console itself.
Use a fresh database/bucket each run (docker compose down -v), since counts are asserted exactly."""
import os, shutil, subprocess, sys, time
import requests

os.environ.setdefault("STATE_DIR", "/tmp/e2e-state")
shutil.rmtree(os.environ["STATE_DIR"], ignore_errors=True)
os.environ.update(MOCK_DELAY="0.2", MOCK_429_EVERY="13")
sys.path.insert(0, ".")
from ingest import core

A, M, results = "http://127.0.0.1:8200", "http://127.0.0.1:8100", []

def check(name, ok, detail=""):
    results.append(bool(ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}", flush=True)

def wait(fn, seconds=120):
    end = time.time() + seconds
    while time.time() < end:
        try:
            v = fn()
            if v: return v
        except Exception:
            pass
        time.sleep(0.1)
    return None

def status(): return requests.get(f"{A}/api/status", timeout=60).json()
def post(path): return requests.post(f"{A}/api/{path}", timeout=30).json()
def idle(name): return wait(lambda: not status()["workers"][name]["running"], 240)
def one(sql): return core.ch_rows(sql)[0]
def unique(table, key):
    r = one(f"SELECT count() AS n, uniqExact({key}) AS u FROM {table}")
    return r["n"], r["u"]
def logtext(n): return open(f"{os.environ['STATE_DIR']}/logs/{n}.log").read()

def serve(module, port):
    return subprocess.Popen([sys.executable, "-m", "uvicorn", module, "--port", str(port), "--log-level", "warning"])

servers = [serve("mock.server:app", 8100), serve("app:app", 8200)]
try:
    wait(lambda: requests.get(f"{M}/docs").ok and requests.get(A).ok)

    print("--- Task 1: Salesforce")
    post("salesforce/start")
    wait(lambda: status()["salesforce"]["Account"]["rows"] > 0)
    post("salesforce/pause")
    wait(lambda: status()["salesforce"]["Account"]["status"] == "Paused")
    before = status()["salesforce"]["Account"]["rows"]; time.sleep(2)
    after = status()["salesforce"]["Account"]["rows"]
    check("pause holds the job", before == after < 10000, f"rows={after}")
    post("salesforce/resume"); idle("salesforce")
    jobs = status()["salesforce"]
    check("11 objects JobComplete", len(jobs) == 11 and all(j["status"] == "JobComplete" for j in jobs.values()))
    for obj in jobs:
        n, u = unique(f"sf_{obj.lower()}", "Id")
        want = 10000 if obj == "Account" else 2000
        check(f"sf_{obj.lower()}", n == u == want, f"{n} rows, {u} unique")
    check("raw files in MinIO", len(core.keys(f"salesforce/Account/{core.ORG}/")) == 10)
    check("partitioned by organisation_id", one("SELECT partition_key AS p FROM system.tables WHERE name='sf_account' AND database=currentDatabase()")["p"] == "organisation_id")
    check("429 retried", "RETRY" in logtext("salesforce"))

    print("--- Task 2: HubSpot")
    post("hubspot/start")
    wait(lambda: status()["hubspot"]["contacts"].get("after"))
    post("hubspot/pause")
    wait(lambda: status()["hubspot"]["contacts"]["status"] == "Paused")
    snap = {k: v.get("after") for k, v in status()["hubspot"].items()}; time.sleep(3)
    check("pause holds offsets", snap == {k: v.get("after") for k, v in status()["hubspot"].items()}, str(snap["contacts"]))
    post("hubspot/resume"); time.sleep(1.5); post("hubspot/kill")
    wait(lambda: status()["workers"]["hubspot"]["restarts"] == 1, 20)
    idle("hubspot")
    check("supervisor restarted after kill -9", status()["workers"]["hubspot"]["restarts"] == 1)
    check("8 resources complete", all(v["status"] == "JobComplete" for v in status()["hubspot"].values()),
          str({k: v["status"] for k, v in status()["hubspot"].items()}))
    for name, want in {"contacts": 1000, "companies": 1000, "deals": 1000, "tickets": 1000, "line_items": 1000,
                       "engagements": 1000, "pipelines": 5, "owners": 25}.items():
        n, u = unique(f"hubspot_{name}", "id")
        check(f"hubspot_{name}", n == u == want, f"{n} rows, {u} unique")
    r = one("SELECT count() AS n, countIf(company != '' AND stage != '') AS j FROM v_hubspot_deal_pipeline")
    check("v_hubspot_deal_pipeline joins", r["n"] == r["j"] == 1000, str(r))
    r = one("SELECT count() AS n FROM v_client_360_deals")
    check("v_client_360_deals joins SF and HubSpot", r["n"] > 0, str(r))
    pq = core.keys("hubspot/deals/")
    check("parquet layout year=/month=", pq and all("/year=" in k and "/month=" in k and k.endswith(".parquet") for k in pq), pq[0] if pq else "")

    post("hubspot/start"); idle("hubspot")
    check("second incremental run adds nothing", unique("hubspot_contacts", "id") == (1000, 1000))

    print("--- Task 3: Slack backfill")
    post("backfill/start")
    wait(lambda: any(v["count"] for v in status()["backfill"].values()))
    post("backfill/pause")
    wait(lambda: any(v["status"] == "Paused" for v in status()["backfill"].values()))
    a = sum(v["count"] for v in status()["backfill"].values()); time.sleep(3)
    b = sum(v["count"] for v in status()["backfill"].values())
    check("backfill pause", b < 780 and b - a < 100, f"{a} -> {b}")
    post("backfill/resume"); time.sleep(1.0); post("backfill/kill")
    wait(lambda: status()["workers"]["backfill"]["restarts"] == 1, 20)
    idle("backfill")
    n, u = unique("slack_messages", "(channel_id, ts)")
    check("zero missing/duplicate after kill -9", n == u == 780, f"{n} rows, {u} unique, want 780")
    check("threads, files, reactions", one("SELECT countIf(thread_ts!='' AND thread_ts!=ts) AS r, countIf(files!='[]') AS f, countIf(reactions!='[]') AS e FROM slack_messages") == {"r": 180, "f": 40, "e": 75})

    print("--- Task 3: Slack stream")
    post("stream/start")
    wait(lambda: "socket connected" in logtext("stream"))
    time.sleep(2)
    def send(text): requests.post(f"{M}/mock/slack/post", json={"channel": "C000", "text": text}, timeout=10)
    def seen(text): return one(f"SELECT count() AS n FROM v_slack_compliance_timeline WHERE text='{text}'")["n"]
    times = []
    for i in range(5):
        t = time.time(); send(f"live{i}"); wait(lambda: seen(f"live{i}"), 10); times.append(time.time() - t)
    check("live latency under 1s", max(times) < 1, f"max={max(times):.2f}s")
    post("stream/pause"); time.sleep(0.5); send("while-paused"); time.sleep(2)
    check("paused stream does not ingest", seen("while-paused") == 0)
    post("stream/resume")
    check("resume delivers held message", wait(lambda: seen("while-paused") == 1, 15))
    post("stream/kill"); time.sleep(0.2); send("while-dead")
    check("stream recovers after kill -9", wait(lambda: seen("while-dead") == 1, 30))
    time.sleep(2)
    n, u = unique("slack_messages FINAL", "(channel_id, ts)")
    check("no duplicates after stream recovery", n == u == 787, f"{n}/{u}")

    print("--- Console")
    check("inspect endpoint", requests.get(f"{A}/api/tables/sf_account").json()["count"] == 10000)
    check("unknown table rejected", requests.get(f"{A}/api/tables/system.users").status_code == 404)
    for k in (core.keys("salesforce/Lead/")[0], core.keys("hubspot/owners/")[0]):
        check("file preview", requests.get(f"{A}/api/preview", params={"key": k}).json().get("text"))
    check("file browser", "salesforce/" in requests.get(f"{A}/api/files").json()["folders"])
finally:
    for s in servers: s.terminate()
    for s in servers: s.wait(20)

print(f"\n{sum(results)}/{len(results)} checks passed")
sys.exit(0 if results and all(results) else 1)
