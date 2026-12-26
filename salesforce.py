"""Task 1: Salesforce Bulk API v2 query jobs -> MinIO (raw CSV) -> ClickHouse."""
import os, sys, time, traceback
from concurrent.futures import ThreadPoolExecutor
from . import core
from .core import ORG, State, ch, create_table, env, load, log, put, request
from .schema import SALESFORCE

BASE = env("SF_URL", core.MOCK)
API = "/services/data/v61.0"
TYPES = {"double": "Nullable(Float64)", "currency": "Nullable(Float64)", "percent": "Nullable(Float64)",
         "int": "Nullable(Int64)", "boolean": "Nullable(Bool)", "date": "Nullable(Date32)",
         "datetime": "Nullable(DateTime64(3, 'UTC'))"}
PAGE = int(env("SF_PAGE", "1000"))
state = State()

def token():
    r = request("POST", f"{BASE}/services/oauth2/token", data={
        "grant_type": "client_credentials", "client_id": env("SF_CLIENT_ID", "demo"),
        "client_secret": env("SF_CLIENT_SECRET", "demo")}).json()
    return {"Authorization": f"Bearer {r['access_token']}"}

def table(obj):
    return f"sf_{obj.lower()}"

def sync(obj):
    key = f"sfjob:{obj}"
    job = state.get(key)
    try:
        auth = token()
        url = f"{BASE}{API}"
        described = request("GET", f"{url}/sobjects/{obj}/describe", headers=auth).json()["fields"]
        types = {f["name"]: f["type"] for f in described if f["name"] in SALESFORCE[obj]}
        cols = {n: "String" if n == "Id" else TYPES.get(t, "Nullable(String)") for n, t in types.items()}
        create_table(table(obj), {**cols, "organisation_id": "String"},
                     "organisation_id, Id", partition="organisation_id")
        if not job or job["status"] == "JobComplete" or job.get("job_failed"):
            soql = f"SELECT {', '.join(cols)} FROM {obj}"
            jid = request("POST", f"{url}/jobs/query", headers=auth,
                          json={"operation": "query", "query": soql}).json()["id"]
            job = {"job_id": jid, "status": "InProgress", "rows": 0, "part": 0, "locator": None,
                   "started": time.time(), "date": core.today(), "error": ""}
        job.update(status="InProgress", error="", ended=None)
        state.set(key, job)
        while True:
            info = request("GET", f"{url}/jobs/query/{job['job_id']}", headers=auth).json()
            if info["state"] == "JobComplete":
                break
            if info["state"] in ("Failed", "Aborted"):
                job["job_failed"] = True
                raise RuntimeError(f"Salesforce job {info['state']}: {info.get('errorMessage')}")
            time.sleep(1)

        def status(paused):
            job["status"] = "Paused" if paused else "InProgress"
            state.set(key, job)

        while True:
            state.wait_if_paused("salesforce", f"salesforce:{obj}", on_pause=status)
            params = {"maxRecords": PAGE, **({"locator": job["locator"]} if job["locator"] else {})}
            r = request("GET", f"{url}/jobs/query/{job['job_id']}/results", headers=auth, params=params)
            path = f"salesforce/{obj}/{ORG}/{job['date']}/{job['job_id']}-{job['part']:05d}.csv"
            put(path, r.content)
            load(table(obj), {**cols, "organisation_id": "String"}, path, "CSVWithNames", path,
                 extra={"organisation_id": ORG})
            locator = r.headers.get("Sforce-Locator")
            job["rows"] += int(r.headers["Sforce-NumberOfRecords"])
            job["part"] += 1
            job["locator"] = None if locator in (None, "null") else locator
            if not job["locator"]:
                job.update(status="JobComplete", ended=time.time())
            state.set(key, job)  # checkpoint only after data is durable
            log("CHECKPOINT", f"{obj} part={job['part']} rows={job['rows']} locator={job['locator']}")
            if not job["locator"]:
                return True
    except Exception as e:
        traceback.print_exc()
        job = job or {"job_id": "-", "rows": 0, "started": time.time(), "part": 0, "locator": None,
                      "date": core.today(), "job_failed": True}
        job.update(status="Failed", error=str(e)[:300], ended=time.time())
        state.set(key, job)
        return False

def main(objects=None):
    core.ensure_bucket()
    with ThreadPoolExecutor(int(env("SF_WORKERS", "4"))) as pool:
        ok = list(pool.map(sync, objects or SALESFORCE))
    log("SALESFORCE", f"{sum(ok)}/{len(ok)} objects complete")
    return 0 if all(ok) else 2  # 2 = handled failure (no auto-restart)

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
