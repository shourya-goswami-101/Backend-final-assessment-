"""Task 2: dlt HubSpot pipeline -> Parquet in MinIO -> ClickHouse tables and views.

One dlt pipeline per resource, run in small batches. The paging offset and updated_at
cursor live in dlt resource state, which dlt commits together with the extracted data,
so a checkpoint can never run ahead of the rows it covers.
"""
import hashlib, sys, traceback
from concurrent.futures import ThreadPoolExecutor
import dlt
import pyarrow, pyarrow.parquet  # noqa: import before threads start (lazy imports race)
try:
    import pandas  # noqa: same reason; optional
except ImportError:
    pass
from dlt.destinations import filesystem
from . import core, views
from .core import State, create_table, env, load, log, request
from .schema import HUBSPOT

BASE = env("HUBSPOT_URL", core.MOCK)
TOKEN = env("HUBSPOT_TOKEN", "demo")
PAGES_PER_BATCH = int(env("HUBSPOT_PAGES_PER_BATCH", "2"))
state = State()

def flatten(rec, columns):
    props = {**rec, **rec.get("properties", {})}
    assoc = rec.get("associations", {}).get("companies", {}).get("results")
    if assoc:
        props["company_id"] = assoc[0]["id"]
    row = {"id": str(rec.get("id") or rec.get("stageId")), "updated_at": props.get("updatedAt") or ""}
    for name, kind in columns.items():
        if name not in row:
            v = props.get(name)
            row[name] = float(v) if "Float" in kind and v not in (None, "") else (v if v != "" else None)
    return row

def resource(name):
    path, columns = HUBSPOT[name]
    hints = {c: {"data_type": "double" if "Float" in t else "text", "nullable": c != "id"}
             for c, t in columns.items()}

    def pages():
        st = dlt.current.resource_state()
        cursor, seen, after = st.get("cursor", ""), st.get("seen", ""), st.get("after")
        for _ in range(PAGES_PER_BATCH):
            params = {"limit": 100, "properties": ",".join(columns), **({"after": after} if after else {})}
            if name == "deals":
                params["associations"] = "companies"
            body = request("GET", f"{BASE}/crm/v3/{path}", params=params,
                           headers={"Authorization": f"Bearer {TOKEN}"}).json()
            # real pipeline objects nest their deal stages; one row per stage
            rows = [flatten(s, columns) for r in body["results"] for s in r.get("stages", [r])]
            new = [r for r in rows if not cursor or r["updated_at"] > cursor]
            seen = max([seen] + [r["updated_at"] for r in rows])
            after = body.get("paging", {}).get("next", {}).get("after")
            st.update(after=after, seen=seen, more=bool(after))
            if not after:
                st["cursor"] = seen
            if new:
                yield new
            if not after:
                break

    return dlt.resource(pages, name=name, columns=hints, write_disposition="append", max_table_nesting=0)

def pipeline(name):
    dest = filesystem(bucket_url=f"s3://{core.BUCKET}",
                      credentials={"aws_access_key_id": core.KEY, "aws_secret_access_key": core.SECRET,
                                   "endpoint_url": core.S3_URL, "region_name": "us-east-1"},
                      layout="{table_name}/year={YYYY}/month={MM}/{load_id}.{file_id}.{ext}")
    return dlt.pipeline(pipeline_name=f"hubspot_{name}", destination=dest, dataset_name="hubspot",
                        pipelines_dir=f"{core.STATE_DIR}/dlt")

def load_new(name):
    """Load Parquet files not yet in ClickHouse (also repairs a crash between upload and load)."""
    columns = HUBSPOT[name][1]
    for key in core.keys(f"hubspot/{name}/"):
        if key.endswith(".parquet") and not state.get(f"hsfile:{key}"):
            load(f"hubspot_{name}", columns, key, "Parquet", hashlib.sha1(key.encode()).hexdigest(),
                 where=f"(id, updated_at) NOT IN (SELECT id, updated_at FROM hubspot_{name})")
            state.set(f"hsfile:{key}", True)

def run(name):
    info = state.get(f"hs:{name}", {})
    def status(s, **extra):
        info.update(status=s, **extra)
        state.set(f"hs:{name}", info)
    try:
        create_table(f"hubspot_{name}", HUBSPOT[name][1], "id", version=None)
        status("InProgress", error="")
        p = pipeline(name)
        try:
            p.sync_destination()
            if p.has_pending_data:  # finish a load interrupted by a crash
                p.run(loader_file_format="parquet")
        except Exception as e:  # half-written local package: rebuild from the state stored in MinIO
            log("RECOVER", f"{name}: discarding local dlt state ({type(e).__name__})")
            p.drop()
            p = pipeline(name)
            p.sync_destination()
        while True:
            load_new(name)
            state.wait_if_paused("hubspot", f"hubspot:{name}",
                                 on_pause=lambda x: status("Paused" if x else "InProgress"))
            p.run(resource(name), loader_file_format="parquet")
            st = p.state.get("sources", {}).get(p.default_schema_name, {}).get("resources", {}).get(name, {})
            load_new(name)
            status("InProgress", after=st.get("after"), cursor=st.get("cursor", ""))
            log("CHECKPOINT", f"hubspot {name} after={st.get('after')} cursor={st.get('cursor', '')}")
            if not st.get("more"):
                status("JobComplete")
                return True
    except Exception as e:
        traceback.print_exc()
        status("Failed", error=str(e)[:300])
        return False

def main():
    core.ensure_bucket()
    for name in HUBSPOT:
        create_table(f"hubspot_{name}", HUBSPOT[name][1], "id")
    with ThreadPoolExecutor(int(env("HUBSPOT_WORKERS", "4"))) as pool:
        ok = list(pool.map(run, HUBSPOT))
    views.build()
    log("HUBSPOT", f"{sum(ok)}/{len(ok)} resources complete")
    return 0 if all(ok) else 2

if __name__ == "__main__":
    sys.exit(main())
