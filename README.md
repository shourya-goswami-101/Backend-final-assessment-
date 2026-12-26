# Ingestion platform: Salesforce, HubSpot, Slack to MinIO and ClickHouse

## Run
```
docker compose up --build
```
Console: http://localhost:8200. MinIO console: http://localhost:9001 (minioadmin/minioadmin).
Credentials here are local-demo defaults, and the console has no login, so keep it on localhost.

Send a live Slack message (mock):
```
curl -X POST localhost:8100/mock/slack/post -H 'content-type: application/json' -d '{"channel":"C000","text":"hello"}'
```
Query:
```
docker compose exec clickhouse clickhouse-client --user ingest --password ingest \
  -q "SELECT * FROM v_slack_compliance_timeline ORDER BY ts DESC LIMIT 5"
```

## Test
Needs empty MinIO and ClickHouse (`docker compose down -v` first) and free ports 8100/8200.
```
docker compose up -d minio clickhouse
pip install -r requirements.txt
CH_S3_URL=http://minio:9000 CH_USER=ingest CH_PASSWORD=ingest python tests/e2e.py
```

## Layout
| Path | Contents |
|---|---|
| `ingest/salesforce.py` | Bulk API v2 query jobs for 11 objects |
| `ingest/hubspot.py` | dlt pipeline, 8 resources, Parquet |
| `ingest/slack.py` | backfill and Socket Mode streaming |
| `ingest/core.py`, `views.py` | retry, storage, checkpoints, views |
| `app.py`, `ui.html` | console and worker supervisor |
| `mock/server.py` | mock APIs, with injected 429 errors |

## Design decisions
- **Checkpoint after durability.** Salesforce (result locator) and Slack (cursor) checkpoints are saved in SQLite only after MinIO and ClickHouse hold the data. HubSpot offsets live in dlt state, committed with the load.
- **Replays are harmless.** Deterministic object keys with ClickHouse insert deduplication tokens (Salesforce, Slack), a row-level `(id, updated_at)` filter (HubSpot), and ReplacingMergeTree. Query base tables with `FINAL`; updates create new versions.
- **Pause** takes effect between pages. A paused Slack stream still receives events and holds them on disk until resume.
- **Recovery.** The console restarts a crashed worker (up to 5 times). Slack events are acknowledged only after being written to disk.
- **Parallelism.** Thread pools per Salesforce object, HubSpot resource and Slack channel.

## Real accounts
The mocks are the tested path. Nothing here has run against a live Salesforce, HubSpot or Slack account.
Set `SF_URL`, `SF_CLIENT_ID`, `SF_CLIENT_SECRET`; `HUBSPOT_URL`, `HUBSPOT_TOKEN`;
`SLACK_URL=https://slack.com/api`, `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` (add them to the compose environment).

## Known limitations
- Salesforce Bulk v2 returns CSV, so raw files are CSV. Salesforce syncs are full extracts.
- HubSpot incremental runs still page through every record and filter on `updatedAt`.
- HubSpot `engagements` maps to notes only.
- Slack catch-up after a stream crash reads top-level messages; thread replies rely on Slack redelivery.
- Slack edits replace the earlier row in views (all versions remain in Parquet). This is not a SEC 17a-4 archive.
- One console instance at a time.
