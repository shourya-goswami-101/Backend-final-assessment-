# Video walkthrough (about 6 minutes)

Start clean: `docker compose down -v && docker compose up --build`, then open http://localhost:8200.
To give yourself time to click, add `MOCK_DELAY: "0.5"` to the `mock` service environment.

1. **Architecture (30 s).** Show the README layout table.
2. **Salesforce (90 s).** Trigger Bulk Sync, Pause, Resume. Point at statuses and rows. Open MinIO files under `salesforce/`, then Inspect `sf_account`. Show `RETRY` lines in the worker log.
3. **HubSpot (90 s).** Run pipeline, Pause (offsets freeze), Resume, Kill -9. Show the restart count, all JobComplete, the Parquet folders, and `v_hubspot_deal_pipeline`.
4. **Slack backfill (60 s).** Start, Pause, Resume, Kill -9. When done, run
   `SELECT count(), uniqExact(channel_id, ts) FROM slack_messages` (both 780).
5. **Slack live (60 s).** Start stream, send the curl message from the README, query the timeline view. Pause, send another, show it is absent, Resume, show it arrives.
6. **Close (20 s).** Run or show the output of `tests/e2e.py`, and state that the APIs are mocked.
