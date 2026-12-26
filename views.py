"""Curated ClickHouse views. Each is built once its source tables exist."""
from .core import ch, ch_rows, log

VIEWS = {
    "v_hubspot_deal_pipeline": (["hubspot_deals", "hubspot_companies", "hubspot_pipelines"], """
        SELECT d.id AS deal_id, d.dealname AS deal, d.amount AS amount, p.label AS stage,
               c.name AS company, c.domain AS domain
        FROM (SELECT * FROM hubspot_deals FINAL) d
        LEFT JOIN (SELECT * FROM hubspot_companies FINAL) c ON d.company_id = c.id
        LEFT JOIN (SELECT * FROM hubspot_pipelines FINAL) p ON d.dealstage = p.id"""),
    "v_client_360_deals": (["sf_account", "v_hubspot_deal_pipeline"], """
        SELECT a.organisation_id AS organisation_id, a.Id AS salesforce_account_id, a.Name AS account,
               h.deal_id AS deal_id, h.deal AS deal, h.amount AS amount, h.stage AS stage
        FROM (SELECT * FROM sf_account FINAL) a
        INNER JOIN v_hubspot_deal_pipeline h ON a.Website = h.domain"""),
    "v_slack_compliance_timeline": (["slack_messages", "slack_users", "slack_channels"], """
        SELECT parseDateTime64BestEffort(toString(toDateTime64(toFloat64(m.ts), 6, 'UTC')), 6) AS sent_at,
               c.name AS channel, u.real_name AS user, m.text AS text,
               if(m.thread_ts IN ('', m.ts), m.ts, m.thread_ts) AS thread, m.subtype AS subtype,
               m.channel_id AS channel_id, m.ts AS ts, m.files AS files, m.reactions AS reactions
        FROM (SELECT * FROM slack_messages FINAL) m
        LEFT JOIN (SELECT * FROM slack_users FINAL) u ON m.user_id = u.id
        LEFT JOIN (SELECT * FROM slack_channels FINAL) c ON m.channel_id = c.id"""),
}

def build():
    for name, (needs, sql) in VIEWS.items():
        have = {r["name"] for r in ch_rows("SELECT name FROM system.tables WHERE database=currentDatabase()")}
        if set(needs) <= have:
            ch(f"CREATE OR REPLACE VIEW {name} AS {sql}")
        else:
            log("VIEW", f"{name} waits for {sorted(set(needs) - have)}")
