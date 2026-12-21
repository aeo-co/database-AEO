# Multi-Client Analytics Sync: setup

Three workflows, imported **inactive**. They have no workflow IDs in them, so importing creates new
workflows and cannot overwrite the AI-visibility, Reddit or YouTube workflows.

| File | Workflow | Role |
|---|---|---|
| `1_multi_client_analytics_sync.json` | Multi-Client Analytics Sync | Daily 06:00 UTC schedule + manual backfill/re-run; loops clients; writes `pipeline_runs` |
| `2_client_sync_subworkflow.json` | Multi-Client Analytics Sync - Client | Plans and runs every GA4 / GSC / GMC pull for one client; writes the data tables |
| `3_shopify_orders_subworkflow.json` | Multi-Client Analytics Sync - Shopify Orders | Shopify sign-in, paging and `shopify_orders` upserts |

## 1. Import (in this order)
1. Import `3_...`, then `2_...`, then `1_...` (Workflows → Import from file). Leave all three inactive.
2. In **2**, open the node **Shopify Orders Sync** and pick "Multi-Client Analytics Sync - Shopify Orders" from the list.
3. In **1**, open **Sync One Client** and pick "Multi-Client Analytics Sync - Client".

## Notes from the live setup (Dec 2026)
- **Database user:** create `n8n_sync` in DigitalOcean (cluster -> Users & Databases), then run
  `0_n8n_sync_grants.sql` as `doadmin`. It can write only the sync tables and `pipeline_runs`, and only
  read `clients`, `client_sync_config`, `ga4_daily_source` and the two views. `migrate.py` re-grants the views.
- **Postgres credential:** DigitalOcean port `25060`, database `defaultdb`, SSL `require`. DigitalOcean signs
  its certificate with its own CA, so either turn on *Ignore SSL Issues* or start n8n with
  `NODE_EXTRA_CA_CERTS` pointing at the cluster's downloaded `ca-certificate.crt`.
- **Trusted sources:** the n8n server's IP must be on the cluster's trusted-sources list.
- **GA4 landing pages:** workflow 2 asks for `landingPage`, not `landingPagePlusQueryString`. With the query
  string, affiliate codes (`?avad=...`) made almost every session its own row and n8n ran out of memory.
- **Memory:** n8n keeps every step's data until a run ends, so a long backfill of a large client can still run
  out of memory. Backfill one client at a time until the per-job sub-workflow restructure is done.
- **Re-pulls replace, not just update:** each GA4/GSC write first deletes that job's date range for the
  client, then inserts what Google returned, in one transaction. Before this, rows Google stopped returning
  (e.g. a source renamed between a partial and the final pull) stayed behind with old numbers.
- **Activate workflow 1**, or the 06:00 UTC schedule never fires. A manual run with `date_from`/`date_to`
  fills gaps (days and whole weeks/months inside the range).

## 2. Credentials (n8n stores them; nothing secret goes in the database or in node fields)
| Credential name (as referenced) | n8n type | Used by | Settings |
|---|---|---|---|
| `Postgres (n8n_sync)` | Postgres | every database node (all 3 workflows) | user `n8n_sync` |
| `Google Service Account (analytics sync)` | Google API → **Service Account** | GA4, GA4 Admin, Search Console, Merchant API nodes | turn on **Set up for use in HTTP Request node**; scopes: `https://www.googleapis.com/auth/analytics.readonly https://www.googleapis.com/auth/webmasters.readonly https://www.googleapis.com/auth/content` |
| one per store, named exactly as `client_sync_config.shopify_secret_ref` | **Custom Auth** | Shopify token step for that store | JSON: `{"body": {"client_id": "<Client ID>", "client_secret": "<Client secret>"}}` from the store's app in the Shopify Dev Dashboard |

After importing, open each node with a red credential warning and select the credential (the
references carry the names above; n8n asks you to pick the actual credential once).

### One Shopify step per store (n8n can't choose a credential from data)
n8n can't pick a credential by name at run time, so workflow **3** routes each store to its own token node:
1. In **Route to Store Credential**, set the first rule's value to the store's credential name (it currently says `REPLACE_WITH_N8N_CREDENTIAL_NAME`), and rename the output to match.
2. Open **Shopify Token: REPLACE_WITH_N8N_CREDENTIAL_NAME**, select that store's Custom Auth credential and rename the node.
3. For every further store: add a rule (value = its credential name), duplicate the token node, select its credential, connect the new rule output to the copy and the copy's output to **Check Token**.
A store whose credential has no rule fails with a message that says exactly this, and the other sources keep running.

The token is requested at the start of each store's sync (tokens last 24 h) and requested again once if
Shopify answers 401 mid-run. Workflow 3 never stores execution data, so the token isn't saved anywhere.

## 3. Google access (one service account for everything)
The service account's email is the `client_email` in its JSON key, also shown in the n8n credential
("Service Account Email"). Add that one email to:
- **every GA4 property**: Admin → Property access management → add the email with the **Viewer** role.
- **every Search Console property**: Settings → Users and permissions → Add user → **Restricted** is enough to read performance data.
- **every Merchant Center account**: Settings → People and access → Add person → the email with **Standard** access.

In the Google Cloud project that owns the service account, enable: *Google Analytics Data API*,
*Google Analytics Admin API* (used to read each property's timezone), *Google Search Console API*, *Merchant API*.

**Merchant API one-time registration:** Google requires the Cloud project to be registered once
(`accounts.developerRegistration.registerGcp`) against your own primary Merchant Center account, by a user
with Admin access there. Until then Merchant API calls are refused. It's one call, not one per client.

## 4. Shopify app per store
Each store needs an app created in **that store's** Dev Dashboard (client credentials only work for
apps and stores in the same organization), installed on the store, with the `read_orders` scope.
Orders older than 60 days also need `read_all_orders`, which Shopify must approve. Without it the
backfill silently stops at 60 days; the run records a note per store when that applies.

## 5. Running it
- **Manual / backfill / re-run:** open workflow 1, fill **Run Options (edit before running)**, and click
  *Execute workflow*. Leave a field empty for "all". `client_slug`; `source` = ga4 | gsc | gmc | shopify;
  `period_kind` = day | week | month; `date_from`/`date_to` = YYYY-MM-DD (both or neither). With dates, it
  pulls each day in the range, every whole week (Mon–Sun) and every whole month inside it.
- **Activate** workflow 1 when you're happy (2 and 3 stay inactive; they are called by 1).
- Failures: a source/period/client failure never stops the others; it's recorded in `pipeline_runs.results`.
  If any client ends partial/failed, the run ends with an error so your n8n **Error Workflow** (Settings
  of workflow 1) can alert you.

## 6. What a daily run pulls
| Source | Timezone | Day rows | Week rows | Month rows |
|---|---|---|---|---|
| GA4 (2 reports) | GA4 property's timezone | last 4 days (to yesterday), one request | current + previous week, one request each | current month; + previous until the 5th |
| GSC (2 reports) | America/Los_Angeles | 7 days ending 2 days ago | same | same |
| GMC | client timezone | today's snapshot (delete + insert in one transaction) | view | view |
| Shopify | client timezone | orders updated since max(updated_at) − 1 day | view | view |

First run per client/source (no rows yet): backfill from `backfill_from` (or 90 days back) covering days
(in monthly chunks), every whole week and every whole month; GSC is capped at 16 months.
`is_partial` = period end later than today − 2 days (GA4) or − 3 days (GSC).

## 7. GA4 vs ga4_daily_source check (read-only)
I could not see `ga4_daily_source`'s columns. Adjust the column names below and run it for a day both tables cover:
```sql
WITH new AS (SELECT session_source, sessions, total_users, key_events, total_revenue
             FROM ga4_by_source WHERE client_id = :client_id AND period_kind = 'day' AND period_start = :day),
     old AS (SELECT session_source, sessions, total_users, key_events, total_revenue
             FROM ga4_daily_source WHERE client_id = :client_id AND date = :day)
SELECT coalesce(n.session_source, o.session_source) AS session_source,
       o.sessions AS old_sessions, n.sessions AS new_sessions, n.sessions - o.sessions AS diff_sessions,
       o.total_users AS old_users, n.total_users AS new_users,
       o.key_events AS old_key_events, n.key_events AS new_key_events,
       o.total_revenue AS old_revenue, n.total_revenue AS new_revenue
FROM new n FULL JOIN old o USING (session_source)
WHERE n.sessions IS DISTINCT FROM o.sessions OR n.total_users IS DISTINCT FROM o.total_users
   OR n.key_events IS DISTINCT FROM o.key_events OR n.total_revenue IS DISTINCT FROM o.total_revenue
ORDER BY abs(coalesce(n.sessions, 0) - coalesce(o.sessions, 0)) DESC;
```
Expect small differences on recent days (GA4 keeps processing for ~48 h) and on low-volume sources
when thresholding applies.
