# Smart Marketer Data Hub

One Postgres database holding per-client data from every source we track
(AI visibility, Shopify, GA4, Reddit/YouTube research comments, brand
context), plus three ways to read it:

- a **web dashboard** (`dashboard.py`, port 8000) for the team,
- an **MCP server** (`mcp_server.py`, port 8765) for agents - Echo (the
  Slack agent), Hermes, Claude Desktop/Code,
- **CLI scripts** for loading data and one-off lookups.

Both servers run on the DigitalOcean droplet from `/root/database-AEO`.

## Layout

| File | What it does |
|---|---|
| `db.py` | The one place every DB connection comes from. Reads `.env`. Rows come back as dicts. |
| `schema.sql` / `migrate.py` | Core schema; `migrate.py` applies it. Safe to re-run. |
| `migrate_client_contexts.sql` | Additive migration for brand context (pgvector). Apply with `psql` after `migrate.py` on a fresh DB. |
| `migrate_report_period.sql` | Historical hand-applied migration; already folded into `schema.sql`. |
| `dashboard.py` | FastAPI app: JSON API + serves `index.html`, `reports.html`, `upload.html`. Also the n8n ingest endpoint. |
| `mcp_server.py` | MCP server (Streamable HTTP, or stdio with `--stdio`). |
| `sync_data.py` | Reads for the n8n analytics-sync tables (GA4 / GSC by day, week, month): totals per period and top-N breakdowns. Used by the dashboard's Live views. |
| `ingest_*.py` | Loaders, one per source (see below). |
| `ai_visibility_quality.py` | Rules for AI-visibility rows: what the n8n endpoint refuses, the `quality_flags` tags, the weekly completeness check. |
| `client_context.py` | Shared embed + upsert helpers for brand-context docs. |
| `analyze_comments.py`, `comment_insights.py` | LLM pass over research comments (gpt-6-luna, low reasoning effort, since 2026-12-19 - earlier rows are gpt-4o-mini; `OPENAI_MODEL` / `OPENAI_REASONING_EFFORT` override; `--workers N` for parallel batches; prints token usage), then topic clustering + content-gap finder. |
| `client_questions.py` | Client-ready question list: groups a client's thousands of research questions into near-duplicates, ranks by how many people ask, has an LLM (gpt-4.1) drop junk and rewrite each group as one clean question. Example comments are the ones whose text is closest to the final question (a real "?" preferred), so the links show people asking it. A final review call per client rewrites questions that still point at an unseen item ("this supplement"), drops the unfixable ones and folds in leftover duplicates. Run locally (embedding needs more RAM than the droplet has). |
| `research_pipeline.py` | Weekly research refresh: queues Reddit/YouTube URLs that AI answers cite (`ai_visibility_checks.urls`) but research doesn't have yet, POSTs them to the n8n comment downloader (`N8N_RESEARCH_WEBHOOK`), then analyzes the new comments and rebuilds the client question lists. Steps `collect`, `process`, `status`; runs from `deploy/research-*.timer`. |
| `client_report.py` | Terminal lookup: AI visibility summary + Shopify report for one client. |
| `clients_snapshot.json` | Snapshot of the current client list. |
| `deploy/` | systemd unit for the dashboard + install notes. |
| `vendor/` | Chart.js, served locally to the dashboard. |

## Setup

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

`.env` (never committed):

| Var | Purpose |
|---|---|
| `DATABASE_URL` | Postgres connection string (or set `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`) |
| `UPLOAD_PASSPHRASE` | Required on every write path (uploads, n8n ingest, MCP ingest tools) when set |
| `OPENAI_API_KEY` | `analyze_comments.py` |
| `OPENROUTER_API_KEY` | Set in `.env`, but not read by any code in this repo |

Fresh database: `python migrate.py`, then apply
`migrate_client_contexts.sql` with `psql` (pgvector must be available).

The knowledge graph (`kg_nodes` / `kg_edges`) was removed on 2026-11-13.
A verified backup (CSV per table + `schema.sql` + `restore.py`) is kept
outside the repo at `D:/AEO.co/backups/kg_backup_2026-11-13.zip` (on Zaryab's machine); the
code is in git history before that date.

## Data model

| Table | Holds | Loaded by |
|---|---|---|
| `clients` | One row per client (name, slug, manager, seo_manager) | auto-registered by every loader |
| `client_aliases` | Alternate names that route to an existing client | by hand |
| `removed_clients` | Clients that must never be re-registered | by hand (see "Removing a client") |
| `ai_visibility_checks` | One row per client / platform / date / query: score, position, mentions, sources, raw output, `top_brand_attributes`, `quality_flags` | `ingest_ai_visibility.py`, upload box, n8n |
| `ai_visibility_rejects` | Rows the n8n endpoint refused, with the reason - explains gaps in a week | n8n endpoint |
| `shopify_report_sections` | Raw sections of uploaded report / pull files, stored as-is (columns vary). Pull files carry `<period> ga4*`, `<period> gsc_*`, `<period> shopify*`, `meta` and `ai_snapshot` sections; GA4 and GSC are also loaded into their own tables (below) automatically on upload | `ingest_shopify_reports.py`, upload box, MCP `ingest_shopify_file` |
| `shopify_weekly` | Shopify AI-channel sales (ChatGPT agentic sales etc.) | `ingest_shopify_ai.py` |
| `ga4_weekly` | GA4 sessions, key events, revenue, AI-referral / direct / YouTube breakdowns per period (weekly or monthly, keyed on the full window). `metrics.invalid` marks known-bad tracking, `metrics.not_reported` lists withheld metrics, `metrics.caveats` keeps the source notes. Clients without GA4 access have no rows | `ingest_ga4_weekly.py` |
| `gsc_weekly` | Search Console totals per period (weekly or monthly, keyed on the full window): clicks / impressions / CTR / position, plus branded vs non-branded split and AI-features impressions in `metrics`. `metrics.internal_only` holds concern-query totals - never client-facing | `ingest_gsc_weekly.py` |
| `gsc_breakdowns` | One row per item of a GSC breakdown per period: `kind` = page, query_branded, query_nonbranded, country, device, search_appearance, ai_features_page / _country / _device, query_concern. `internal_only` = true for query_concern | `ingest_gsc_weekly.py` |
| `research_sources` / `research_comments` | YouTube videos / Reddit threads and their comments | `ingest_reddit_csv.py`, `ingest_youtube_csv.py`, upload box, n8n |
| `research_comment_analysis` | LLM-extracted questions, sentiment, topic tags per comment. `prompt_version`: `v1` = original prompt (every row before 2026-12-11, loose question detection - counts rhetorical, thread-dependent and statement-turned-question comments), `v2` = stricter questions. Old rows are kept as v1 on purpose; filter on `prompt_version` when comparing question counts | `analyze_comments.py` |
| `research_url_queue` | Cited Reddit/YouTube threads and videos waiting for comments: one row per client + thread/video, status pending → sent → done (or failed after 3 tries), times cited, comments stored | `research_pipeline.py` |
| `client_questions` / `v_client_questions` (view) | Curated top questions per client (default 50): clean question, theme, intent, competitors, people asking, upvotes, example + member comment ids. One run per build (`run_at`); the view shows each client's latest run | `client_questions.py` |
| `client_contexts` | Whole brand-context markdown docs + 384-dim embeddings | `ingest_client_context.py`, MCP `ingest_client_context` |
| `ga4_daily_source` | Daily GA4 sessions / engagement / key events / revenue per session source (where AI-assistant traffic shows up) | `<client>-ga4-source-daily-*` file exports (loader not in this repo). File history only - the sync writes `ga4_by_source` |
| `gsc_range_reports` | Raw GSC exports for a date range (columns + rows as JSON), `report_kind` = search / ai_features | external load (loader not in this repo) |
| `website_categorisation` | Domain -> category lookup | external load |
| `v_ai_visibility`, `v_ai_visibility_summary` (views) | Readable per-query rows / per-platform rollup for ad-hoc SQL; no app code uses them | `schema.sql` |

**Analytics sync tables** - pulled from the APIs by the n8n "Multi-Client
Analytics Sync" workflow, which writes straight to Postgres, as daily,
weekly and monthly reports. Weeks are Monday-Sunday, months are calendar
months. They sit alongside the file-based tables, which keep that history
and its caveats.
The n8n workflows, their setup guide and the SQL that goes with them are in `n8n/analytics-sync/`.

GA4 and GSC store a row per `period_kind` (`day` / `week` / `month`),
each pulled for that exact range, because users, top-N lists and GSC's
anonymized totals can't be added up from days. The writer sends
`period_kind` + `period_start`; Postgres computes `period_end` and rejects
a week not starting on a Monday or a month not starting on the 1st.
`is_partial` marks a period that hadn't ended when it was pulled. Shopify
and Merchant Center store raw data, and views roll it up per period.

| Table / view | Holds |
|---|---|
| `client_sync_config` | Which clients are synced and from where: `enabled_sources` (ga4 / gsc / gmc / shopify), GA4 property id, GSC property, Merchant Center account, Shopify store + the *name* of its credential, timezone (must be a real IANA name like `America/New_York` - anything else is refused), `backfill_from`. No row = not synced. `updated_at` changes on every edit |
| `ga4_by_channel_page` | Sessions, engaged sessions, users, new users, key events, revenue by channel group x landing page, per day / week / month |
| `ga4_by_source` | Sessions, engagement, users, events, key events, revenue by session source (AI-assistant traffic), per day / week / month |
| `gsc_by_query_page` | Clicks / impressions / CTR / position by query x page x device x country, per day / week / month. GSC drops anonymized queries at this grain, so sums under-count - use `gsc_totals` for totals |
| `gsc_totals` | Totals with no dimensions (what the Search Console UI shows), per day / week / month |
| `gmc_disapproved_products` | Daily snapshot of disapproved / not-eligible Merchant Center products and their issues |
| `gmc_disapproved_by_period` (view) | Per day / week / month: disapproved (`NOT_ELIGIBLE_OR_DISAPPROVED`) and limited (`ELIGIBLE_LIMITED`, shown only in some countries / placements) products, counted separately - at any point in the period and on its last snapshot - plus all flagged products and snapshot days |
| `shopify_orders` | One row per order (upserted - refunds and fulfilment change it), with app, sales channel, referrer, landing page and UTMs from the customer journey |
| `shopify_sales_by_period` (view) | Per day / week / month in the client's timezone: orders, cancelled orders, total and current (after refunds) sales, discounts, refunds, AI-assistant orders and sales. Cancelled orders are left out of every money column, so total sales - refunds = current sales. AI-assistant orders are decided by `is_ai_order(referrer_url, utm_source, app_name)`: the assistants' own sites (chatgpt.com, openai.com, perplexity.ai, gemini.google.com, copilot.microsoft.com, claude.ai), their exact UTM sources, or an assistant app - use the same function wherever AI sales are counted |
| `pipeline_runs` | One row per client per sync run: status and per-source / per-period row counts and errors |

`landing_page_hash`, `row_hash` and `period_end` are computed by Postgres;
inserts leave them out and upsert `ON CONFLICT` on the primary key.
`migrate.py` drops and re-creates the two views each run (so their
columns can change) and re-grants read access to the `n8n_sync` user.

Every client foreign key is `ON DELETE CASCADE`. Re-running any loader
on the same file updates rows rather than duplicating them.

## Loading data

```bash
python ingest_ai_visibility.py /path/to/folder        # {Client}_-_{Platform}_-_{YYYY-MM-DD}.xlsx
python ingest_shopify_reports.py /path/to/folder      # {client}-all-data.csv
python ingest_reddit_csv.py /path/to/folder           # {client}-reddit-comments.csv
python ingest_youtube_csv.py /path/to/folder          # {client}-youtube-comments.csv
python ingest_ga4_weekly.py [files...]                # default: monthly-pulls/ + weekly-pulls/
python ingest_ga4_weekly.py --from-db                 # rebuild from ga4 sections in shopify_report_sections
python ingest_shopify_ai.py [files...]                # same long-row CSV format as GA4
python ingest_gsc_weekly.py [files...]                # gsc_* rows from the same pull CSVs
python ingest_gsc_weekly.py --from-db                 # backfill from gsc_* sections in shopify_report_sections
python ingest_client_context.py doc.md --client <slug|name|id> --type brand_voice
```

- Clients are parsed from the filename and registered automatically.
  Names are matched on a flattened key (lowercase, letters/digits only)
  and through `client_aliases`, so spelling variants collapse to one
  client. A squashed filename (`outdoorvitals`) gives a squashed name -
  fix by hand: `UPDATE clients SET name = 'OutdoorVitals' WHERE slug = 'outdoorvitals';`
- Unknown AI platforms get an auto-generated name instead of failing.
- When a pull file with GA4 / GSC sections is uploaded (dashboard, MCP
  `ingest_shopify_file`, or `ingest_shopify_reports.py`), `ga4_weekly`,
  `gsc_weekly` and `gsc_breakdowns` are refreshed for that client and
  period in the same transaction. If that refresh fails, the raw sections
  are still saved and the result carries `typed_refresh_error`. Data
  written to `shopify_report_sections` any other way needs the
  `--from-db` runs above.
- Files whose columns don't match are skipped with a message naming
  what's missing.

**Without Python:** the dashboard's upload page takes `.xlsx` (AI
visibility) and the three CSV shapes above, dispatched by filename.

**From n8n:** `POST /api/ingest/ai-visibility-row`,
`/api/ingest/reddit-comment`, `/api/ingest/youtube-comment` take one row
each as JSON (with `passphrase`).

The AI-visibility endpoint is strict, because nobody looks at those rows
before they land (rules in `ai_visibility_quality.py`):

- **Refused with 422** `{"detail": {"code", "detail"}}`, not stored, logged
  in `ai_visibility_rejects`: `empty_response`, `placeholder` ("undefined",
  "[object Object]"...), `api_error_json` / `api_error_text`,
  `google_signin_wall`, `response_too_short` (< 40 chars),
  `unknown_client` (the client must already exist - a typo no longer
  creates a new client), `removed_client`, `unknown_platform` (chatgpt /
  perplexity / google_ai_mode, aliases accepted), `date_in_future`,
  `date_too_old` (> 14 days; use the file upload for backfills).
- **One run per client per week (Mon-Sun):** a row is stored under the
  date the client's run already has that week, so a re-run updates the
  existing row or fills its gap instead of adding a duplicate dated the
  re-run day. The response says `"action": "inserted"` or `"updated"`.
- **Stored but tagged** in `quality_flags`: `clarifying_question` (the AI
  asked instead of answering), `short_output` (< 300 chars),
  `mentions_capped` (more brands than the sheet's 10 mention columns),
  `position_gt_total`, `score_without_position`, `position_without_score`.

**Is this week complete?** `GET /api/ai-visibility/completeness?week=YYYY-MM-DD&client=<slug>`
(both optional; default this week, all clients). A client's expected
queries are every query it has on any platform that week; `missing` is a
flat list of `{client, platform, query_text, last_reject}` that an n8n
step can loop over and re-send. `absent_clients` = clients with checks last
week but none this week.

**Analysis passes** (re-runnable, only process what's new):

```bash
python analyze_comments.py --client outdoor-vitals [--limit 50] [--reanalyze]
python comment_insights.py topics --client outdoor-vitals
python comment_insights.py gaps --client outdoor-vitals
```

## Web dashboard

```bash
python dashboard.py      # http://localhost:8000
```

Pages: `/` (per-client dashboard), `/reports.html` (weekly reports),
`/upload.html` (upload). Only these three files and `/vendor` are
served - never the repo directory.

The client page has tabs; the URL keeps the client and tab
(`/#winona/search`), so a view can be linked. Each tab loads only when
opened.

| Tab | Shows |
|---|---|
| Overview | Headline tiles (AI visibility this week vs last, organic clicks and sessions for the latest month vs the month before, audience questions), monthly trends, score by platform |
| AI visibility | Platform summary, **data quality** for a chosen week (checks received per platform vs expected, missing / refused / flagged rows, which other clients are incomplete), competitors mentioned alongside, most-cited sources, every query with its full response |
| Search | Monthly / weekly GSC: clicks, impressions, CTR, position with change; clicks, branded vs non-branded, AI Overview impressions and position trends; a breakdown table (top pages, queries, countries, devices, search appearance, AI-Overview pages) for any period. Concern queries only behind the "internal only" toggle |
| Traffic | Monthly / weekly GA4: sessions, engaged, key events, revenue ("Not reported" where the source withholds it), AI-assistant sessions; trends; AI sessions by source (top 3 + Other); all periods. Invalid periods are listed in a note and not plotted |
| Research | Reddit / YouTube: **Top customer questions** (the curated list from `client_questions.py`, filter by intent / theme, example comments with links), sentiment split, most-discussed brands; raw data (topics, every extracted question, comments, threads) in a collapsed "Explore raw data" section |
| Shopify | Raw Shopify sections only, until the new upload framework |

Charts follow one set of rules: one y-axis per chart, a legend for two
or more series, a table view behind every chart, and platform / series
colours from a palette validated for colour-blind readers on the dark
surface (blue / orange / aqua; sentiment blue vs red with a gray middle).
Every main table and chart has a **CSV** button that downloads raw values
(not the rounded numbers on screen) as `<client>-<table>-<date>.csv`. That
covers chart data, queries tested, cited sources, breakdowns, the GA4
periods, the Shopify sections and the Research lists. Research questions
and comments are fetched with the current filters, up to the API limits
(100 questions, 50 comments). Text that would run as a spreadsheet formula
is saved as plain text.
A "Data through" line under the tabs shows each source's latest date and
turns amber when it is more than two weeks old. For Search and Traffic it
takes the newer of the uploaded files and the daily sync.

The Search and Traffic tabs have two data sources, switched at the top of
the tab and remembered per browser: **Live · daily sync** (default) reads
the n8n sync tables by day / week / month, and **Reports · files** is the
uploaded history with its caveats and invalid-tracking marks. In Live, the
tiles compare the newest *finished* period with the one before; an
unfinished period is shown as "so far" and left off the week / month
charts. A client with no synced data falls back to the uploaded reports
with a note.

Read endpoints (all take `?client=<slug>`):
`/api/clients`, `/api/summary`, `/api/queries`, `/api/mentions`,
`/api/top-sources`, `/api/shopify-report` (Shopify sections only),
`/api/report-weeks`, `/api/trend`, `/api/research-sources`,
`/api/research-comments`, `/api/research-stats`, and
`/reports/{client_slug}/{date}.json`. For the tabs: `/api/overview`,
`/api/ga4`, `/api/gsc`, `/api/gsc-breakdown` (`kind`, `period`,
`period_kind`, `internal`), `/api/research/overview`,
`/api/research/questions`, `/api/research/topics`,
`/api/research/comments`, `/api/research/sources`,
`/api/research/client-questions` (`intent`, `theme`) - these call the same
functions as the MCP tools, so the dashboard and Echo always agree.
Live sync data (`kind` = `day` | `week` | `month`): `/api/live/ga4`,
`/api/live/gsc` (totals per period, optional `limit`),
`/api/live/ga4-breakdown` (`dim` = `channel` | `page` | `source`) and
`/api/live/gsc-breakdown` (`dim` = `query` | `page` | `country` |
`device`), both with `period` (`latest` or a period start date) and
`limit`.
`/api/ai-visibility/quality` (`client`, optional `week`) feeds the data
quality view: one client's completeness, missing checks, flagged and
refused rows for a week (default: the latest week with checks), plus a
status line for every other client.
`POST /api/research/queue-result` (`queue_id`, `comments_saved`, `error`,
passphrase) is the n8n comment downloader's callback for a URL
`research_pipeline.py` sent it: marks it done (even with 0 comments) or
re-queues it with n8n's error.
Feed endpoints for the live-data banner: `/api/recent-uploads`,
`/api/latest-ingest`. Write endpoints: `POST /api/upload` plus the three
n8n endpoints above.

On the droplet it runs as `aeo-dashboard.service` (see `deploy/`).

## MCP server

```bash
python mcp_server.py           # Streamable HTTP on 0.0.0.0:8765
python mcp_server.py --stdio   # for Claude Desktop (or MCP_TRANSPORT=stdio)
```

On the droplet it runs as `aeo-mcp.service`. Most tools that take a
`client` accept an id, slug or name fragment.

**Clients & profiles:** `list_clients`, `get_client_profile` (compact
overview: AI visibility per platform, top competitors, latest GA4 / GSC
totals, Shopify report periods, list of brand docs - no raw sections or
doc text; Echo follows up with one focused tool).

**AI visibility:** `get_ai_visibility_summary`, `get_ai_visibility_queries`,
`get_top_mentions`, `get_weekly_ai_visibility_report`,
`get_monthly_ai_visibility_report`, `get_all_clients_weekly_ai_visibility`
(all clients, latest week - the Slack batch report).

**Shopify & GA4:** `get_shopify_report`, `get_weekly_shopify_report`,
`get_monthly_shopify_report` (Shopify sections only - GA4 / GSC / meta
sections are excluded), `get_ga4_summary`.

**Search Console:** `get_gsc_summary` (totals per period: clicks,
impressions, CTR, position, branded vs non-branded, AI-features
impressions) and `get_gsc_breakdown(client, kind, period, period_kind)`
(one slice: top pages, branded / non-branded queries, countries,
devices, search appearance, AI-Overview pages). Concern queries only
with `include_internal=True`.

**Live analytics (n8n daily sync):** `get_ga4_live(client, kind, limit,
breakdown, period)` and `get_gsc_live(...)` read the sync tables through
`sync_data.py`, the same code as the dashboard's Live views. They return
per-day / week / month totals, or with `breakdown` the top channels /
pages / sources (GA4) or queries / pages / countries / devices (GSC) for
one period. `get_ga4_summary`, `get_gsc_summary` and `get_gsc_breakdown`
read the older uploaded reports (to late Nov 2026). They return
`live_data_through` when the sync has newer data, and they are still the
only source for the branded split, AI-Overview counts and concern queries.

**Audience research (Reddit / YouTube):** `get_client_questions` (the
curated client-ready list from `client_questions.py`: top ~50 questions
ranked by people asking, with intent, theme, competitors and 3 example
comments with links; filter by intent / theme - use this for client
deliverables), `get_research_overview`
(sources, subreddits, sentiment, most-discussed brands, top topics,
analysis coverage), `get_research_questions` (real audience questions;
filter by keyword / topic / platform), `get_research_topics` (topics with
sentiment split and example questions), `get_research_comments` (top
comments; filter by keyword / sentiment / brand / topic),
`get_research_sources` (threads and videos; filter by platform /
subreddit / title). Plain SQL - no embedding model, safe on the droplet.
Questions, topics and sentiment only cover analyzed comments; each
response reports coverage.

**Brand context:** `get_client_context`, `ingest_client_context`.

**Ingest:** `ingest_file` (AI visibility .xlsx), `ingest_shopify_file`.

Write tools check `UPLOAD_PASSPHRASE`. The tools return data only - any
"is this trending up?" judgement is left to the calling agent.

## Terminal lookup

```bash
python client_report.py rootganic
python client_report.py "outdoor vitals"   # name match, spacing ignored
```

## Removing a client

Loaders auto-register any client name they see, so deleting the row
alone isn't enough - the next n8n run or upload brings it back:

1. Back up its rows into `archive.<table>_backup_<reason>` tables (below).
2. `DELETE FROM clients WHERE id = ...` - cascades to all its data.
3. Add its flattened name (e.g. `livingwellwithdrmichelle`) to
   `removed_clients`. Every ingest path then refuses it (n8n gets a 400,
   files are skipped with a reason). Delete that row to allow it back.

## Backup tables (`archive.*_backup_*`)

The live DB keeps snapshot tables in the `archive` schema (moved there
from `public` on 2026-11-19; the `*_20261124` ones followed on
2026-12-11), named `<table>_backup_<what happened>`,
e.g. `clients_backup_merge89` or
`ai_visibility_checks_backup_removed_babyrx_livingwell_20261111`. Each is
a copy taken right before a merge (`merge<id>`), removal
(`removed_<client or id>`) or delete (`del<id>`), so it can be undone -
don't drop them. No code reads them and they're not in `schema.sql`.
Create new ones there too, e.g.
`CREATE TABLE archive.clients_backup_removed_123 AS SELECT * FROM clients WHERE id = 123;`
Older ones still have the pre-rename `competitor_analysis` column.

## Known gaps

- **Read access is open.** Dashboard and MCP read endpoints have no auth;
  only writes check `UPLOAD_PASSPHRASE`. Keep the ports behind a firewall
  or add auth before exposing them.
- **The analytics sync tables are not read by anything yet.** The
  dashboard and MCP tools still read the weekly tables.
