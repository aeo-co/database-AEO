-- Smart Marketer client data hub
-- One row per client per week per data source, with fixed columns for
-- the well-known/common metrics and a JSONB overflow column for anything
-- source-specific or new that shows up later without needing a migration.

CREATE TABLE IF NOT EXISTS clients (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    slug TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    manager TEXT,                       -- account manager
    seo_manager TEXT,
    cohort TEXT                         -- '1' | '2' | NULL
);

-- Added after the table first shipped - bring older DBs up to date.
ALTER TABLE clients ADD COLUMN IF NOT EXISTS manager TEXT;
ALTER TABLE clients ADD COLUMN IF NOT EXISTS seo_manager TEXT;
ALTER TABLE clients ADD COLUMN IF NOT EXISTS cohort TEXT;

-- Alternate names that route to an existing client at ingest time, so a
-- file named e.g. 'pinderplotkinllc' lands on the right client instead of
-- auto-registering a duplicate. See ingest_ai_visibility.py.
CREATE TABLE IF NOT EXISTS client_aliases (
    alias TEXT PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE
);

-- Clients that were removed on purpose. Ingest refuses to re-register or
-- load data for these (see get_or_create_client) - without this, the next
-- n8n run or upload with that client's name quietly re-creates them.
-- name_key is the flattened name (lowercase, alphanumerics only), so every
-- spelling of the name is caught. To bring a client back, delete its row.
CREATE TABLE IF NOT EXISTS removed_clients (
    name_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    removed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    note TEXT
);

INSERT INTO removed_clients (name_key, name, note) VALUES
    ('babyrx', 'BabyRx', 'removed 2026-10-13, re-added by n8n by mistake'),
    ('livingwellwithdrmichelle', 'Living Well with Dr. Michelle', 'removed 2026-10-13, re-added by n8n by mistake'),
    ('livingwell', 'Living Well with Dr. Michelle', 'short-name variant'),
    ('abogadoattorney', 'Abogado Attorney', 'removed 2026-11-22 - no longer a client'),
    ('pinderplotkin', 'PinderPlotkin', 'removed 2026-11-22 - no longer a client'),
    ('pinderplotkinllc', 'PinderPlotkin', 'removed 2026-11-22 - alias'),
    ('pinderplotkinllcs', 'PinderPlotkin', 'removed 2026-11-22 - alias')
ON CONFLICT (name_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS ga4_weekly (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    week_start DATE NOT NULL,
    week_end DATE NOT NULL,
    sessions INT,
    users INT,
    conversions INT,
    bounce_rate NUMERIC(5,2),
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, week_start, week_end)
);
-- Keyed on the full window (see gsc_weekly below for why). These two lines
-- bring an older DB (UNIQUE (client_id, week_start)) up to date.
ALTER TABLE ga4_weekly DROP CONSTRAINT IF EXISTS ga4_weekly_client_id_week_start_key;
CREATE UNIQUE INDEX IF NOT EXISTS ga4_weekly_client_id_week_start_week_end_key
    ON ga4_weekly (client_id, week_start, week_end);

CREATE TABLE IF NOT EXISTS gsc_weekly (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    week_start DATE NOT NULL,
    week_end DATE NOT NULL,
    clicks INT,
    impressions INT,
    ctr NUMERIC(5,2),
    avg_position NUMERIC(5,2),
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, week_start, week_end)
);
-- Keyed on the full window, not just week_start: a month and the week that
-- starts on the same day (e.g. 2026-10 and 2026-10-wk1) are separate rows.
-- These two lines bring an older DB (UNIQUE (client_id, week_start)) up to date.
ALTER TABLE gsc_weekly DROP CONSTRAINT IF EXISTS gsc_weekly_client_id_week_start_key;
CREATE UNIQUE INDEX IF NOT EXISTS gsc_weekly_client_id_week_start_week_end_key
    ON gsc_weekly (client_id, week_start, week_end);

-- One row per item in a GSC breakdown for one gsc_weekly period: a country,
-- device, page, query, search-appearance type, or AI-features country/
-- device/page. Lets agents ask for exactly "top pages" or "branded queries"
-- instead of getting every breakdown at once. kind = the pull source minus
-- 'gsc_' (country, device, page, query_branded, query_nonbranded,
-- query_concern, search_appearance, ai_features_country, ai_features_device,
-- ai_features_page). internal_only rows (query_concern) must never be
-- client-facing without Julian. Loaded by ingest_gsc_weekly.py.
CREATE TABLE IF NOT EXISTS gsc_breakdowns (
    id BIGSERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    week_start DATE NOT NULL,
    week_end DATE NOT NULL,
    kind TEXT NOT NULL,
    item TEXT NOT NULL,
    clicks INT,
    impressions INT,
    ctr_pct NUMERIC(6,2),
    avg_position NUMERIC(6,2),
    internal_only BOOLEAN NOT NULL DEFAULT false,
    note TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, week_start, week_end, kind, item)
);
CREATE INDEX IF NOT EXISTS idx_gsc_breakdowns_lookup
    ON gsc_breakdowns (client_id, kind, week_start, week_end);

CREATE TABLE IF NOT EXISTS shopify_weekly (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    week_start DATE NOT NULL,
    week_end DATE NOT NULL,
    orders INT,
    revenue NUMERIC(12,2),
    aov NUMERIC(10,2),
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, week_start)
);

-- One row per (client, platform, date, query) - matches how the AI
-- visibility tool actually exports data: a query tested against one AI
-- platform on one date, not a weekly aggregate. See ingest_ai_visibility.py.
CREATE TABLE IF NOT EXISTS ai_visibility_checks (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    platform TEXT NOT NULL,
    check_date DATE NOT NULL,
    query_text TEXT NOT NULL,
    query_hash TEXT NOT NULL,
    raw_output TEXT,
    urls JSONB NOT NULL DEFAULT '[]'::jsonb,
    mentions JSONB NOT NULL DEFAULT '[]'::jsonb,
    visibility_score NUMERIC,
    total_brands INT,
    brand_position NUMERIC,
    top_brand_attributes TEXT,
    sources JSONB NOT NULL DEFAULT '[]'::jsonb,
    related_queries JSONB NOT NULL DEFAULT '[]'::jsonb,
    source_file TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, platform, check_date, query_hash)
);

-- competitor_analysis was renamed to top_brand_attributes. CREATE TABLE
-- IF NOT EXISTS won't touch an existing table, so rename it here for any
-- DB created before the rename. No-op once renamed.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_name = 'ai_visibility_checks'
                 AND column_name = 'competitor_analysis') THEN
        ALTER TABLE ai_visibility_checks
            RENAME COLUMN competitor_analysis TO top_brand_attributes;
    END IF;
END $$;

-- Data-quality tags set on every ingest (see ai_visibility_quality.py):
-- clarifying_question, short_output, mentions_capped, position_gt_total,
-- score_without_position, position_without_score, empty_response.
ALTER TABLE ai_visibility_checks
    ADD COLUMN IF NOT EXISTS quality_flags TEXT[] NOT NULL DEFAULT '{}';

-- Rows the n8n endpoint refused (empty / junk AI response, unknown client
-- or platform, impossible date). Kept so a gap in a week can be explained
-- and re-sent; the weekly completeness check reads it.
CREATE TABLE IF NOT EXISTS ai_visibility_rejects (
    id SERIAL PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    client TEXT,
    platform TEXT,
    check_date DATE,
    query_text TEXT,
    reason TEXT NOT NULL,
    detail TEXT,
    raw_len INT
);
CREATE INDEX IF NOT EXISTS ai_visibility_rejects_date_idx
    ON ai_visibility_rejects (check_date);

-- Raw comment/post research data pulled from Reddit and YouTube export
-- tools (see ingest_reddit_csv.py / ingest_youtube_csv.py). One row per
-- source (a Reddit post or YouTube video) in research_sources, one row
-- per comment in research_comments - plus, for Reddit, a synthetic
-- "post body" comment row so the post's own question and its top-level
-- answers form one connected thread (see ingest_reddit_csv.py's
-- docstring). Raw storage only - no question/answer extraction on top
-- of this yet.
CREATE TABLE IF NOT EXISTS research_sources (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    platform TEXT NOT NULL CHECK (platform IN ('reddit', 'youtube')),
    external_id TEXT NOT NULL,          -- Reddit post_id / YouTube video_id
    url TEXT,
    title TEXT,
    container TEXT,                     -- Reddit subreddit; unused by YouTube
    published_at TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (platform, external_id)
);

CREATE TABLE IF NOT EXISTS research_comments (
    id SERIAL PRIMARY KEY,
    source_id INT NOT NULL REFERENCES research_sources(id) ON DELETE CASCADE,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    platform TEXT NOT NULL CHECK (platform IN ('reddit', 'youtube')),
    external_id TEXT NOT NULL,          -- comment_id, Reddit's/YouTube's own
    parent_external_id TEXT,            -- another comment's external_id, or
                                         -- the post's external_id for a Reddit
                                         -- top-level reply. No FK on purpose -
                                         -- a plain, soft reference, since a
                                         -- source file isn't guaranteed to list
                                         -- a parent comment before its child.
    author TEXT,
    author_id TEXT,
    body TEXT NOT NULL,
    score INT,
    reply_count INT,                    -- YouTube only
    posted_at TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    raw JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (platform, external_id)
);

-- LLM extraction pass over research_comments (see analyze_comments.py):
-- real questions pulled out of the noise, sentiment, and raw topic tags.
-- One row per comment, additive - never touches research_comments itself.
-- Re-running analyze_comments.py only processes comments with no row
-- here yet, unless told to re-analyze.
CREATE TABLE IF NOT EXISTS research_comment_analysis (
    id SERIAL PRIMARY KEY,
    comment_id INT NOT NULL REFERENCES research_comments(id) ON DELETE CASCADE,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    is_question BOOLEAN NOT NULL DEFAULT false,
    question_text TEXT,                 -- cleaned-up question, NULL if not a question
    sentiment TEXT CHECK (sentiment IN ('positive', 'negative', 'neutral', 'mixed')),
    sentiment_target TEXT,              -- 'client' | a named competitor | 'general' | NULL
    topics JSONB NOT NULL DEFAULT '[]'::jsonb,
    model TEXT NOT NULL,                -- which model produced this row
    analyzed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    prompt_version TEXT NOT NULL DEFAULT 'v1', -- analyze_comments.PROMPT_VERSION;
                                         -- v1 = original prompt (rows before
                                         -- 2026-12-11), v2 = stricter questions
    UNIQUE (comment_id)
);
ALTER TABLE research_comment_analysis
    ADD COLUMN IF NOT EXISTS prompt_version TEXT NOT NULL DEFAULT 'v1';

-- The "-all-data.csv" report exports. These are NOT uniform across
-- clients - each file has its own set of "=== Section Name ===" blocks,
-- and even a section that exists for every client (e.g. Gsc Monthly) can
-- have different columns from one client to the next. So this stores
-- each section generically: whatever columns and rows it actually has,
-- as plain text, no type coercion. See ingest_shopify_reports.py.
CREATE TABLE IF NOT EXISTS shopify_report_sections (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    section_name TEXT NOT NULL,
    report_period TEXT,                 -- NULL = monthly, else e.g. 'August 1 - August 7, 2026'
    columns JSONB NOT NULL,
    rows JSONB NOT NULL,
    source_file TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Expression unique keys aren't allowed in a table-level UNIQUE(...)
-- constraint - only CREATE UNIQUE INDEX supports them (see
-- migrate_report_period.sql, which added this to the live DB by hand
-- before this was folded into schema.sql).
CREATE UNIQUE INDEX IF NOT EXISTS shopify_report_sections_client_section_period_key
    ON shopify_report_sections (client_id, section_name, COALESCE(report_period, ''));

-- Category for each domain the AI engines cite (website categorization
-- merge). Not per-client - one row per domain.
CREATE TABLE IF NOT EXISTS website_categorisation (
    id BIGSERIAL PRIMARY KEY,
    domain TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL CHECK (category IN (
        'Blog', 'Brand Websites', 'Review Sites', 'Ecommerce', 'Community',
        'Directories', 'File', 'Research', 'Other', 'Social Media'
    )),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_website_categorisation_category ON website_categorisation (category);
CREATE INDEX IF NOT EXISTS idx_ga4_client_week ON ga4_weekly (client_id, week_start);
CREATE INDEX IF NOT EXISTS idx_gsc_client_week ON gsc_weekly (client_id, week_start);
CREATE INDEX IF NOT EXISTS idx_shopify_client_week ON shopify_weekly (client_id, week_start);
CREATE INDEX IF NOT EXISTS idx_ai_visibility_client_date ON ai_visibility_checks (client_id, check_date);
CREATE INDEX IF NOT EXISTS idx_ai_visibility_platform ON ai_visibility_checks (platform);
CREATE INDEX IF NOT EXISTS idx_shopify_sections_client ON shopify_report_sections (client_id);
CREATE INDEX IF NOT EXISTS idx_research_sources_client ON research_sources (client_id);
CREATE INDEX IF NOT EXISTS idx_research_comments_client ON research_comments (client_id);
CREATE INDEX IF NOT EXISTS idx_research_comments_source ON research_comments (source_id);
CREATE INDEX IF NOT EXISTS idx_research_comments_parent ON research_comments (platform, parent_external_id);
CREATE INDEX IF NOT EXISTS idx_comment_analysis_client ON research_comment_analysis (client_id);
CREATE INDEX IF NOT EXISTS idx_comment_analysis_questions ON research_comment_analysis (client_id) WHERE is_question;

-- Client-ready question list (see client_questions.py): research questions
-- grouped into near-duplicate groups, ranked by how many people ask and
-- engagement, curated by an LLM into one clean question per group. Each
-- build is one run (run_at); older runs are kept, the latest run per client
-- is the current list (v_client_questions). member_comment_ids /
-- example_comment_ids point at research_comments (soft refs, no FK - a
-- comment deleted later just drops out of the examples).
-- Reddit / YouTube URLs that AI answers cite (ai_visibility_checks.urls)
-- but that are not in research_sources yet. research_pipeline.py fills it
-- (discover), sends pending rows to the n8n comment downloader (send) and
-- marks them done once their comments land (reconcile). One row per client
-- + thread/video, so each URL is sent once and failures are not retried
-- forever (status 'failed' after MAX_ATTEMPTS).
CREATE TABLE IF NOT EXISTS research_url_queue (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    platform TEXT NOT NULL CHECK (platform IN ('reddit', 'youtube')),
    external_id TEXT NOT NULL,          -- Reddit post id / YouTube video id
    url TEXT NOT NULL,                  -- cleaned URL sent to n8n
    first_cited DATE,
    last_cited DATE,
    times_cited INT NOT NULL DEFAULT 1, -- AI-visibility checks citing it
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'sent', 'done', 'failed', 'skipped')),
    attempts INT NOT NULL DEFAULT 0,
    sent_at TIMESTAMPTZ,
    done_at TIMESTAMPTZ,
    comments INT,                       -- comments stored for it, set when done
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, platform, external_id)
);
CREATE INDEX IF NOT EXISTS idx_research_url_queue_status ON research_url_queue (status, client_id);

CREATE TABLE IF NOT EXISTS client_questions (
    id SERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    run_at TIMESTAMPTZ NOT NULL,
    rank INT NOT NULL,
    question TEXT NOT NULL,             -- clean, client-facing wording
    theme TEXT,                         -- e.g. 'leather belts'
    intent TEXT CHECK (intent IN ('buying', 'comparison', 'problem', 'how_to', 'product_info', 'other')),
    competitors JSONB NOT NULL DEFAULT '[]'::jsonb,
    askers INT NOT NULL,                -- distinct comment authors in the group
    mentions INT NOT NULL,              -- comments in the group
    total_score INT NOT NULL,           -- summed upvotes / likes
    platforms JSONB NOT NULL DEFAULT '[]'::jsonb,
    example_comment_ids INT[] NOT NULL DEFAULT '{}',
    member_comment_ids INT[] NOT NULL DEFAULT '{}',
    model TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (client_id, run_at, rank)
);
CREATE INDEX IF NOT EXISTS idx_client_questions_client_run ON client_questions (client_id, run_at DESC);

CREATE OR REPLACE VIEW v_client_questions AS
SELECT cq.*
FROM client_questions cq
WHERE cq.run_at = (SELECT max(run_at) FROM client_questions x WHERE x.client_id = cq.client_id);

-- =====================================================================
-- Tables that already existed on the live DB but were never in this file.
-- Definitions copied from the live DB (2026-12-11).
-- =====================================================================

-- Daily GA4 sessions per session source (chatgpt.com, google, ...), loaded
-- from '<client>-ga4-source-daily-*' file exports by a loader that isn't in
-- this repo. File history only - the n8n analytics sync writes to
-- ga4_by_source instead, so this table's key (and that loader) stay as is.
CREATE TABLE IF NOT EXISTS ga4_daily_source (
    id BIGSERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    session_source TEXT NOT NULL,
    day DATE NOT NULL,
    sessions INT,
    engaged_sessions INT,
    engagement_rate NUMERIC,
    avg_engagement NUMERIC,             -- seconds
    session_events NUMERIC,
    event_count BIGINT,
    key_events INT,
    session_key_event_rate NUMERIC,
    total_revenue NUMERIC,
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (client_id, session_source, day)
);

-- GSC exports for an arbitrary date range, stored raw like
-- shopify_report_sections (columns + rows as JSON). report_kind is
-- 'search' or 'ai_features' (some older rows say 'ai-features').
CREATE TABLE IF NOT EXISTS gsc_range_reports (
    id BIGSERIAL PRIMARY KEY,
    client_id INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    report_kind TEXT NOT NULL,
    section TEXT NOT NULL,
    date_from DATE,
    date_to DATE,
    columns JSONB NOT NULL,
    rows JSONB NOT NULL,
    source_file TEXT,
    ingested_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (client_id, report_kind, section)
);

-- Both were created on the live DB without a foreign key to clients, so
-- deleting a client left their rows behind. NOT VALID enforces the key
-- for new rows without checking old ones, so this can't fail on a stray
-- old row. No-op once the constraint exists.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ga4_daily_source_client_id_fkey') THEN
        ALTER TABLE ga4_daily_source ADD CONSTRAINT ga4_daily_source_client_id_fkey
            FOREIGN KEY (client_id) REFERENCES clients(id) ON DELETE CASCADE NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'gsc_range_reports_client_id_fkey') THEN
        ALTER TABLE gsc_range_reports ADD CONSTRAINT gsc_range_reports_client_id_fkey
            FOREIGN KEY (client_id) REFERENCES clients(id) ON DELETE CASCADE NOT VALID;
    END IF;
END $$;

-- =====================================================================
-- Analytics sync: data pulled straight from the GA4, GSC, Merchant Center
-- and Shopify APIs by the n8n "Multi-Client Analytics Sync" workflow, as
-- daily, weekly and monthly reports. Every table keys on our integer
-- clients.id with ON DELETE CASCADE, like the rest of the DB. These sit
-- alongside the file-based tables (ga4_weekly, gsc_weekly, shopify_weekly,
-- ga4_daily_source), which keep that history and its caveats.
--
-- Periods: week = Monday-Sunday, month = calendar month, in the client's
-- timezone (the GA4 property's own timezone for GA4; Pacific time for GSC,
-- which is how Google reports it).
--
-- What's stored vs. calculated:
--   * GA4 and GSC store a row per day, week AND month, each pulled from the
--     API for that exact date range. They can't be added up from days:
--     users are counted once per range, and GSC's anonymized queries and
--     row limits differ per range. The writer sends period_kind +
--     period_start; Postgres computes period_end and rejects a week that
--     doesn't start on a Monday or a month that doesn't start on the 1st.
--     is_partial = the period hadn't ended (or settled) when it was pulled;
--     the sync re-pulls it until it has.
--   * Shopify stores orders; shopify_sales_by_period adds them up per day /
--     week / month, so the totals always match the orders.
--   * Merchant Center stores a daily snapshot; gmc_disapproved_by_period
--     rolls it up per week / month.
-- =====================================================================

-- True only for a real IANA timezone name (America/New_York, UTC, ...).
-- Guards client_sync_config.timezone: one typo there would otherwise make
-- shopify_sales_by_period fail for EVERY client ("time zone not
-- recognized") and give n8n wrong dates. Checked against Postgres's own
-- list rather than by trying AT TIME ZONE, which also accepts POSIX
-- strings like '+05' that n8n doesn't understand.
CREATE OR REPLACE FUNCTION is_valid_timezone(tz TEXT) RETURNS BOOLEAN
LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT 1 FROM pg_timezone_names WHERE name = tz)
$$;

-- Keeps updated_at current on every UPDATE, including hand edits in a
-- DB console (the n8n upsert template sets it too).
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$;

-- Which clients the sync pulls, from where. One row per synced client;
-- a client with no row here is not synced. Never put secrets in this
-- table - shopify_secret_ref is the *name* of a credential in n8n /
-- the secrets manager.
CREATE TABLE IF NOT EXISTS client_sync_config (
    client_id               INT PRIMARY KEY REFERENCES clients(id) ON DELETE CASCADE,
    is_active               BOOLEAN NOT NULL DEFAULT true,
    timezone                TEXT NOT NULL DEFAULT 'UTC'      -- IANA name, e.g. America/New_York
        CONSTRAINT client_sync_config_timezone_valid CHECK (is_valid_timezone(timezone)),
    enabled_sources         TEXT[] NOT NULL DEFAULT '{}'
        CHECK (enabled_sources <@ ARRAY['ga4', 'gsc', 'gmc', 'shopify']),
    ga4_property_id         TEXT CHECK (ga4_property_id ~ '^[0-9]+$'),
    gsc_property_url        TEXT,       -- sc-domain:acme.com or https://acme.com/
    gmc_account_id          TEXT CHECK (gmc_account_id ~ '^[0-9]+$'),
    shopify_shop_subdomain  TEXT,       -- 'acme-store' for acme-store.myshopify.com
    shopify_secret_ref      TEXT,
    backfill_from           DATE,       -- first date to pull on the initial run
    notes                   TEXT,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- For a DB where client_sync_config was created before the timezone check
-- existed. Fails loudly if a row already holds a bad timezone - fix that
-- row, then re-run. No-op once the constraint exists.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'client_sync_config_timezone_valid') THEN
        ALTER TABLE client_sync_config ADD CONSTRAINT client_sync_config_timezone_valid
            CHECK (is_valid_timezone(timezone));
    END IF;
END $$;
DROP TRIGGER IF EXISTS client_sync_config_set_updated_at ON client_sync_config;
CREATE TRIGGER client_sync_config_set_updated_at
    BEFORE UPDATE ON client_sync_config
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- GA4 by channel group x landing page, per day / week / month. The hash
-- is computed by Postgres - inserts leave landing_page_hash out.
CREATE TABLE IF NOT EXISTS ga4_by_channel_page (
    client_id          INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    property_id        TEXT NOT NULL,
    period_kind        TEXT NOT NULL CHECK (period_kind IN ('day', 'week', 'month')),
    period_start       DATE NOT NULL,
    period_end         DATE GENERATED ALWAYS AS (CASE period_kind
                           WHEN 'day' THEN period_start
                           WHEN 'week' THEN period_start + 6
                           ELSE (period_start + interval '1 month' - interval '1 day')::date END) STORED,
    channel_group      TEXT NOT NULL,   -- sessionDefaultChannelGroup
    landing_page       TEXT NOT NULL,   -- GA4 landingPage (no query string); '(not set)' kept as-is
    landing_page_hash  TEXT GENERATED ALWAYS AS (md5(landing_page)) STORED,
    sessions           BIGINT NOT NULL DEFAULT 0,
    engaged_sessions   BIGINT NOT NULL DEFAULT 0,
    total_users        BIGINT NOT NULL DEFAULT 0,
    new_users          BIGINT NOT NULL DEFAULT 0,
    key_events         NUMERIC NOT NULL DEFAULT 0,
    purchase_revenue   NUMERIC NOT NULL DEFAULT 0,
    is_partial         BOOLEAN NOT NULL DEFAULT false,
    run_id             TEXT,            -- n8n execution id that last wrote the row
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (period_kind <> 'week'  OR extract(isodow FROM period_start) = 1),
    CHECK (period_kind <> 'month' OR extract(day FROM period_start) = 1),
    PRIMARY KEY (client_id, period_kind, period_start, channel_group, landing_page_hash)
);

-- GA4 by session source (chatgpt.com, google, ...), per day / week /
-- month. This is where AI-assistant traffic shows up - channel group
-- alone can't tell ChatGPT from any other referral. Same metrics as the
-- file-loaded ga4_daily_source, plus users.
CREATE TABLE IF NOT EXISTS ga4_by_source (
    client_id               INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    property_id             TEXT NOT NULL,
    period_kind             TEXT NOT NULL CHECK (period_kind IN ('day', 'week', 'month')),
    period_start            DATE NOT NULL,
    period_end              DATE GENERATED ALWAYS AS (CASE period_kind
                                WHEN 'day' THEN period_start
                                WHEN 'week' THEN period_start + 6
                                ELSE (period_start + interval '1 month' - interval '1 day')::date END) STORED,
    session_source          TEXT NOT NULL,
    sessions                BIGINT NOT NULL DEFAULT 0,
    engaged_sessions        BIGINT NOT NULL DEFAULT 0,
    total_users             BIGINT NOT NULL DEFAULT 0,
    engagement_rate         NUMERIC,    -- 0-1
    avg_engagement          NUMERIC,    -- seconds per session (userEngagementDuration / sessions)
    event_count             BIGINT NOT NULL DEFAULT 0,
    key_events              NUMERIC NOT NULL DEFAULT 0,
    session_key_event_rate  NUMERIC,    -- 0-1
    total_revenue           NUMERIC NOT NULL DEFAULT 0,
    is_partial              BOOLEAN NOT NULL DEFAULT false,
    run_id                  TEXT,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (period_kind <> 'week'  OR extract(isodow FROM period_start) = 1),
    CHECK (period_kind <> 'month' OR extract(day FROM period_start) = 1),
    PRIMARY KEY (client_id, period_kind, period_start, session_source)
);

-- GSC by query x page x device x country, per day / week / month. GSC
-- drops anonymized queries at this grain, so summing it UNDER-counts
-- clicks / impressions - headline numbers come from gsc_totals. The hash
-- is computed by Postgres (NULL dims = '').
CREATE TABLE IF NOT EXISTS gsc_by_query_page (
    client_id     INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    site_url      TEXT NOT NULL,
    period_kind   TEXT NOT NULL CHECK (period_kind IN ('day', 'week', 'month')),
    period_start  DATE NOT NULL,
    period_end    DATE GENERATED ALWAYS AS (CASE period_kind
                      WHEN 'day' THEN period_start
                      WHEN 'week' THEN period_start + 6
                      ELSE (period_start + interval '1 month' - interval '1 day')::date END) STORED,
    search_type   TEXT NOT NULL DEFAULT 'web',
    query         TEXT,
    page          TEXT,
    device        TEXT,
    country       TEXT,
    row_hash      TEXT GENERATED ALWAYS AS (md5(
                      coalesce(query, '') || '|' || coalesce(page, '') || '|' ||
                      coalesce(device, '') || '|' || coalesce(country, ''))) STORED,
    clicks        BIGINT NOT NULL DEFAULT 0,
    impressions   BIGINT NOT NULL DEFAULT 0,
    ctr           DOUBLE PRECISION,     -- 0-1 as the API returns it
    position      DOUBLE PRECISION,
    is_partial    BOOLEAN NOT NULL DEFAULT false,
    run_id        TEXT,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (period_kind <> 'week'  OR extract(isodow FROM period_start) = 1),
    CHECK (period_kind <> 'month' OR extract(day FROM period_start) = 1),
    PRIMARY KEY (client_id, period_kind, period_start, search_type, row_hash)
);
CREATE INDEX IF NOT EXISTS idx_gsc_by_query_page_page
    ON gsc_by_query_page (client_id, period_kind, page, period_start);

-- GSC totals with NO dimensions, per day / week / month - the numbers the
-- Search Console UI shows. Use this for clicks / impressions / CTR / position.
CREATE TABLE IF NOT EXISTS gsc_totals (
    client_id     INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    site_url      TEXT NOT NULL,
    period_kind   TEXT NOT NULL CHECK (period_kind IN ('day', 'week', 'month')),
    period_start  DATE NOT NULL,
    period_end    DATE GENERATED ALWAYS AS (CASE period_kind
                      WHEN 'day' THEN period_start
                      WHEN 'week' THEN period_start + 6
                      ELSE (period_start + interval '1 month' - interval '1 day')::date END) STORED,
    search_type   TEXT NOT NULL DEFAULT 'web',
    clicks        BIGINT NOT NULL DEFAULT 0,
    impressions   BIGINT NOT NULL DEFAULT 0,
    ctr           DOUBLE PRECISION,
    position      DOUBLE PRECISION,
    is_partial    BOOLEAN NOT NULL DEFAULT false,
    run_id        TEXT,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (period_kind <> 'week'  OR extract(isodow FROM period_start) = 1),
    CHECK (period_kind <> 'month' OR extract(day FROM period_start) = 1),
    PRIMARY KEY (client_id, period_kind, period_start, search_type)
);

-- Merchant Center: daily snapshot of products that are disapproved or not
-- eligible in at least one destination. A product missing from a day's
-- snapshot was fine that day. Weekly / monthly: gmc_disapproved_by_period.
CREATE TABLE IF NOT EXISTS gmc_disapproved_products (
    client_id      INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    account_id     TEXT NOT NULL,
    snapshot_date  DATE NOT NULL,
    product_id     TEXT NOT NULL,       -- e.g. online:en:US:SKU123
    offer_id       TEXT,
    title          TEXT,
    status         TEXT,                -- Merchant API aggregated status: NOT_ELIGIBLE_OR_DISAPPROVED | ELIGIBLE_LIMITED
    item_issues    JSONB NOT NULL DEFAULT '[]'::jsonb,
    run_id         TEXT,
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (client_id, snapshot_date, product_id)
);

-- Shopify: one row per order, upserted on order_id (orders change after
-- they're placed - refunds, fulfilment, cancellations). The referrer /
-- landing / UTM / app columns are what tell AI-assistant sales (ChatGPT
-- etc.) apart; customer_journey keeps the full customerJourneySummary.
-- Daily / weekly / monthly sales: shopify_sales_by_period.
CREATE TABLE IF NOT EXISTS shopify_orders (
    client_id            INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    shop                 TEXT NOT NULL,
    order_id             TEXT NOT NULL,     -- gid://shopify/Order/...
    order_name           TEXT,              -- e.g. #1001
    created_at           TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ,
    processed_at         TIMESTAMPTZ,
    cancelled_at         TIMESTAMPTZ,
    is_test              BOOLEAN,
    source_name          TEXT,
    app_name             TEXT,              -- order.app.name (e.g. Online Store, ChatGPT)
    sales_channel        TEXT,              -- channelInformation.channelDefinition.channelName
    currency             TEXT,
    financial_status     TEXT,
    fulfillment_status   TEXT,
    total_price          NUMERIC,
    current_total_price  NUMERIC,
    subtotal_price       NUMERIC,
    total_discounts      NUMERIC,
    total_tax            NUMERIC,
    total_shipping       NUMERIC,
    total_refunded       NUMERIC,
    referrer_url         TEXT,              -- last visit before the order
    landing_page_url     TEXT,
    utm_source           TEXT,
    utm_medium           TEXT,
    utm_campaign         TEXT,
    customer_journey     JSONB,
    run_id               TEXT,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (client_id, order_id)
);
CREATE INDEX IF NOT EXISTS shopify_orders_client_created_idx ON shopify_orders (client_id, created_at);

-- One row per client per sync run, so a gap in the tables above can be
-- explained (like ai_visibility_rejects does for AI visibility).
-- results: {"ga4": {"day": {"status", "rows", "from", "to", "error"},
--                   "week": {...}, "month": {...}}, "gsc": {...}, ...}
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id       TEXT NOT NULL,             -- n8n execution id
    client_id    INT NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    status       TEXT NOT NULL CHECK (status IN ('success', 'partial', 'failed', 'nothing_to_do')),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    results      JSONB,
    PRIMARY KEY (run_id, client_id)
);
CREATE INDEX IF NOT EXISTS pipeline_runs_finished_idx ON pipeline_runs (finished_at DESC);

-- True when an order came from an AI assistant. Matches the assistants'
-- own sites rather than any mention of a word, so gemini.com (a crypto
-- exchange) or claudes-kitchen.com don't count:
--   * referrer host is (a subdomain of) chatgpt.com, openai.com,
--     perplexity.ai, gemini.google.com, bard.google.com,
--     copilot.microsoft.com or claude.ai;
--   * or utm_source is exactly one of the assistants' names / domains;
--   * or the ordering app's name contains an assistant's name as a word
--     (e.g. ChatGPT agentic checkout).
-- Shared rule: use it anywhere AI-assistant sales are counted.
CREATE OR REPLACE FUNCTION is_ai_order(referrer_url TEXT, utm_source TEXT, app_name TEXT)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT coalesce(
               substring(lower(referrer_url) FROM '^(?:[a-z][a-z0-9+.-]*://)?([^/:?#@]+)')
               ~ '(^|\.)(chatgpt\.com|openai\.com|perplexity\.ai|gemini\.google\.com|bard\.google\.com|copilot\.microsoft\.com|claude\.ai)$',
               false)
        OR coalesce(lower(btrim(utm_source)) IN (
               'chatgpt', 'chatgpt.com', 'openai', 'openai.com', 'chat.openai.com',
               'perplexity', 'perplexity.ai', 'gemini', 'gemini.google.com',
               'copilot', 'copilot.microsoft.com', 'claude', 'claude.ai'), false)
        OR coalesce(app_name ~* '\m(chatgpt|openai|perplexity|copilot|gemini|claude)\M', false)
$$;

-- The two views below are dropped and re-created on every migrate:
-- CREATE OR REPLACE VIEW can't rename, remove or reorder columns, so
-- changing one would otherwise abort the whole migration. Nothing depends
-- on them; if something ever does, this DROP will say so.
DROP VIEW IF EXISTS shopify_sales_by_period;
DROP VIEW IF EXISTS gmc_disapproved_by_period;

-- Shopify sales per day / week / month, in the client's timezone (from
-- client_sync_config, else UTC), by the day the order was placed. Test
-- orders are left out. Cancelled orders are only counted in
-- cancelled_orders - every money column (sales, discounts, refunds)
-- leaves them out, so total_sales - refunded lines up with
-- current_total_sales. total_sales = what customers paid at checkout
-- (incl. tax and shipping); current_total_sales = after refunds and edits.
-- ai_* = orders where is_ai_order() is true.
CREATE VIEW shopify_sales_by_period AS
WITH o AS (
    SELECT o.client_id, o.currency, o.cancelled_at, o.total_price,
           o.current_total_price, o.total_discounts, o.total_refunded,
           (o.created_at AT TIME ZONE coalesce(s.timezone, 'UTC'))::date AS local_date,
           is_ai_order(o.referrer_url, o.utm_source, o.app_name) AS is_ai
    FROM shopify_orders o
    LEFT JOIN client_sync_config s ON s.client_id = o.client_id
    WHERE NOT coalesce(o.is_test, false) AND o.created_at IS NOT NULL
), p AS (
    SELECT 'day' AS period_kind, local_date AS period_start, local_date AS period_end, o.* FROM o
    UNION ALL
    SELECT 'week', date_trunc('week', local_date)::date, date_trunc('week', local_date)::date + 6, o.* FROM o
    UNION ALL
    SELECT 'month', date_trunc('month', local_date)::date,
           (date_trunc('month', local_date) + interval '1 month' - interval '1 day')::date, o.* FROM o
)
SELECT client_id, period_kind, period_start, period_end, currency,
       count(*) FILTER (WHERE cancelled_at IS NULL)                          AS orders,
       count(*) FILTER (WHERE cancelled_at IS NOT NULL)                      AS cancelled_orders,
       sum(total_price) FILTER (WHERE cancelled_at IS NULL)                  AS total_sales,
       sum(current_total_price) FILTER (WHERE cancelled_at IS NULL)          AS current_total_sales,
       sum(total_discounts) FILTER (WHERE cancelled_at IS NULL)              AS discounts,
       sum(total_refunded) FILTER (WHERE cancelled_at IS NULL)               AS refunded,
       count(*) FILTER (WHERE is_ai AND cancelled_at IS NULL)                AS ai_orders,
       sum(current_total_price) FILTER (WHERE is_ai AND cancelled_at IS NULL) AS ai_current_total_sales
FROM p
GROUP BY client_id, period_kind, period_start, period_end, currency;

-- Merchant Center problems per day / week / month, split by severity:
--   disapproved = NOT_ELIGIBLE_OR_DISAPPROVED (not shown at all somewhere),
--   limited     = ELIGIBLE_LIMITED (shown, but not in every country /
--                 placement) - a weaker problem, kept out of the
--                 disapproved count.
-- products_* = products with that status on at least one snapshot in the
-- period; *_at_end = on the period's last snapshot. A product that was
-- disapproved one day and limited another counts in both. snapshot_days
-- shows how many daily snapshots the period actually has.
CREATE VIEW gmc_disapproved_by_period AS
WITH p AS (
    SELECT 'day' AS period_kind, snapshot_date AS period_start, snapshot_date AS period_end, g.*
    FROM gmc_disapproved_products g
    UNION ALL
    SELECT 'week', date_trunc('week', snapshot_date)::date, date_trunc('week', snapshot_date)::date + 6, g.*
    FROM gmc_disapproved_products g
    UNION ALL
    SELECT 'month', date_trunc('month', snapshot_date)::date,
           (date_trunc('month', snapshot_date) + interval '1 month' - interval '1 day')::date, g.*
    FROM gmc_disapproved_products g
), l AS (
    SELECT p.*, max(snapshot_date) OVER (PARTITION BY client_id, period_kind, period_start) AS last_snapshot
    FROM p
)
SELECT client_id, period_kind, period_start, period_end,
       count(DISTINCT product_id) FILTER (WHERE status = 'NOT_ELIGIBLE_OR_DISAPPROVED') AS products_disapproved,
       count(DISTINCT product_id) FILTER (WHERE status = 'ELIGIBLE_LIMITED')            AS products_limited,
       count(DISTINCT product_id) FILTER (WHERE status = 'NOT_ELIGIBLE_OR_DISAPPROVED'
                                            AND snapshot_date = last_snapshot)          AS products_disapproved_at_end,
       count(DISTINCT product_id) FILTER (WHERE status = 'ELIGIBLE_LIMITED'
                                            AND snapshot_date = last_snapshot)          AS products_limited_at_end,
       count(DISTINCT product_id)                                         AS products_flagged,
       count(DISTINCT snapshot_date)                                      AS snapshot_days,
       max(snapshot_date)                                                 AS last_snapshot_date
FROM l
GROUP BY client_id, period_kind, period_start, period_end;

-- Dropping a view drops its grants, so give the n8n sync user (see README)
-- read access again after every re-create. Skipped if that user doesn't
-- exist yet.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'n8n_sync') THEN
        GRANT SELECT ON shopify_sales_by_period, gmc_disapproved_by_period TO n8n_sync;
    END IF;
END $$;

-- Convenience views for ad-hoc querying (psql / DB console). No app code
-- reads them. Copied from the live DB; CREATE OR REPLACE keeps re-runs safe
-- as long as the column list stays the same.
CREATE OR REPLACE VIEW v_ai_visibility AS
SELECT c.slug AS client,
       a.platform,
       a.check_date,
       left(a.query_text, 60) AS query_preview,
       a.query_text,
       round(a.visibility_score, 2) AS visibility_score,
       a.brand_position,
       a.total_brands,
       jsonb_array_length(a.mentions) AS mention_count,
       a.top_brand_attributes
FROM ai_visibility_checks a
JOIN clients c ON c.id = a.client_id;

CREATE OR REPLACE VIEW v_ai_visibility_summary AS
SELECT c.slug AS client,
       a.platform,
       count(*) AS queries_tested,
       round(avg(a.visibility_score), 1) AS avg_visibility,
       round(avg(a.brand_position), 1) AS avg_brand_position,
       max(a.check_date) AS last_checked
FROM ai_visibility_checks a
JOIN clients c ON c.id = a.client_id
GROUP BY c.slug, a.platform;

-- Snapshot tables taken before client merges / removals live in their own
-- schema so they stay out of the main table list (see README "Backup tables").
CREATE SCHEMA IF NOT EXISTS archive;
