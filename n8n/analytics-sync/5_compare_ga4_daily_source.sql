-- Read-only comparison: ga4_by_source (day rows from the API) vs ga4_daily_source (file-loaded).
-- Only SELECTs. Compares every day that BOTH tables have for a client.
-- Optional: change the client filter in "params" (NULL = all clients).

-- ===== A. One line per client and overlapping day =====================================
WITH params AS (SELECT NULL::int AS only_client_id),
new AS (
  SELECT client_id, period_start AS day, session_source, sessions, engaged_sessions, engagement_rate,
         avg_engagement, event_count, key_events, session_key_event_rate, total_revenue, is_partial
  FROM ga4_by_source, params
  WHERE period_kind = 'day' AND (only_client_id IS NULL OR client_id = only_client_id)
),
old AS (
  SELECT client_id, day, session_source, sessions, engaged_sessions, engagement_rate, avg_engagement,
         session_events, event_count, key_events, session_key_event_rate, total_revenue, source_file
  FROM ga4_daily_source, params
  WHERE only_client_id IS NULL OR client_id = only_client_id
),
overlap AS (SELECT DISTINCT client_id, day FROM new INTERSECT SELECT DISTINCT client_id, day FROM old),
j AS (
  SELECT coalesce(n.client_id, o.client_id) AS client_id, coalesce(n.day, o.day) AS day, n, o
  FROM new n FULL JOIN old o USING (client_id, day, session_source)
  WHERE (coalesce(n.client_id, o.client_id), coalesce(n.day, o.day)) IN (SELECT client_id, day FROM overlap)
)
SELECT client_id, day,
       bool_or((n).is_partial)                                   AS api_day_still_partial,
       count(o) AS sources_in_file, count(n) AS sources_from_api,
       count(*) FILTER (WHERE n IS NULL)                         AS only_in_file,
       count(*) FILTER (WHERE o IS NULL)                         AS only_from_api,
       sum((o).sessions)      AS file_sessions,  sum((n).sessions)      AS api_sessions,
       round(100.0 * (sum((n).sessions) - sum((o).sessions)) / nullif(sum((o).sessions), 0), 2) AS sessions_diff_pct,
       sum((o).event_count)   AS file_events,    sum((n).event_count)   AS api_events,
       sum((o).key_events)    AS file_key_events, sum((n).key_events)   AS api_key_events,
       sum((o).total_revenue) AS file_revenue,   sum((n).total_revenue) AS api_revenue,
       string_agg(DISTINCT (o).source_file, ', ') AS source_files
FROM j GROUP BY client_id, day ORDER BY client_id, day DESC;

-- ===== B. Every source row that differs, on the overlapping days ======================
-- Counts must match exactly; rates/averages within a small tolerance (rounding in exports).
-- engagement_rate / session_key_event_rate in ga4_by_source are 0-1; if the file used percent
-- (0-100), the *_scale column says so.
WITH params AS (SELECT NULL::int AS only_client_id),
new AS (
  SELECT client_id, period_start AS day, session_source, sessions, engaged_sessions, engagement_rate,
         avg_engagement, event_count, key_events, session_key_event_rate, total_revenue,
         event_count::numeric / nullif(sessions, 0) AS session_events
  FROM ga4_by_source, params
  WHERE period_kind = 'day' AND (only_client_id IS NULL OR client_id = only_client_id)
),
old AS (
  SELECT g.* FROM ga4_daily_source g, params
  WHERE only_client_id IS NULL OR g.client_id = only_client_id
),
overlap AS (SELECT DISTINCT client_id, day FROM new INTERSECT SELECT DISTINCT client_id, day FROM old)
SELECT coalesce(n.client_id, o.client_id) AS client_id, coalesce(n.day, o.day) AS day,
       coalesce(n.session_source, o.session_source) AS session_source,
       CASE WHEN n.session_source IS NULL THEN 'only in file'
            WHEN o.session_source IS NULL THEN 'only from API' ELSE 'differs' END AS what,
       o.sessions AS file_sessions, n.sessions AS api_sessions,
       o.engaged_sessions AS file_engaged, n.engaged_sessions AS api_engaged,
       o.engagement_rate AS file_eng_rate, round(n.engagement_rate, 4) AS api_eng_rate,
       CASE WHEN o.engagement_rate > 1 THEN 'file looks like percent' END AS eng_rate_scale,
       o.avg_engagement AS file_avg_eng_s, round(n.avg_engagement, 2) AS api_avg_eng_s,
       o.session_events AS file_events_per_session, round(n.session_events, 2) AS api_events_per_session,
       o.event_count AS file_events, n.event_count AS api_events,
       o.key_events AS file_key_events, n.key_events AS api_key_events,
       o.session_key_event_rate AS file_ke_rate, round(n.session_key_event_rate, 4) AS api_ke_rate,
       o.total_revenue AS file_revenue, n.total_revenue AS api_revenue
FROM new n FULL JOIN old o USING (client_id, day, session_source)
WHERE (coalesce(n.client_id, o.client_id), coalesce(n.day, o.day)) IN (SELECT client_id, day FROM overlap)
  AND (   n.session_source IS NULL OR o.session_source IS NULL
       OR n.sessions         IS DISTINCT FROM o.sessions
       OR n.engaged_sessions IS DISTINCT FROM o.engaged_sessions
       OR n.event_count      IS DISTINCT FROM o.event_count
       OR n.key_events       IS DISTINCT FROM o.key_events
       OR abs(coalesce(n.total_revenue, 0) - coalesce(o.total_revenue, 0)) > 0.01
       OR abs(coalesce(n.engagement_rate, 0) - coalesce(CASE WHEN o.engagement_rate > 1 THEN o.engagement_rate / 100 ELSE o.engagement_rate END, 0)) > 0.0005
       OR abs(coalesce(n.session_key_event_rate, 0) - coalesce(CASE WHEN o.session_key_event_rate > 1 THEN o.session_key_event_rate / 100 ELSE o.session_key_event_rate END, 0)) > 0.0005
       OR abs(coalesce(n.avg_engagement, 0) - coalesce(o.avg_engagement, 0)) > 0.5
       OR abs(coalesce(n.session_events, 0) - coalesce(o.session_events, 0)) > 0.01)
ORDER BY 1, 2 DESC, abs(coalesce(n.sessions, 0) - coalesce(o.sessions, 0)) DESC, 3;
