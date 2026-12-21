# Test report: Multi-Client Analytics Sync

n8n 1.123.105, Postgres 16 replica of the described schema (period_kind as ENUM, run_id BIGINT, generated period_end/landing_page_hash/row_hash, Monday/1st checks), all writes as a restricted n8n_sync role. APIs: local mock shaped like GA4 Data/Admin, Search Console, Merchant API v1, Shopify Admin GraphQL 2026-10 and the client-credentials grant. Real Google/Shopify calls not made (no access from the sandbox).

## Test client: last 3 days, last full week, last full month (+ GMC snapshot, Shopify)
```
           tbl            |  period_kind   | rows  | partial_rows | first_period_start | last_period_end 
--------------------------+----------------+-------+--------------+--------------------+-----------------
 ga4_by_channel_page      | day            |    48 |           16 | 2026-12-07         | 2026-12-09
 ga4_by_channel_page      | month          |    16 |            0 | 2026-11-01         | 2026-11-30
 ga4_by_channel_page      | week           |    16 |            0 | 2026-11-30         | 2026-12-06
 ga4_by_source            | day            |    15 |            5 | 2026-12-07         | 2026-12-09
 ga4_by_source            | month          |     5 |            0 | 2026-11-01         | 2026-11-30
 ga4_by_source            | week           |     5 |            0 | 2026-11-30         | 2026-12-06
 gmc_disapproved_products | day (snapshot) |     3 |            0 | 2026-12-10         | 2026-12-10
 gsc_by_query_page        | day            |    60 |           40 | 2026-12-07         | 2026-12-09
 gsc_by_query_page        | month          | 25010 |            0 | 2026-11-01         | 2026-11-30
 gsc_by_query_page        | week           |    20 |            0 | 2026-11-30         | 2026-12-06
 gsc_totals               | day            |     3 |            2 | 2026-12-07         | 2026-12-09
 gsc_totals               | month          |     1 |            0 | 2026-11-01         | 2026-11-30
 gsc_totals               | week           |     1 |            0 | 2026-11-30         | 2026-12-06
 shopify_orders           | (incremental)  |    95 |            0 | 2026-12-09         | 2026-12-09
(14 rows)

```

## Check queries after two scheduled-style runs
```
--- 1. SELECT * FROM pipeline_runs ORDER BY finished_at DESC LIMIT 20 (results column shortened here)
 run_id | client_id |    status     |         started_at         |        finished_at         |                                                    results                                                     
--------+-----------+---------------+----------------------------+----------------------------+----------------------------------------------------------------------------------------------------------------
     31 |         3 | nothing_to_do | 2026-12-11 01:32:23.214+05 | 2026-12-11 01:32:23.261+05 | {"gmc": {"reason": "gmc_account_id is empty", "status": "skipped"}}
     31 |         2 | partial       | 2026-12-11 01:32:21.821+05 | 2026-12-11 01:32:23.151+05 | {"ga4": {"day": {"to": "2026-12-10", "from": "2026-09-12", "jobs": 8, "mode": "backfill", "rows": 0, "error": 
     31 |         1 | success       | 2026-12-11 01:32:19.448+05 | 2026-12-11 01:32:21.761+05 | {"ga4": {"day": {"to": "2026-12-09", "from": "2026-12-06", "jobs": 2, "mode": "daily", "rows": 84, "error": nu
     25 |         3 | nothing_to_do | 2026-12-11 01:32:10.878+05 | 2026-12-11 01:32:10.928+05 | {"gmc": {"reason": "gmc_account_id is empty", "status": "skipped"}}
     25 |         2 | partial       | 2026-12-11 01:31:41.385+05 | 2026-12-11 01:32:10.816+05 | {"ga4": {"day": {"to": "2026-12-10", "from": "2026-09-12", "jobs": 8, "mode": "backfill", "rows": 0, "error": 
     25 |         1 | success       | 2026-12-11 01:31:38.809+05 | 2026-12-11 01:31:41.323+05 | {"ga4": {"day": {"to": "2026-12-09", "from": "2026-12-06", "jobs": 2, "mode": "daily", "rows": 84, "error": nu
     23 |         1 | success       | 2026-12-11 01:31:04.459+05 | 2026-12-11 01:31:18.102+05 | {"ga4": {"month": {"to": "2026-11-30", "from": "2026-11-01", "jobs": 2, "mode": "manual", "rows": 21, "error":
     21 |         1 | success       | 2026-12-11 01:30:55.121+05 | 2026-12-11 01:30:55.895+05 | {"ga4": {"week": {"to": "2026-12-06", "from": "2026-11-30", "jobs": 2, "mode": "manual", "rows": 21, "error": 
     18 |         1 | success       | 2026-12-11 01:30:37.392+05 | 2026-12-11 01:30:46.835+05 | {"ga4": {"day": {"to": "2026-12-09", "from": "2026-12-07", "jobs": 2, "mode": "manual", "rows": 63, "error": n
(9 rows)

--- 2. gsc_totals
 client_id | period_kind |    max     | count 
-----------+-------------+------------+-------
         1 | day         | 2026-12-09 |     8
         1 | week        | 2026-12-07 |     2
         1 | month       | 2026-12-01 |     2
         2 | day         | 2026-12-08 |    89
         2 | week        | 2026-12-07 |    13
         2 | month       | 2026-12-01 |     3
(6 rows)

--- 3. ga4_by_source
 client_id | period_kind |    max     | count 
-----------+-------------+------------+-------
         1 | day         | 2026-12-09 |    20
         1 | week        | 2026-12-07 |    10
         1 | month       | 2026-12-01 |    10
(3 rows)

--- 4. shopify_sales_by_period (local stand-in view)
 client_id | period_kind | period_start | orders | net_sales | refunded 
-----------+-------------+--------------+--------+-----------+----------
         1 | week        | 2026-12-07   |     28 |      2800 |      300
         1 | week        | 2026-11-30   |     61 |      6100 |      650
(2 rows)

--- 5. gmc_disapproved_by_period (local stand-in view)
 client_id | period_kind | period_start | products_disapproved_at_some_point | last_snapshot 
-----------+-------------+--------------+------------------------------------+---------------
         1 | week        | 2026-12-07   |                                  3 | 2026-12-10
(1 row)

```
