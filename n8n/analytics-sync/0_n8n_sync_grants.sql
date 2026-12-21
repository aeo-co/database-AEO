-- Permissions for the n8n analytics sync user. Run as doadmin AFTER creating the user n8n_sync.
-- Safe to run again.
GRANT CONNECT ON DATABASE defaultdb TO n8n_sync;
GRANT USAGE ON SCHEMA public TO n8n_sync;
-- read the client list and the sync settings
GRANT SELECT ON clients, client_sync_config TO n8n_sync;
-- write the synced data and the run log
GRANT SELECT, INSERT, UPDATE, DELETE ON
  ga4_by_channel_page, ga4_by_source, gsc_by_query_page, gsc_totals,
  gmc_disapproved_products, shopify_orders, pipeline_runs
TO n8n_sync;
-- read-only: the views and the file-loaded GA4 table (for the comparison query)
GRANT SELECT ON shopify_sales_by_period, gmc_disapproved_by_period, ga4_daily_source TO n8n_sync;
