-- Fill client_sync_config, one block per client, exactly as specified.
-- Runs in ONE transaction: if any slug matches no client, it stops with an error and writes nothing.
-- Replace the placeholder values (send me the details and I'll fill this in for you).
BEGIN;

-- ---- client 1 ---------------------------------------------------------------------------
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM clients WHERE slug = 'example-slug') THEN
    RAISE EXCEPTION 'No client with slug example-slug: nothing was written';
  END IF;
END $$;

INSERT INTO client_sync_config (client_id, timezone, enabled_sources, ga4_property_id,
  gsc_property_url, gmc_account_id, shopify_shop_subdomain, shopify_secret_ref, backfill_from)
SELECT id, 'America/New_York', ARRAY['ga4','gsc'], '123456789', 'sc-domain:example.com',
  NULL, NULL, NULL, '2026-01-01' FROM clients WHERE slug = 'example-slug'
ON CONFLICT (client_id) DO UPDATE SET timezone = EXCLUDED.timezone,
  enabled_sources = EXCLUDED.enabled_sources, ga4_property_id = EXCLUDED.ga4_property_id,
  gsc_property_url = EXCLUDED.gsc_property_url, gmc_account_id = EXCLUDED.gmc_account_id,
  shopify_shop_subdomain = EXCLUDED.shopify_shop_subdomain,
  shopify_secret_ref = EXCLUDED.shopify_secret_ref, backfill_from = EXCLUDED.backfill_from,
  updated_at = now();

-- ---- copy the DO block + INSERT for each further client --------------------------------

COMMIT;

-- Check what was written:
SELECT c.slug, s.* FROM client_sync_config s JOIN clients c ON c.id = s.client_id ORDER BY c.slug;
