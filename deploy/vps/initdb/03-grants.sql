-- Runs once, after db/schema_v3.sql and db/migrate_partner_links.sql.
-- Supabase grants these by default; plain Postgres does not.

GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;

-- The pipeline owns every table, sequence and function in public.
GRANT ALL ON ALL TABLES IN SCHEMA public TO service_role;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO service_role;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO service_role;

-- schema_v3.sql grants public reads of cities and city_reports. partner_links
-- relied on Supabase's default anon grant; its RLS policy limits it to enabled rows.
GRANT SELECT ON public.partner_links TO anon, authenticated;

NOTIFY pgrst, 'reload schema';
