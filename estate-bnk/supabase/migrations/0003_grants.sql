-- Table permissions. Newer Supabase projects don't grant these automatically.
-- The website's server (secret key = service_role) may do anything.
grant usage on schema public to service_role, authenticated;
grant all on public.profiles, public.brokers, public.leads, public.lead_events,
             public.lead_notes, public.settings to service_role;
-- Logged-in team members: the Row Level Security rules in 0001 decide which rows.
grant select, insert, update, delete on public.profiles, public.brokers, public.leads,
             public.lead_events, public.lead_notes, public.settings to authenticated;
-- Visitors who aren't logged in (anon): no access at all (nothing granted).
