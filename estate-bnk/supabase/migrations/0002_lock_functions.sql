-- Lock down internal functions (flagged by Supabase's security check).
-- Trigger functions: nobody may call them directly.
revoke execute on function public.handle_new_user() from public, anon, authenticated;
revoke execute on function public.log_lead_created() from public, anon, authenticated;
-- Security-rule helpers: only logged-in users need them (they only reveal the caller's own role).
revoke execute on function public.is_admin() from public, anon;
revoke execute on function public.my_broker_id() from public, anon;
grant execute on function public.is_admin() to authenticated;
grant execute on function public.my_broker_id() to authenticated;
