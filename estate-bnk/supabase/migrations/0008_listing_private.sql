-- Private details of a listing that the public must never see (e.g. the plot number).
-- Kept in a separate table because visitors can read every column of a published listing.
-- Only logged-in team members can read it; only the listing's owner or an admin can change it.

create table public.listing_private (
  listing_id uuid primary key references public.listings (id) on delete cascade,
  plot_no    text,
  updated_at timestamptz not null default now()
);

alter table public.listing_private enable row level security;

revoke all on public.listing_private from anon, public;
grant select, insert, update, delete on public.listing_private to authenticated;
grant all on public.listing_private to service_role;

create policy "listing_private: team can read" on public.listing_private
  for select to authenticated using (true);
create policy "listing_private: owner manages" on public.listing_private
  for all to authenticated
  using (exists (select 1 from public.listings l where l.id = listing_id
                 and (public.is_admin() or l.broker_id = public.my_broker_id())))
  with check (exists (select 1 from public.listings l where l.id = listing_id
                 and (public.is_admin() or l.broker_id = public.my_broker_id())));
