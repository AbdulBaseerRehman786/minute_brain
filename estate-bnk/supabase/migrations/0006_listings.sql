-- Listings (Phase 1, Step 5)
--
-- Any broker can add and edit their own listings from their phone; admins can
-- edit all. Visitors can see published listings. Every listing shows
-- "Last updated", and listings not updated for `listing_stale_days` are
-- flagged to the broker who owns them.

create table public.listings (
  id                uuid primary key default gen_random_uuid(),
  created_at        timestamptz not null default now(),
  updated_at        timestamptz not null default now(),   -- shown as "Last updated"
  broker_id         uuid references public.brokers (id) on delete set null,  -- owner

  listing_type      text not null check (listing_type in ('sale', 'rent')),
  property_type     text not null check (property_type in ('plot', 'house', 'apartment', 'commercial', 'industrial')),
  area              text not null,           -- e.g. DHA Phase 8, Clifton
  phase_block       text,                    -- e.g. Zone A, Block 5, Street 12
  size_value        numeric(10, 2),
  size_unit         text check (size_unit in ('sq yd', 'kanal', 'sq ft')),
  bedrooms          smallint check (bedrooms between 0 and 20),
  bathrooms         smallint check (bathrooms between 0 and 20),
  price_pkr         bigint check (price_pkr > 0),  -- null = "price on request"
  title             text not null,
  description       text,
  status            text not null default 'available'
                    check (status in ('available', 'under_offer', 'sold')),
  published         boolean not null default true
);

create index listings_public_idx on public.listings (published, status, updated_at desc);
create index listings_broker_idx on public.listings (broker_id);

create trigger listings_touch before update on public.listings
  for each row execute function public.touch_updated_at();

create table public.listing_photos (
  id          uuid primary key default gen_random_uuid(),
  listing_id  uuid not null references public.listings (id) on delete cascade,
  path        text not null,          -- full-size photo in storage
  thumb_path  text not null,          -- small version for cards
  sort        smallint not null default 0,
  created_at  timestamptz not null default now()
);

create index listing_photos_listing_idx on public.listing_photos (listing_id, sort);

-- Adding/removing photos counts as an update to the listing.
create function public.touch_listing_from_photo() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  update public.listings set updated_at = now()
   where id = coalesce(new.listing_id, old.listing_id);
  return null;
end;
$$;
revoke execute on function public.touch_listing_from_photo() from public, anon, authenticated;

create trigger listing_photos_touch after insert or delete on public.listing_photos
  for each row execute function public.touch_listing_from_photo();

-- Brokers can't hand their listing to someone else; admins can.
create function public.guard_listing_owner() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  if auth.uid() is not null and not public.is_admin()
     and new.broker_id is distinct from old.broker_id then
    raise exception 'Only admins can change who owns a listing';
  end if;
  return new;
end;
$$;
revoke execute on function public.guard_listing_owner() from public, anon, authenticated;

create trigger listings_guard_owner before update on public.listings
  for each row execute function public.guard_listing_owner();

-- ---------- Security rules ----------

alter table public.listings enable row level security;
alter table public.listing_photos enable row level security;

grant select on public.listings, public.listing_photos to anon;
grant select, insert, update, delete on public.listings, public.listing_photos to authenticated;
grant all on public.listings, public.listing_photos to service_role;

-- Visitors: published listings only.
create policy "listings: public can read published" on public.listings
  for select to anon using (published);
create policy "listing_photos: public can read published" on public.listing_photos
  for select to anon
  using (exists (select 1 from public.listings l where l.id = listing_id and l.published));

-- Team: everyone logged in can see all listings (to help clients), but only
-- edit their own; admins edit everything.
create policy "listings: team can read" on public.listings
  for select to authenticated using (true);
create policy "listings: add own" on public.listings
  for insert to authenticated
  with check (public.is_admin() or broker_id = public.my_broker_id());
create policy "listings: edit own" on public.listings
  for update to authenticated
  using (public.is_admin() or broker_id = public.my_broker_id())
  with check (public.is_admin() or broker_id = public.my_broker_id());
create policy "listings: delete own" on public.listings
  for delete to authenticated
  using (public.is_admin() or broker_id = public.my_broker_id());

create policy "listing_photos: team can read" on public.listing_photos
  for select to authenticated using (true);
create policy "listing_photos: manage own" on public.listing_photos
  for all to authenticated
  using (exists (select 1 from public.listings l where l.id = listing_id
                 and (public.is_admin() or l.broker_id = public.my_broker_id())))
  with check (exists (select 1 from public.listings l where l.id = listing_id
                 and (public.is_admin() or l.broker_id = public.my_broker_id())));

-- ---------- Photo storage ----------
-- Public bucket (photos are meant to be seen), JPEG/WebP only, max 5 MB each.
-- Files live under "<listing id>/…"; only the listing's owner (or an admin) can add or remove them.

insert into storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
values ('listing-photos', 'listing-photos', true, 5242880, array['image/jpeg', 'image/webp'])
on conflict (id) do nothing;

create function public.can_edit_listing(p_listing text) returns boolean
language sql stable security definer set search_path = '' as $$
  select exists (
    select 1 from public.listings l
     where l.id::text = p_listing
       and (public.is_admin() or l.broker_id = public.my_broker_id())
  );
$$;
revoke execute on function public.can_edit_listing(text) from public, anon;
grant execute on function public.can_edit_listing(text) to authenticated;

create policy "listing photos: owner can upload" on storage.objects
  for insert to authenticated
  with check (bucket_id = 'listing-photos' and public.can_edit_listing((storage.foldername(name))[1]));
create policy "listing photos: owner can delete" on storage.objects
  for delete to authenticated
  using (bucket_id = 'listing-photos' and public.can_edit_listing((storage.foldername(name))[1]));

-- Leads can now point at the listing they asked about.
alter table public.leads
  add column listing_id uuid references public.listings (id) on delete set null;
