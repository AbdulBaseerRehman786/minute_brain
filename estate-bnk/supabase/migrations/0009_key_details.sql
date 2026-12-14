-- Key details shown on each listing: which way it faces, location features,
-- road width and paperwork status. All public (shown on the website).
alter table public.listings
  add column if not exists facing text,
  add column if not exists features text[] not null default '{}',
  add column if not exists road_width text,
  add column if not exists paperwork text;
