-- Plot / property dimensions in feet, e.g. "120 × 150 ft". Public.
alter table public.listings add column if not exists dimensions text;
