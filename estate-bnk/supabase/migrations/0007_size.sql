-- The forms now ask what size of plot/house someone wants instead of their budget.
alter table public.leads add column if not exists size_wanted text;
