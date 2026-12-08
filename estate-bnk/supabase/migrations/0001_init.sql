-- Estate BNK: initial database (Phase 1, Step 2)
--
-- Tables: profiles (logins + role), brokers (specialties for routing), leads,
-- lead_events (history), lead_notes (notes + follow-up reminders), settings.
--
-- Security: Row Level Security is ON for every table. With no matching rule,
-- access is denied. The website's server inserts leads using the secret key;
-- logged-in admins see everything, and brokers see only leads assigned to them.

-- ---------- Types ----------

create type public.app_role as enum ('admin', 'broker');

create type public.lead_status as enum (
  'new', 'contacted', 'viewing', 'negotiation', 'closed_won', 'closed_lost'
);

-- ---------- Profiles (one per login) ----------

create table public.profiles (
  id          uuid primary key references auth.users (id) on delete cascade,
  full_name   text,
  role        public.app_role not null default 'broker',
  created_at  timestamptz not null default now()
);

-- New logins get a profile automatically, as a broker. Admins are promoted manually.
create function public.handle_new_user() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  insert into public.profiles (id, full_name)
  values (new.id, coalesce(new.raw_user_meta_data ->> 'full_name', new.email));
  return new;
end;
$$;

create trigger on_auth_user_created
  after insert on auth.users
  for each row execute function public.handle_new_user();

-- ---------- Brokers ----------

create table public.brokers (
  id                uuid primary key default gen_random_uuid(),
  profile_id        uuid unique references public.profiles (id) on delete set null,
  full_name         text not null,
  email             text,
  whatsapp          text,
  -- Specialty tags used for routing:
  --   plots, residential, commercial, industrial, rentals, overseas
  property_types    text[] not null default '{}',
  areas             text[] not null default '{}',
  active            boolean not null default true,
  last_assigned_at  timestamptz,           -- for fair round-robin
  created_at        timestamptz not null default now()
);

-- ---------- Helper functions for security rules ----------

create function public.is_admin() returns boolean
language sql stable security definer set search_path = '' as $$
  select exists (
    select 1 from public.profiles where id = auth.uid() and role = 'admin'
  );
$$;

create function public.my_broker_id() returns uuid
language sql stable security definer set search_path = '' as $$
  select id from public.brokers where profile_id = auth.uid() limit 1;
$$;

-- ---------- Leads ----------

create table public.leads (
  id                  uuid primary key default gen_random_uuid(),
  created_at          timestamptz not null default now(),
  updated_at          timestamptz not null default now(),
  status              public.lead_status not null default 'new',

  -- Who
  name                text not null,
  phone               text not null,
  email               text,
  country             text,

  -- What they want (pulled out of the answers so we can route and report on them)
  bucket              text not null,
  intent              text,              -- buy / sell / rent / rent out / invest / manage
  property_types      text[] not null default '{}',
  areas               text[] not null default '{}',
  budget              text,
  timeline            text,
  answers             jsonb not null default '{}',   -- every answer, exactly as given

  -- Where it came from
  source_channel      text not null,     -- form, chatbot, valuation, whatsapp, other
  source_page         text,
  referrer            text,
  utm_source          text,
  utm_medium          text,
  utm_campaign        text,

  -- Routing and follow-up
  assigned_broker_id  uuid references public.brokers (id) on delete set null,
  assigned_at         timestamptz,
  contacted_at        timestamptz,
  reminder_sent_at    timestamptz,
  escalated_at        timestamptz
);

create index leads_created_at_idx on public.leads (created_at desc);
create index leads_status_idx on public.leads (status);
create index leads_assigned_idx on public.leads (assigned_broker_id);
create index leads_bucket_idx on public.leads (bucket);

create function public.touch_updated_at() returns trigger
language plpgsql set search_path = '' as $$
begin
  new.updated_at = now();
  return new;
end;
$$;

create trigger leads_touch before update on public.leads
  for each row execute function public.touch_updated_at();

-- ---------- Lead history and notes ----------

create table public.lead_events (
  id          uuid primary key default gen_random_uuid(),
  lead_id     uuid not null references public.leads (id) on delete cascade,
  created_at  timestamptz not null default now(),
  actor_id    uuid references public.profiles (id) on delete set null,  -- null = the system
  type        text not null,   -- created, assigned, status_changed, reminder_sent, escalated, reassigned
  detail      jsonb not null default '{}'
);

create index lead_events_lead_idx on public.lead_events (lead_id, created_at);

create table public.lead_notes (
  id            uuid primary key default gen_random_uuid(),
  lead_id       uuid not null references public.leads (id) on delete cascade,
  author_id     uuid references public.profiles (id) on delete set null,
  body          text not null,
  follow_up_at  timestamptz,   -- optional reminder
  created_at    timestamptz not null default now()
);

create index lead_notes_lead_idx on public.lead_notes (lead_id, created_at);

-- Every new lead gets a "created" history entry automatically.
create function public.log_lead_created() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  insert into public.lead_events (lead_id, type, detail)
  values (new.id, 'created', jsonb_build_object('channel', new.source_channel, 'bucket', new.bucket));
  return new;
end;
$$;

create trigger leads_log_created after insert on public.leads
  for each row execute function public.log_lead_created();

-- ---------- Settings (editable by admins from the dashboard later) ----------

create table public.settings (
  key         text primary key,
  value       jsonb not null,
  updated_at  timestamptz not null default now()
);

insert into public.settings (key, value) values
  ('response_timer_minutes', '30'),        -- remind broker if not contacted within this time
  ('escalate_after_minutes', '60'),        -- then notify an admin
  ('listing_stale_days', '30');            -- flag listings not updated for this long

-- ---------- Row Level Security ----------

alter table public.profiles    enable row level security;
alter table public.brokers     enable row level security;
alter table public.leads       enable row level security;
alter table public.lead_events enable row level security;
alter table public.lead_notes  enable row level security;
alter table public.settings    enable row level security;

-- Profiles: you can see yourself; admins see and manage everyone.
create policy "profiles: read own or admin" on public.profiles
  for select to authenticated using (id = auth.uid() or public.is_admin());
create policy "profiles: admin update" on public.profiles
  for update to authenticated using (public.is_admin()) with check (public.is_admin());

-- Brokers: any logged-in team member can see the team; only admins change it.
create policy "brokers: team can read" on public.brokers
  for select to authenticated using (true);
create policy "brokers: admin manage" on public.brokers
  for all to authenticated using (public.is_admin()) with check (public.is_admin());

-- Leads: admins see everything; brokers see and update only their own leads.
-- (New leads are inserted by the website's server, which uses the secret key.)
create policy "leads: admin or assigned broker can read" on public.leads
  for select to authenticated
  using (public.is_admin() or assigned_broker_id = public.my_broker_id());
create policy "leads: admin or assigned broker can update" on public.leads
  for update to authenticated
  using (public.is_admin() or assigned_broker_id = public.my_broker_id())
  with check (public.is_admin() or assigned_broker_id = public.my_broker_id());
create policy "leads: admin can delete" on public.leads
  for delete to authenticated using (public.is_admin());

-- History and notes follow the lead: if you can see the lead, you can see these.
create policy "lead_events: read if lead visible" on public.lead_events
  for select to authenticated
  using (exists (select 1 from public.leads l where l.id = lead_id));
create policy "lead_events: add own if lead visible" on public.lead_events
  for insert to authenticated
  with check (actor_id = auth.uid() and exists (select 1 from public.leads l where l.id = lead_id));

create policy "lead_notes: read if lead visible" on public.lead_notes
  for select to authenticated
  using (exists (select 1 from public.leads l where l.id = lead_id));
create policy "lead_notes: add own if lead visible" on public.lead_notes
  for insert to authenticated
  with check (author_id = auth.uid() and exists (select 1 from public.leads l where l.id = lead_id));
create policy "lead_notes: edit own" on public.lead_notes
  for update to authenticated using (author_id = auth.uid()) with check (author_id = auth.uid());

-- Settings: team can read; only admins change them.
create policy "settings: team can read" on public.settings
  for select to authenticated using (true);
create policy "settings: admin manage" on public.settings
  for all to authenticated using (public.is_admin()) with check (public.is_admin());

-- Nobody who isn't logged in can read or write any of these tables directly.
revoke all on public.profiles, public.brokers, public.leads, public.lead_events,
              public.lead_notes, public.settings from anon;
