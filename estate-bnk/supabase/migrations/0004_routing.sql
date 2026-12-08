-- Lead routing (Phase 1, Step 3)
--
-- Every lead gets "categories" (plots, residential, commercial, industrial,
-- rentals, overseas), worked out by the website from the visitor's answers.
-- route_lead() then picks a broker:
--   1. Specialists for the property type who ALSO cover that specific area
--      (e.g. a Bahria Town specialist for a Bahria Town lead)
--   2. Specialists for the property type who work in any area
--   3. Backup brokers ("specialises in everything")
--   4. Nobody → stays unassigned = the admin queue
-- Within each group it rotates fairly: whoever was assigned longest ago goes next.
-- Admins change brokers' tags, areas, backup and active flags in the dashboard.

alter table public.brokers
  add column is_backup boolean not null default false;

comment on column public.brokers.property_types is
  'Routing tags: plots, residential, commercial, industrial, rentals, overseas';
comment on column public.brokers.areas is
  'Empty = works all areas. Otherwise this broker only receives leads in these areas.';
comment on column public.brokers.is_backup is
  'Receives leads only when no specialist matches (instead of the admin queue).';

alter table public.leads
  add column categories text[] not null default '{}';

create function public.route_lead(p_lead_id uuid) returns uuid
language plpgsql security definer set search_path = '' as $$
declare
  l      public.leads;
  chosen uuid;
  rule   text;
begin
  -- One routing decision at a time, so the rotation stays fair.
  perform pg_advisory_xact_lock(hashtext('estate_bnk_route_lead'));

  select * into l from public.leads where id = p_lead_id for update;
  if not found then
    return null;
  end if;
  if l.assigned_broker_id is not null then
    return l.assigned_broker_id;
  end if;

  -- 1. Type + specific area
  select b.id into chosen
    from public.brokers b
   where b.active and not b.is_backup
     and b.property_types && l.categories
     and cardinality(b.areas) > 0 and b.areas && l.areas
   order by b.last_assigned_at asc nulls first, b.created_at
   limit 1;
  rule := 'type_and_area';

  -- 2. Type, any area
  if chosen is null then
    select b.id into chosen
      from public.brokers b
     where b.active and not b.is_backup
       and b.property_types && l.categories
       and cardinality(b.areas) = 0
     order by b.last_assigned_at asc nulls first, b.created_at
     limit 1;
    rule := 'type';
  end if;

  -- 3. Backup brokers
  if chosen is null then
    select b.id into chosen
      from public.brokers b
     where b.active and b.is_backup
       and (cardinality(b.areas) = 0 or b.areas && l.areas)
     order by b.last_assigned_at asc nulls first, b.created_at
     limit 1;
    rule := 'backup';
  end if;

  -- 4. Admin queue
  if chosen is null then
    insert into public.lead_events (lead_id, type, detail)
    values (l.id, 'unassigned', jsonb_build_object('reason', 'No matching broker: admin queue'));
    return null;
  end if;

  update public.brokers set last_assigned_at = now() where id = chosen;
  update public.leads set assigned_broker_id = chosen, assigned_at = now() where id = l.id;
  insert into public.lead_events (lead_id, type, detail)
  values (l.id, 'assigned', jsonb_build_object('broker_id', chosen, 'rule', rule));

  return chosen;
end;
$$;

-- Only the website's server may run routing.
revoke execute on function public.route_lead(uuid) from public, anon, authenticated;
grant execute on function public.route_lead(uuid) to service_role;

-- When a lead first moves on from "new", record when the broker made contact
-- (this stops the response timer) and keep a history entry of every status change.
create function public.track_lead_status() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  if new.status is distinct from old.status then
    if old.status = 'new' and new.contacted_at is null then
      new.contacted_at = now();
    end if;
    insert into public.lead_events (lead_id, actor_id, type, detail)
    values (new.id, auth.uid(), 'status_changed',
            jsonb_build_object('from', old.status, 'to', new.status));
  end if;
  if new.assigned_broker_id is distinct from old.assigned_broker_id and old.assigned_broker_id is not null then
    insert into public.lead_events (lead_id, actor_id, type, detail)
    values (new.id, auth.uid(), 'reassigned',
            jsonb_build_object('from', old.assigned_broker_id, 'to', new.assigned_broker_id));
    new.assigned_at = now();
    new.reminder_sent_at = null;
    new.escalated_at = null;
  end if;
  return new;
end;
$$;

revoke execute on function public.track_lead_status() from public, anon, authenticated;

create trigger leads_track_status before update on public.leads
  for each row execute function public.track_lead_status();

-- Who to alert when a lead is unassigned or a broker hasn't responded.
-- (WhatsApp numbers / emails of admins; editable in the dashboard later.)
insert into public.settings (key, value) values
  ('admin_alert_whatsapp', '[]'),
  ('admin_alert_email', '[]')
on conflict (key) do nothing;
