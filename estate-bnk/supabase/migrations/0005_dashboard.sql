-- Dashboard (Phase 1, Step 4)

-- Follow-up reminders on notes can be ticked off.
alter table public.lead_notes
  add column follow_up_done boolean not null default false;

create index lead_notes_follow_up_idx on public.lead_notes (follow_up_at)
  where follow_up_at is not null and not follow_up_done;

-- Brokers may update their own leads (status etc.) but only admins may move a
-- lead to another broker or change the client's details.
create function public.guard_lead_update() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  -- auth.uid() is null for the website's server (secret key): always allowed.
  if auth.uid() is not null and not public.is_admin() then
    if new.assigned_broker_id is distinct from old.assigned_broker_id
       or new.name is distinct from old.name
       or new.phone is distinct from old.phone
       or new.bucket is distinct from old.bucket
       or new.source_channel is distinct from old.source_channel
       or new.created_at is distinct from old.created_at then
      raise exception 'Only admins can reassign leads or change client details';
    end if;
  end if;
  return new;
end;
$$;

revoke execute on function public.guard_lead_update() from public, anon, authenticated;

create trigger leads_guard before update on public.leads
  for each row execute function public.guard_lead_update();

-- Notes: authors can tick off their own follow-ups; admins can tick off any.
drop policy "lead_notes: edit own" on public.lead_notes;
create policy "lead_notes: edit own or admin" on public.lead_notes
  for update to authenticated
  using (author_id = auth.uid() or public.is_admin())
  with check (author_id = auth.uid() or public.is_admin());

-- Show note authors' names: team members can see each other's names.
drop policy "profiles: read own or admin" on public.profiles;
create policy "profiles: team can read" on public.profiles
  for select to authenticated using (true);
