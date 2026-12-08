import { notFound } from "next/navigation";
import Link from "next/link";
import { requireUser } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { getBucket } from "@/config/buckets";
import { leadSummary } from "@/lib/lead-summary";
import { Icon } from "@/components/Icon";
import {
  STATUSES,
  STATUS_LABEL,
  formatDateTime,
  formatMinutes,
  timeAgo,
  toKarachiInput,
  waLink,
  type LeadStatus,
} from "@/lib/format";
import { completeFollowUp, reassignLead, setStatus } from "../../../actions";
import { NoteForm } from "./NoteForm";

export const metadata = { title: "Lead" };

type Event = { id: string; created_at: string; type: string; detail: Record<string, unknown>; actor_id: string | null };

function eventText(e: Event, brokerName: (id: unknown) => string, who: (id: string | null) => string): string {
  const d = e.detail ?? {};
  switch (e.type) {
    case "created":
      return `Enquiry received (${d.channel ?? "form"})`;
    case "assigned":
      return `Assigned to ${brokerName(d.broker_id)}${d.rule === "backup" ? " (backup broker)" : d.rule === "listing_owner" ? " (broker for this listing)" : ""}`;
    case "unassigned":
      return "No matching broker: sent to the admin queue";
    case "reassigned":
      return `Reassigned from ${brokerName(d.from)} to ${brokerName(d.to)}${e.actor_id ? ` by ${who(e.actor_id)}` : ""}`;
    case "status_changed":
      return `${STATUS_LABEL[d.from as LeadStatus] ?? d.from} → ${STATUS_LABEL[d.to as LeadStatus] ?? d.to}${e.actor_id ? ` by ${who(e.actor_id)}` : ""}`;
    case "notification": {
      const results = (d.results as { channel: string; ok: boolean; info?: string }[]) ?? [];
      const kind = d.kind === "new_lead" ? "New-lead alert" : d.kind === "reminder" ? "Reminder" : "Admin alert";
      const to = ((d.recipients as string[]) ?? []).join(", ") || "nobody (no contacts set)";
      const sent = results.filter((r) => r.ok).map((r) => r.channel);
      return `${kind} to ${to}: ${sent.length ? `sent by ${sent.join(" + ")}` : "not sent (WhatsApp/email not set up yet)"}`;
    }
    case "reminder_sent":
      return `Broker reminded: not contacted after ${d.after_minutes} min`;
    case "escalated":
      return `Admins alerted: ${d.reason ?? ""}`;
    default:
      return e.type;
  }
}

export default async function LeadPage({ params }: { params: Promise<{ id: string }> }) {
  const me = await requireUser();
  const { id } = await params;
  const db = await supabaseServer();

  const { data: lead } = await db
    .from("leads")
    .select("*, brokers(full_name)")
    .eq("id", id)
    .maybeSingle();
  if (!lead) notFound(); // not found, or not this broker's lead

  const [{ data: events }, { data: notes }, { data: brokers }, { data: profiles }] = await Promise.all([
    db.from("lead_events").select("id, created_at, type, detail, actor_id").eq("lead_id", id).order("created_at"),
    db.from("lead_notes").select("id, created_at, body, follow_up_at, follow_up_done, author_id").eq("lead_id", id).order("created_at", { ascending: false }),
    db.from("brokers").select("id, full_name, active").order("full_name"),
    db.from("profiles").select("id, full_name"),
  ]);

  const brokerName = (bid: unknown) => brokers?.find((b) => b.id === bid)?.full_name ?? "a broker";
  const who = (pid: string | null) => {
    const p = profiles?.find((x) => x.id === pid);
    return p?.full_name?.includes("@") ? "an admin" : (p?.full_name ?? "someone");
  };

  const bucket = getBucket(lead.bucket);
  const answers = (lead.answers ?? {}) as Record<string, string | string[]>;
  const status = lead.status as LeadStatus;
  const assigned = (lead.brokers as { full_name: string } | null)?.full_name;
  const opener = `Assalam o Alaikum ${lead.name.split(" ")[0]}, this is ${me.name} from Estate BNK about your enquiry (${bucket?.title ?? "property"}).`;
  const responseMin =
    lead.contacted_at && lead.assigned_at
      ? (new Date(lead.contacted_at).getTime() - new Date(lead.assigned_at).getTime()) / 60000
      : null;

  return (
    <>
      <p className="small"><Link href="/admin" className="text-link">← All leads</Link></p>

      <div className="a-leadhead">
        <h1 className="a-h1">{lead.name}</h1>
        <span className={`a-status a-status--${status}`}>{STATUS_LABEL[status]}</span>
      </div>
      <p className="muted">{leadSummary(lead)}</p>

      <div className="a-contact">
        <a className="btn btn--wa" href={waLink(lead.phone, opener)} target="_blank" rel="noopener noreferrer">
          <Icon name="whatsapp" size={18} /> WhatsApp
        </a>
        <a className="btn btn--ghost" href={`tel:${lead.phone.replace(/[^\d+]/g, "")}`}>Call {lead.phone}</a>
        {lead.email && <a className="btn btn--ghost" href={`mailto:${lead.email}`}>Email</a>}
      </div>

      <section className="a-card" aria-labelledby="stage-title">
        <h2 id="stage-title" className="a-h2">Stage</h2>
        <div className="a-pipeline">
          {STATUSES.map((s) => (
            <form key={s} action={setStatus.bind(null, lead.id, s)}>
              <button className={`a-stage ${s === status ? "is-on" : ""} a-stage--${s}`} aria-pressed={s === status} disabled={s === status}>
                {STATUS_LABEL[s]}
              </button>
            </form>
          ))}
        </div>
        {status === "new" && <p className="small muted">Moving this lead out of &ldquo;New&rdquo; marks it as contacted and stops the reminder timer.</p>}
        {responseMin !== null && <p className="small muted">First contact: {formatMinutes(responseMin)} after assignment.</p>}
      </section>

      <div className="a-grid2">
        <section className="a-card" aria-labelledby="details-title">
          <h2 id="details-title" className="a-h2">Details</h2>
          <dl className="a-dl">
            {bucket?.questions.map((q) =>
              answers[q.id] ? (
                <div key={q.id}>
                  <dt>{q.label}</dt>
                  <dd>{Array.isArray(answers[q.id]) ? (answers[q.id] as string[]).join(", ") : answers[q.id]}</dd>
                </div>
              ) : null
            )}
            {typeof answers.listing === "string" && (<div><dt>Asked about listing</dt><dd>{answers.listing}</dd></div>)}
            {lead.country && (<div><dt>Country</dt><dd>{lead.country}</dd></div>)}
            {lead.email && (<div><dt>Email</dt><dd>{lead.email}</dd></div>)}
            <div><dt>Received</dt><dd>{formatDateTime(lead.created_at)} ({timeAgo(lead.created_at)})</dd></div>
            <div>
              <dt>Source</dt>
              <dd>
                {lead.source_channel} · {lead.source_page ?? "–"}
                {lead.utm_campaign && <> · campaign: {lead.utm_campaign}</>}
                {lead.utm_source && <> · from: {lead.utm_source}</>}
                {lead.referrer && <> · came from {lead.referrer}</>}
              </dd>
            </div>
            {lead.listing_id && (
              <div><dt>Listing</dt><dd><Link href={`/admin/listings/${lead.listing_id}`} className="text-link">Open the listing they asked about</Link></dd></div>
            )}
            <div><dt>Broker</dt><dd>{assigned ?? "Admin queue (unassigned)"}</dd></div>
          </dl>

          {me.isAdmin && (
            <form action={reassignLead.bind(null, lead.id)} className="a-reassign">
              <label htmlFor="reassign">Reassign to</label>
              <div className="a-row">
                <select id="reassign" name="broker" className="input input--sm" defaultValue={lead.assigned_broker_id ?? "auto"}>
                  <option value="auto">Automatic (next in rotation)</option>
                  {brokers?.filter((b) => b.active).map((b) => (
                    <option key={b.id} value={b.id}>{b.full_name}</option>
                  ))}
                </select>
                <button className="btn btn--ghost btn--sm">Reassign</button>
              </div>
              <p className="small muted">The new broker is alerted and their response timer starts again.</p>
            </form>
          )}
        </section>

        <section className="a-card" aria-labelledby="notes-title">
          <h2 id="notes-title" className="a-h2">Notes</h2>
          <NoteForm leadId={lead.id} minDate={toKarachiInput(new Date())} />
          <ul className="a-notes">
            {notes?.map((n) => (
              <li key={n.id} className="a-note">
                <p>{n.body}</p>
                <p className="small muted">
                  {who(n.author_id)} · {formatDateTime(n.created_at)}
                </p>
                {n.follow_up_at && (
                  <div className="a-row small">
                    <span className={`a-badge ${n.follow_up_done ? "" : "a-badge--accent"}`}>
                      {n.follow_up_done ? "Done" : "Follow up"} {formatDateTime(n.follow_up_at)}
                    </span>
                    {!n.follow_up_done && (
                      <form action={completeFollowUp.bind(null, n.id, lead.id)}>
                        <button className="link-btn">Mark done</button>
                      </form>
                    )}
                  </div>
                )}
              </li>
            ))}
          </ul>
        </section>
      </div>

      <section className="a-card" aria-labelledby="history-title">
        <h2 id="history-title" className="a-h2">History</h2>
        <ol className="a-history">
          {events?.map((e) => (
            <li key={e.id}>
              <span className="small muted">{formatDateTime(e.created_at)}</span>
              <span>{eventText(e as Event, brokerName, who)}</span>
            </li>
          ))}
        </ol>
      </section>
    </>
  );
}
