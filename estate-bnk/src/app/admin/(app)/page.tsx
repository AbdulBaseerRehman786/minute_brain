import Link from "next/link";
import { requireUser } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { leadSummary } from "@/lib/lead-summary";
import { STATUSES, STATUS_LABEL, endOfKarachiDay, formatDateTime, timeAgo, type LeadStatus } from "@/lib/format";

export const metadata = { title: "Leads" };

async function countStaleListings(db: Awaited<ReturnType<typeof supabaseServer>>, brokerId: string | null): Promise<number> {
  if (!brokerId) return 0;
  const { data: s } = await db.from("settings").select("value").eq("key", "listing_stale_days").maybeSingle();
  const cutoff = new Date(Date.now() - Number(s?.value ?? 30) * 86400000).toISOString();
  const { count } = await db
    .from("listings")
    .select("id", { count: "exact", head: true })
    .eq("broker_id", brokerId)
    .neq("status", "sold")
    .lt("updated_at", cutoff);
  return count ?? 0;
}

const VIEWS: { key: string; label: string; statuses: LeadStatus[] }[] = [
  { key: "open", label: "Open", statuses: ["new", "contacted", "viewing", "negotiation"] },
  { key: "new", label: "New", statuses: ["new"] },
  { key: "won", label: "Won", statuses: ["closed_won"] },
  { key: "lost", label: "Lost", statuses: ["closed_lost"] },
  { key: "all", label: "All", statuses: [...STATUSES] },
];

type Search = { view?: string; broker?: string };

export default async function LeadsPage({ searchParams }: { searchParams: Promise<Search> }) {
  const me = await requireUser();
  const sp = await searchParams;
  const view = VIEWS.find((v) => v.key === sp.view) ?? VIEWS[0];
  const db = await supabaseServer();

  let query = db
    .from("leads")
    .select(
      "id, created_at, status, name, bucket, intent, property_types, areas, size_wanted, budget, timeline, assigned_at, assigned_broker_id, brokers(full_name)"
    )
    .in("status", view.statuses)
    .order("created_at", { ascending: false })
    .limit(200);
  if (me.isAdmin && sp.broker === "unassigned") query = query.is("assigned_broker_id", null);
  else if (me.isAdmin && sp.broker) query = query.eq("assigned_broker_id", sp.broker);


  const [{ data: leads }, { data: followUps }, { data: brokers }, { data: timer }, staleCount] = await Promise.all([
    query,
    db
      .from("lead_notes")
      .select("id, body, follow_up_at, lead_id, leads(name)")
      .eq("follow_up_done", false)
      .not("follow_up_at", "is", null)
      .lte("follow_up_at", endOfKarachiDay())
      .order("follow_up_at")
      .limit(20),
    me.isAdmin ? db.from("brokers").select("id, full_name").order("full_name") : Promise.resolve({ data: null }),
    db.from("settings").select("value").eq("key", "response_timer_minutes").maybeSingle(),
    countStaleListings(db, me.brokerId),
  ]);

  const timerMin = Number(timer?.value ?? 30);
  const now = Date.now();
  const qs = (patch: Partial<Search>) => {
    const p = new URLSearchParams();
    const next = { view: view.key, broker: sp.broker, ...patch };
    if (next.view && next.view !== "open") p.set("view", next.view);
    if (next.broker) p.set("broker", next.broker);
    const s = p.toString();
    return s ? `/admin?${s}` : "/admin";
  };

  return (
    <>
      <h1 className="a-h1">{me.isAdmin ? "All leads" : "My leads"}</h1>

      {staleCount > 0 && (
        <Link href="/admin/listings?show=mine" className="a-card a-warnbox">
          <strong>{staleCount} of your listings need{staleCount === 1 ? "s" : ""} updating.</strong> Tap to check prices and status.
        </Link>
      )}

      {followUps && followUps.length > 0 && (
        <section className="a-card a-followups" aria-labelledby="fu-title">
          <h2 id="fu-title" className="a-h2">Follow-ups due</h2>
          <ul className="a-list">
            {followUps.map((f) => {
              const late = new Date(f.follow_up_at!).getTime() < now;
              return (
                <li key={f.id}>
                  <Link href={`/admin/leads/${f.lead_id}`} className="a-followup">
                    <span className={`a-badge ${late ? "a-badge--warn" : ""}`}>{late ? "Overdue" : "Today"}</span>
                    <strong>{(f.leads as unknown as { name: string } | null)?.name}</strong>
                    <span className="muted small">
                      {formatDateTime(f.follow_up_at)} · {f.body.slice(0, 80)}
                    </span>
                  </Link>
                </li>
              );
            })}
          </ul>
        </section>
      )}

      <div className="a-filters">
        <nav className="a-tabs" aria-label="Lead status">
          {VIEWS.map((v) => (
            <Link key={v.key} href={qs({ view: v.key })} className={`a-tab ${v.key === view.key ? "is-on" : ""}`} aria-current={v.key === view.key ? "page" : undefined}>
              {v.label}
            </Link>
          ))}
        </nav>
        {me.isAdmin && brokers && (
          <form className="a-brokerfilter" action="/admin">
            {view.key !== "open" && <input type="hidden" name="view" value={view.key} />}
            <label htmlFor="broker" className="visually-hidden">Broker</label>
            <select id="broker" name="broker" className="input input--sm" defaultValue={sp.broker ?? ""}>
              <option value="">All brokers</option>
              <option value="unassigned">Admin queue (unassigned)</option>
              {brokers.map((b) => (
                <option key={b.id} value={b.id}>{b.full_name}</option>
              ))}
            </select>
            <button className="btn btn--ghost btn--sm">Filter</button>
          </form>
        )}
      </div>

      {!leads || leads.length === 0 ? (
        <p className="muted a-empty">No leads here yet.</p>
      ) : (
        <ul className="a-leads" role="list">
          {leads.map((l) => {
            const broker = (l.brokers as unknown as { full_name: string } | null)?.full_name;
            const waitingMin = l.status === "new" && l.assigned_at ? (now - new Date(l.assigned_at).getTime()) / 60000 : 0;
            const overdue = waitingMin > timerMin;
            return (
              <li key={l.id}>
                <Link href={`/admin/leads/${l.id}`} className="a-lead">
                  <span className="a-lead__top">
                    <strong className="a-lead__name">{l.name}</strong>
                    <span className={`a-status a-status--${l.status}`}>{STATUS_LABEL[l.status as LeadStatus]}</span>
                  </span>
                  <span className="a-lead__summary">{leadSummary(l)}</span>
                  <span className="a-lead__meta">
                    {timeAgo(l.created_at)}
                    {me.isAdmin && <> · {broker ?? <span className="a-badge a-badge--warn">Admin queue</span>}</>}
                    {overdue && <span className="a-badge a-badge--warn">No contact yet</span>}
                  </span>
                </Link>
              </li>
            );
          })}
        </ul>
      )}
    </>
  );
}
