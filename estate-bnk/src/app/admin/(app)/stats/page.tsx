import Link from "next/link";
import { requireAdmin } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { buckets } from "@/config/buckets";
import { STATUSES, STATUS_LABEL, formatMinutes, type LeadStatus } from "@/lib/format";

export const metadata = { title: "Stats" };

const PERIODS = [
  { key: "30", label: "30 days", days: 30 },
  { key: "90", label: "90 days", days: 90 },
  { key: "365", label: "12 months", days: 365 },
  { key: "all", label: "All time", days: null },
] as const;

type Row = { label: string; value: number; note?: string };

/** Single-series horizontal bars: one colour, exact value printed on every row. */
function Bars({ title, rows, unit = "leads" }: { title: string; rows: Row[]; unit?: string }) {
  const max = Math.max(1, ...rows.map((r) => r.value));
  return (
    <section className="a-card" aria-label={title}>
      <h2 className="a-h2">{title}</h2>
      {rows.length === 0 ? (
        <p className="muted small">No data yet.</p>
      ) : (
        <table className="a-bars">
          <caption className="visually-hidden">{title}</caption>
          <thead className="visually-hidden">
            <tr><th scope="col">Item</th><th scope="col">Number of {unit}</th></tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.label} title={`${r.label}: ${r.value} ${unit}${r.note ? ` (${r.note})` : ""}`}>
                <th scope="row">{r.label}</th>
                <td>
                  <span className="a-bar">
                    <span className="a-bar__fill" style={{ width: `${(r.value / max) * 100}%` }} />
                  </span>
                  <span className="a-bar__val">
                    {r.value}
                    {r.note && <span className="muted"> · {r.note}</span>}
                  </span>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}

function countBy<T>(items: T[], key: (t: T) => string | string[] | null | undefined): Row[] {
  const m = new Map<string, number>();
  for (const it of items) {
    const k = key(it);
    for (const v of Array.isArray(k) ? k : k ? [k] : []) m.set(v, (m.get(v) ?? 0) + 1);
  }
  return [...m.entries()].map(([label, value]) => ({ label, value })).sort((a, b) => b.value - a.value);
}

const pct = (a: number, b: number) => (b ? `${Math.round((a / b) * 100)}%` : "–");
const median = (xs: number[]) => {
  if (!xs.length) return null;
  const s = [...xs].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};

export default async function StatsPage({ searchParams }: { searchParams: Promise<{ period?: string }> }) {
  await requireAdmin();
  const sp = await searchParams;
  const period = PERIODS.find((p) => p.key === sp.period) ?? PERIODS[0];
  const db = await supabaseServer();

  let q = db
    .from("leads")
    .select("id, created_at, status, bucket, areas, source_channel, utm_source, utm_campaign, assigned_broker_id, assigned_at, contacted_at")
    .limit(10000);
  if (period.days) q = q.gte("created_at", new Date(Date.now() - period.days * 86400000).toISOString());
  const [{ data: leadsData }, { data: brokers }] = await Promise.all([
    q,
    db.from("brokers").select("id, full_name").order("full_name"),
  ]);
  const leads = leadsData ?? [];

  const won = leads.filter((l) => l.status === "closed_won").length;
  const lost = leads.filter((l) => l.status === "closed_lost").length;
  const responseTimes = leads
    .filter((l) => l.contacted_at && l.assigned_at)
    .map((l) => (new Date(l.contacted_at!).getTime() - new Date(l.assigned_at!).getTime()) / 60000);

  const bucketTitle = (slug: string) => buckets.find((b) => b.slug === slug)?.title ?? slug;
  const byBucket = countBy(leads, (l) => bucketTitle(l.bucket));
  const byArea = countBy(leads, (l) => l.areas);
  const bySource = countBy(leads, (l) => l.utm_campaign ? `Campaign: ${l.utm_campaign}` : l.utm_source ? `From: ${l.utm_source}` : `Website ${l.source_channel}`);
  const byStage: Row[] = STATUSES.map((s) => ({
    label: STATUS_LABEL[s as LeadStatus],
    value: leads.filter((l) => l.status === s).length,
  }));

  const brokerRows = (brokers ?? []).map((b) => {
    const mine = leads.filter((l) => l.assigned_broker_id === b.id);
    const times = mine
      .filter((l) => l.contacted_at && l.assigned_at)
      .map((l) => (new Date(l.contacted_at!).getTime() - new Date(l.assigned_at!).getTime()) / 60000);
    const w = mine.filter((l) => l.status === "closed_won").length;
    const closed = w + mine.filter((l) => l.status === "closed_lost").length;
    return { ...b, total: mine.length, contacted: times.length, median: median(times), won: w, closed };
  });
  const unassigned = leads.filter((l) => !l.assigned_broker_id).length;

  return (
    <>
      <h1 className="a-h1">Stats</h1>
      <nav className="a-tabs" aria-label="Time period">
        {PERIODS.map((p) => (
          <Link key={p.key} href={p.key === "30" ? "/admin/stats" : `/admin/stats?period=${p.key}`} className={`a-tab ${p.key === period.key ? "is-on" : ""}`} aria-current={p.key === period.key ? "page" : undefined}>
            {p.label}
          </Link>
        ))}
      </nav>

      <div className="a-tiles">
        <div className="a-tile"><span className="a-tile__num">{leads.length}</span><span className="a-tile__label">Leads</span></div>
        <div className="a-tile"><span className="a-tile__num">{won}</span><span className="a-tile__label">Deals won</span></div>
        <div className="a-tile">
          <span className="a-tile__num">{pct(won, won + lost)}</span>
          <span className="a-tile__label">Win rate (of closed leads)</span>
        </div>
        <div className="a-tile">
          <span className="a-tile__num">{formatMinutes(median(responseTimes))}</span>
          <span className="a-tile__label">Typical first response (median)</span>
        </div>
      </div>

      <section className="a-card" aria-labelledby="brokers-title">
        <h2 id="brokers-title" className="a-h2">Brokers</h2>
        <div className="a-tablewrap">
          <table className="a-table">
            <thead>
              <tr>
                <th scope="col">Broker</th>
                <th scope="col">Leads</th>
                <th scope="col">Contacted</th>
                <th scope="col">Typical response</th>
                <th scope="col">Won</th>
                <th scope="col">Win rate</th>
              </tr>
            </thead>
            <tbody>
              {brokerRows.map((b) => (
                <tr key={b.id}>
                  <th scope="row"><Link href={`/admin?broker=${b.id}&view=all`} className="text-link">{b.full_name}</Link></th>
                  <td>{b.total}</td>
                  <td>{pct(b.contacted, b.total)}</td>
                  <td>{formatMinutes(b.median)}</td>
                  <td>{b.won}</td>
                  <td>{pct(b.won, b.closed)}</td>
                </tr>
              ))}
              <tr>
                <th scope="row"><Link href="/admin?broker=unassigned&view=all" className="text-link">Admin queue</Link></th>
                <td>{unassigned}</td><td colSpan={4} className="muted">Leads no broker matched</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <div className="a-grid2">
        <Bars title="Leads by service" rows={byBucket} />
        <Bars title="Leads by area" rows={byArea} />
        <Bars title="Where leads came from" rows={bySource} />
        <Bars title="Pipeline: leads at each stage" rows={byStage} />
      </div>
    </>
  );
}
