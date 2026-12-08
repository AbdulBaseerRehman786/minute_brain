import { requireAdmin, emailToLoginId } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { supabaseAdmin } from "@/lib/supabase-admin";
import { areaOptions } from "@/config/site";
import { ROUTING_CATEGORIES } from "@/config/routing";
import { CATEGORY_LABEL, formatDateTime } from "@/lib/format";
import { removeLogin, setRole } from "../../actions";
import { BrokerForm, CreateLoginForm, ResetPasswordForm } from "./TeamForms";

export const metadata = { title: "Team" };

export default async function TeamPage() {
  const me = await requireAdmin();
  const db = await supabaseServer();
  const admin = supabaseAdmin();

  const [{ data: brokers }, { data: profiles }, users] = await Promise.all([
    db.from("brokers").select("*").order("full_name"),
    db.from("profiles").select("id, full_name, role"),
    admin ? admin.auth.admin.listUsers({ perPage: 200 }) : Promise.resolve(null),
  ]);
  const userById = new Map((users?.data?.users ?? []).map((u) => [u.id, u]));
  const linked = new Set((brokers ?? []).map((b) => b.profile_id).filter(Boolean));
  const adminOnly = (profiles ?? []).filter((p) => !linked.has(p.id));

  function LoginControls({ profileId, name }: { profileId: string; name: string }) {
    const u = userById.get(profileId);
    const p = profiles?.find((x) => x.id === profileId);
    const loginId = emailToLoginId(u?.email);
    const isMe = profileId === me.id;
    return (
      <div className="a-login-row">
        <p className="small">
          Logs in with <strong>{loginId}</strong> · {p?.role === "admin" ? "Admin" : "Broker"}
          {u?.last_sign_in_at ? <> · last login {formatDateTime(u.last_sign_in_at)}</> : <> · hasn&apos;t logged in yet</>}
        </p>
        <div className="a-row">
          <ResetPasswordForm profileId={profileId} loginId={loginId} name={name} />
          {!isMe && (
            <form action={setRole.bind(null, profileId, p?.role === "admin" ? "broker" : "admin")}>
              <button className="btn btn--ghost btn--sm">{p?.role === "admin" ? "Remove admin" : "Make admin"}</button>
            </form>
          )}
          {!isMe && (
            <form action={removeLogin.bind(null, profileId)}>
              <button className="btn btn--danger btn--sm">Remove login</button>
            </form>
          )}
        </div>
      </div>
    );
  }

  return (
    <>
      <h1 className="a-h1">Team</h1>
      <p className="muted">
        Each broker&apos;s specialties decide which leads they get. Leads go to brokers who match the property type and
        that specific area first, then the property type, then backup brokers, and otherwise to the admin queue.
        Matching brokers take turns.
      </p>

      <ul className="a-team" role="list">
        {brokers?.map((b) => (
          <li key={b.id} className="a-card">
            <details>
              <summary className="a-summary">
                <span>
                  <strong>{b.full_name}</strong>
                  {!b.active && <span className="a-badge">Inactive</span>}
                  {b.is_backup && <span className="a-badge a-badge--accent">Backup</span>}
                </span>
                <span className="small muted">
                  {(b.property_types as string[]).map((c) => CATEGORY_LABEL[c]?.split(" (")[0] ?? c).join(", ") || "No specialty set"}
                  {(b.areas as string[]).length > 0 && <> · {(b.areas as string[]).join(", ")} only</>}
                </span>
              </summary>
              <div className="a-stack a-pad-top">
                <BrokerForm broker={b} areaOptions={areaOptions} categories={ROUTING_CATEGORIES} />
                <hr className="a-hr" />
                <h3 className="a-h3">Dashboard login</h3>
                {b.profile_id ? (
                  <LoginControls profileId={b.profile_id} name={b.full_name} />
                ) : (
                  <CreateLoginForm brokerId={b.id} defaultLogin={b.whatsapp ? "0" + b.whatsapp.replace(/\D/g, "").slice(2) : ""} name={b.full_name} />
                )}
              </div>
            </details>
          </li>
        ))}
      </ul>

      <section className="a-card">
        <details>
          <summary className="a-summary"><strong>+ Add a broker</strong></summary>
          <div className="a-pad-top">
            <BrokerForm areaOptions={areaOptions} categories={ROUTING_CATEGORIES} />
          </div>
        </details>
      </section>

      <section className="a-card" aria-labelledby="admins-title">
        <h2 id="admins-title" className="a-h2">Admins who aren&apos;t brokers</h2>
        {adminOnly.length === 0 && <p className="muted small">None yet.</p>}
        <ul className="a-list">
          {adminOnly.map((p) => (
            <li key={p.id}>
              <p><strong>{p.full_name ?? "Admin"}</strong></p>
              <LoginControls profileId={p.id} name={p.full_name ?? "them"} />
            </li>
          ))}
        </ul>
        <details>
          <summary className="a-summary"><strong>+ Add an admin login</strong></summary>
          <div className="a-pad-top"><CreateLoginForm /></div>
        </details>
      </section>
    </>
  );
}
