"use client";

import { useActionState } from "react";
import { createLogin, resetPassword, saveBroker, type FormState } from "../../actions";
import { CATEGORY_LABEL, waLink } from "@/lib/format";

type Broker = {
  id?: string;
  full_name: string;
  whatsapp: string | null;
  email: string | null;
  property_types: string[];
  areas: string[];
  is_backup: boolean;
  active: boolean;
};

export function BrokerForm({ broker, areaOptions, categories }: { broker?: Broker; areaOptions: string[]; categories: readonly string[] }) {
  const [state, action, pending] = useActionState<FormState, FormData>(saveBroker, null);
  const b: Broker = broker ?? { full_name: "", whatsapp: "", email: "", property_types: [], areas: [], is_backup: false, active: true };
  const uid = b.id ?? "new";
  return (
    <form action={action} className="a-stack">
      {b.id && <input type="hidden" name="id" value={b.id} />}
      <div className="a-grid2 a-grid2--tight">
        <div className="field">
          <label htmlFor={`n-${uid}`}>Name</label>
          <input id={`n-${uid}`} name="full_name" className="input" defaultValue={b.full_name} required />
        </div>
        <div className="field">
          <label htmlFor={`w-${uid}`}>WhatsApp number</label>
          <input id={`w-${uid}`} name="whatsapp" className="input" inputMode="tel" defaultValue={b.whatsapp ?? ""} placeholder="0300 1234567" />
        </div>
        <div className="field">
          <label htmlFor={`e-${uid}`}>Email <span className="muted">(optional)</span></label>
          <input id={`e-${uid}`} name="email" type="email" className="input" defaultValue={b.email ?? ""} />
        </div>
      </div>

      <fieldset className="a-fieldset">
        <legend>Specialises in</legend>
        <div className="a-checks">
          {categories.map((c) => (
            <label key={c} className="a-check">
              <input type="checkbox" name="property_types" value={c} defaultChecked={b.property_types.includes(c)} /> {CATEGORY_LABEL[c] ?? c}
            </label>
          ))}
        </div>
      </fieldset>

      <fieldset className="a-fieldset">
        <legend>Areas <span className="muted small">(leave all unticked = works every area)</span></legend>
        <div className="a-checks">
          {areaOptions.map((a) => (
            <label key={a} className="a-check">
              <input type="checkbox" name="areas" value={a} defaultChecked={b.areas.includes(a)} /> {a}
            </label>
          ))}
        </div>
      </fieldset>

      <div className="a-checks">
        <label className="a-check">
          <input type="checkbox" name="is_backup" defaultChecked={b.is_backup} /> Backup broker (gets leads nobody else specialises in)
        </label>
        <label className="a-check">
          <input type="checkbox" name="active" defaultChecked={b.active} /> Active (receives new leads)
        </label>
      </div>

      {state?.error && <p className="error" role="alert">{state.error}</p>}
      {state?.ok && <p className="a-ok" role="status">{state.ok}</p>}
      <button className="btn btn--primary btn--sm" disabled={pending}>{pending ? "Saving…" : b.id ? "Save changes" : "Add broker"}</button>
    </form>
  );
}

function PasswordReveal({ state, name }: { state: FormState; name: string }) {
  if (!state?.password) return null;
  // Only ever rendered in the browser, after the admin clicks the button.
  const msg = `Estate BNK dashboard login\n\nOpen: ${window.location.origin}/admin\nMobile/email: ${state.loginId ?? "(your number)"}\nPassword: ${state.password}\n\nPlease keep this private.`;
  return (
    <div className="a-reveal" role="status">
      <p className="small">
        {state.ok} Give this to {name}. <strong>It won&apos;t be shown again.</strong>
      </p>
      <p className="a-password">{state.password}</p>
      <ShareOnWhatsApp text={msg} />
    </div>
  );
}

function ShareOnWhatsApp({ text, phone }: { text: string; phone?: string | null }) {
  return (
    <a className="btn btn--wa btn--sm" href={phone ? waLink(phone, text) : `https://wa.me/?text=${encodeURIComponent(text)}`} target="_blank" rel="noopener noreferrer">
      Send on WhatsApp
    </a>
  );
}

export function CreateLoginForm({ brokerId, defaultLogin, name }: { brokerId?: string; defaultLogin?: string; name?: string }) {
  const [state, action, pending] = useActionState<FormState, FormData>(createLogin, null);
  const uid = brokerId ?? "admin";
  if (state?.password) return <PasswordReveal state={state} name={name ?? "them"} />;
  return (
    <form action={action} className="a-stack">
      {brokerId && <input type="hidden" name="broker_id" value={brokerId} />}
      {!brokerId && (
        <div className="field">
          <label htmlFor={`cn-${uid}`}>Name</label>
          <input id={`cn-${uid}`} name="full_name" className="input" required />
        </div>
      )}
      <div className="field">
        <label htmlFor={`cl-${uid}`}>Logs in with (mobile number or email)</label>
        <input id={`cl-${uid}`} name="login_id" className="input" defaultValue={defaultLogin} required />
      </div>
      {brokerId ? (
        <label className="a-check"><input type="checkbox" name="role" value="admin" /> Also make them an admin</label>
      ) : (
        <input type="hidden" name="role" value="admin" />
      )}
      {state?.error && <p className="error" role="alert">{state.error}</p>}
      <button className="btn btn--ghost btn--sm" disabled={pending}>{pending ? "Creating…" : brokerId ? "Create login" : "Add admin login"}</button>
    </form>
  );
}

export function ResetPasswordForm({ profileId, loginId, name }: { profileId: string; loginId: string; name: string }) {
  const [state, action, pending] = useActionState<FormState, FormData>(resetPassword, null);
  if (state?.password) return <PasswordReveal state={{ ...state, loginId }} name={name} />;
  return (
    <form action={action}>
      <input type="hidden" name="profile_id" value={profileId} />
      {state?.error && <p className="error" role="alert">{state.error}</p>}
      <button className="btn btn--ghost btn--sm" disabled={pending}>{pending ? "…" : "Reset password"}</button>
    </form>
  );
}
