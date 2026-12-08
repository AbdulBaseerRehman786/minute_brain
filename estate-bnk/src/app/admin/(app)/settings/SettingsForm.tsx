"use client";

import { useActionState } from "react";
import { saveSettings, type FormState } from "../../actions";

export function SettingsForm({ values }: { values: Record<string, unknown> }) {
  const [state, action, pending] = useActionState<FormState, FormData>(saveSettings, null);
  const list = (k: string) => ((values[k] as string[] | undefined) ?? []).join("\n");
  return (
    <form action={action} className="a-card a-stack">
      <h2 className="a-h2">Response timer</h2>
      <div className="a-grid2 a-grid2--tight">
        <div className="field">
          <label htmlFor="rt">Remind the broker if not contacted after (minutes)</label>
          <input id="rt" name="response_timer_minutes" type="number" min={5} max={1440} className="input" defaultValue={String(values.response_timer_minutes ?? 30)} />
        </div>
        <div className="field">
          <label htmlFor="ea">Alert admins if still not contacted after (minutes)</label>
          <input id="ea" name="escalate_after_minutes" type="number" min={5} max={2880} className="input" defaultValue={String(values.escalate_after_minutes ?? 60)} />
        </div>
      </div>

      <h2 className="a-h2">Who receives admin alerts</h2>
      <p className="small muted">For leads nobody matched, and brokers who haven&apos;t responded. One per line.</p>
      <div className="a-grid2 a-grid2--tight">
        <div className="field">
          <label htmlFor="aw">WhatsApp numbers</label>
          <textarea id="aw" name="admin_alert_whatsapp" rows={3} className="input" defaultValue={list("admin_alert_whatsapp")} placeholder="0300 1234567" />
        </div>
        <div className="field">
          <label htmlFor="ae">Emails</label>
          <textarea id="ae" name="admin_alert_email" rows={3} className="input" defaultValue={list("admin_alert_email")} />
        </div>
      </div>

      <h2 className="a-h2">Listings</h2>
      <div className="field">
        <label htmlFor="ls">Flag a listing to its broker if not updated for (days)</label>
        <input id="ls" name="listing_stale_days" type="number" min={1} max={365} className="input" defaultValue={String(values.listing_stale_days ?? 30)} />
      </div>

      {state?.error && <p className="error" role="alert">{state.error}</p>}
      {state?.ok && <p className="a-ok" role="status">{state.ok}</p>}
      <button className="btn btn--primary" disabled={pending}>{pending ? "Saving…" : "Save settings"}</button>
    </form>
  );
}
