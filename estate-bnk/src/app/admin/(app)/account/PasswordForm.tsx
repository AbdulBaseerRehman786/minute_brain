"use client";

import { useActionState, useRef, useEffect } from "react";
import { changeOwnPassword, type FormState } from "../../actions";

export function PasswordForm() {
  const [state, action, pending] = useActionState<FormState, FormData>(changeOwnPassword, null);
  const ref = useRef<HTMLFormElement>(null);
  useEffect(() => {
    if (state?.ok) ref.current?.reset();
  }, [state]);
  return (
    <form ref={ref} action={action} className="a-card a-stack">
      <h2 className="a-h2">Change my password</h2>
      <div className="field">
        <label htmlFor="pw">New password (at least 8 characters)</label>
        <input id="pw" name="password" type="password" minLength={8} autoComplete="new-password" className="input" required />
      </div>
      {state?.error && <p className="error" role="alert">{state.error}</p>}
      {state?.ok && <p className="a-ok" role="status">{state.ok}</p>}
      <button className="btn btn--ghost" disabled={pending}>{pending ? "Saving…" : "Change password"}</button>
    </form>
  );
}
