"use client";

import { useActionState, useState } from "react";
import { login, type FormState } from "../actions";

export function LoginForm() {
  const [state, action, pending] = useActionState<FormState, FormData>(login, null);
  // Kept in state so a wrong password doesn't clear the number they typed.
  const [loginId, setLoginId] = useState("");
  return (
    <form action={action} className="a-card a-stack">
      <div className="field">
        <label htmlFor="loginId">Mobile number or email</label>
        <input
          id="loginId"
          name="loginId"
          className="input"
          autoComplete="username"
          inputMode="email"
          placeholder="0300 1234567"
          value={loginId}
          onChange={(e) => setLoginId(e.target.value)}
          required
        />
      </div>
      <div className="field">
        <label htmlFor="password">Password</label>
        <input id="password" name="password" type="password" className="input" autoComplete="current-password" required />
      </div>
      {state?.error && <p className="error" role="alert">{state.error}</p>}
      <button className="btn btn--primary btn--block" disabled={pending}>
        {pending ? "Logging in…" : "Log in"}
      </button>
      <p className="small muted">Forgot your password? Ask an admin to reset it.</p>
    </form>
  );
}
