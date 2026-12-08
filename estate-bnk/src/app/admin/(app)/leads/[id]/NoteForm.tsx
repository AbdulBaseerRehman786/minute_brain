"use client";

import { useActionState, useRef, useEffect } from "react";
import { addNote, type FormState } from "../../../actions";

export function NoteForm({ leadId, minDate }: { leadId: string; minDate: string }) {
  const [state, action, pending] = useActionState<FormState, FormData>(addNote.bind(null, leadId), null);
  const ref = useRef<HTMLFormElement>(null);
  useEffect(() => {
    if (state?.ok) ref.current?.reset();
  }, [state]);
  return (
    <form ref={ref} action={action} className="a-stack">
      <div className="field">
        <label htmlFor="note-body">Add a note</label>
        <textarea id="note-body" name="body" className="input" rows={3} placeholder="e.g. Called, wants to see 2 plots on Saturday" required />
      </div>
      <div className="field">
        <label htmlFor="note-fu">
          Remind me to follow up <span className="muted">(optional)</span>
        </label>
        <input id="note-fu" name="follow_up_at" type="datetime-local" className="input" min={minDate} />
      </div>
      {state?.error && <p className="error" role="alert">{state.error}</p>}
      {state?.ok && <p className="a-ok" role="status">{state.ok}</p>}
      <button className="btn btn--primary" disabled={pending}>{pending ? "Saving…" : "Save note"}</button>
    </form>
  );
}
