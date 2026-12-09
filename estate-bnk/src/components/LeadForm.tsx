"use client";

import { useEffect, useRef, useState } from "react";
import { resolveQuestion, type Question } from "@/config/buckets";
import { Icon } from "./Icon";

type Answers = Record<string, string | string[]>;

type Props = {
  bucketSlug: string;
  bucketTitle: string;
  title: string;
  questions: Question[];
  askCountry?: boolean;
  /** Text (or placeholder text) telling the visitor roughly when we'll reply. */
  responsePromise: string;
  responsePromiseIsPlaceholder: boolean;
};

const countries = ["UAE", "Saudi Arabia", "United Kingdom", "USA", "Canada", "Qatar", "Oman", "Other"];

export function LeadForm({
  bucketSlug,
  bucketTitle,
  title,
  questions,
  askCountry,
  responsePromise,
  responsePromiseIsPlaceholder,
}: Props) {
  const total = questions.length + 1; // + the contact step
  const [step, setStep] = useState(0);
  const [answers, setAnswers] = useState<Answers>({});
  const [contact, setContact] = useState({ name: "", phone: "", email: "", country: "", website: "" });
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [status, setStatus] = useState<"idle" | "sending" | "done" | "failed">("idle");
  const [brokerName, setBrokerName] = useState<string | undefined>();
  const headingRef = useRef<HTMLHeadingElement>(null);
  const cardRef = useRef<HTMLDivElement>(null);
  const firstRender = useRef(true);

  // Move keyboard / screen-reader focus to the new question each time the step changes.
  useEffect(() => {
    if (firstRender.current) {
      firstRender.current = false;
      return;
    }
    const card = cardRef.current;
    if (card && card.getBoundingClientRect().top < 72) {
      card.scrollIntoView({ block: "start", behavior: "smooth" });
    }
    headingRef.current?.focus({ preventScroll: true });
  }, [step, status]);

  const isContactStep = step === questions.length;
  const q = questions[step] ? resolveQuestion(questions[step], answers) : undefined;
  const [otherText, setOtherText] = useState("");

  function choose(id: string, value: string) {
    setAnswers((a) => ({ ...a, [id]: value }));
    setOtherText("");
    setErrors({});
    setStep((s) => s + 1);
  }

  function chooseOther(id: string) {
    const value = otherText.trim();
    if (!value) {
      setErrors({ [id]: "Please type a size, or pick one of the options above." });
      return;
    }
    choose(id, value);
  }

  function toggle(id: string, value: string) {
    setAnswers((a) => {
      const current = Array.isArray(a[id]) ? (a[id] as string[]) : [];
      return {
        ...a,
        [id]: current.includes(value) ? current.filter((v) => v !== value) : [...current, value],
      };
    });
  }

  function next() {
    if (q && q.kind === "multi" && !((answers[q.id] as string[] | undefined)?.length)) {
      setErrors({ [q.id]: "Please pick at least one." });
      return;
    }
    if (q && q.kind === "text" && !q.optional && !String(answers[q.id] ?? "").trim()) {
      setErrors({ [q.id]: "Please fill this in." });
      return;
    }
    setErrors({});
    setStep((s) => s + 1);
  }

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    const errs: Record<string, string> = {};
    if (contact.name.trim().length < 2) errs.name = "Please enter your name.";
    const digits = contact.phone.replace(/\D/g, "");
    if (digits.length < 10 || digits.length > 15)
      errs.phone = "Please enter your WhatsApp number with country code, e.g. +92 300 1234567.";
    if (contact.email && !/^\S+@\S+\.\S+$/.test(contact.email)) errs.email = "That email doesn't look right.";
    if (askCountry && !contact.country) errs.country = "Please choose your country.";
    setErrors(errs);
    if (Object.keys(errs).length) return;

    setStatus("sending");
    const params = new URLSearchParams(window.location.search);
    try {
      const res = await fetch("/api/leads", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          bucket: bucketSlug,
          answers,
          contact,
          source: {
            channel: "form",
            page: window.location.pathname,
            referrer: document.referrer || undefined,
            campaign: params.get("utm_campaign") || undefined,
            medium: params.get("utm_medium") || undefined,
            sourceParam: params.get("utm_source") || undefined,
          },
        }),
      });
      if (res.ok) {
        const data = (await res.json().catch(() => ({}))) as { brokerName?: string };
        setBrokerName(data.brokerName);
        setStatus("done");
      } else {
        setStatus("failed");
      }
    } catch {
      setStatus("failed");
    }
  }

  if (status === "done") {
    return (
      <div className="form-card" aria-live="polite" ref={cardRef}>
        <div className="form-done__icon">
          <Icon name="check" size={28} />
        </div>
        <h2 className="form-q" tabIndex={-1} ref={headingRef}>
          Thank you, {contact.name.trim().split(" ")[0]}.
        </h2>
        <p className="muted">
          We&apos;ve received your enquiry about <strong className="text">{bucketTitle}</strong>.{" "}
          {brokerName ? (
            <>
              <strong className="text">{brokerName}</strong>, our broker who specialises in what you&apos;re looking for,
              will contact you on WhatsApp{" "}
            </>
          ) : (
            <>A broker who specialises in what you&apos;re looking for will contact you on WhatsApp </>
          )}
          {responsePromiseIsPlaceholder ? <span className="placeholder">{responsePromise}</span> : `${responsePromise}.`}
        </p>
      </div>
    );
  }

  const progress = Math.round((step / total) * 100);

  return (
    <div className="form-card" ref={cardRef}>
      <div className="form-top">
        <p className="eyebrow">{title}</p>
        <p className="small muted" aria-live="polite">
          Step {step + 1} of {total}
        </p>
      </div>
      <div
        className="progress"
        role="progressbar"
        aria-label="Form progress"
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={progress}
      >
        <div className="progress__bar" style={{ width: `${Math.max(progress, 4)}%` }} />
      </div>

      {!isContactStep && q && (
        <fieldset className="form-step" key={q.id}>
          <legend className="visually-hidden">{q.label}</legend>
          <h2 className="form-q" tabIndex={-1} ref={headingRef}>
            {q.label}
          </h2>
          {q.help && <p className="muted small">{q.help}</p>}

          {q.kind === "choice" && (
            <div className="options">
              {q.options.map((opt) => (
                <button
                  type="button"
                  key={opt}
                  className={`option ${answers[q.id] === opt ? "option--on" : ""}`}
                  aria-pressed={answers[q.id] === opt}
                  onClick={() => choose(q.id, opt)}
                >
                  {opt}
                </button>
              ))}
            </div>
          )}

          {q.kind === "choice" && q.other && (
            <div className="field other-answer">
              <label htmlFor={`f-${q.id}-other`}>{q.other.label}</label>
              <input
                id={`f-${q.id}-other`}
                className="input"
                placeholder={q.other.placeholder}
                value={otherText}
                onChange={(e) => setOtherText(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault();
                    chooseOther(q.id);
                  }
                }}
                aria-invalid={!!errors[q.id]}
                aria-describedby={errors[q.id] ? `e-${q.id}` : undefined}
              />
              {errors[q.id] && <p className="error" id={`e-${q.id}`} role="alert">{errors[q.id]}</p>}
              <button type="button" className="btn btn--ghost btn--block" onClick={() => chooseOther(q.id)}>
                Continue with this size <Icon name="arrow" size={18} />
              </button>
            </div>
          )}

          {q.kind === "multi" && (
            <>
              <div className="options">
                {q.options.map((opt) => {
                  const on = ((answers[q.id] as string[] | undefined) ?? []).includes(opt);
                  return (
                    <button
                      type="button"
                      key={opt}
                      className={`option option--multi ${on ? "option--on" : ""}`}
                      aria-pressed={on}
                      onClick={() => toggle(q.id, opt)}
                    >
                      <span className="tick" aria-hidden="true">{on && <Icon name="check" size={14} />}</span>
                      {opt}
                    </button>
                  );
                })}
              </div>
              {errors[q.id] && <p className="error" role="alert">{errors[q.id]}</p>}
              <button type="button" className="btn btn--primary btn--block" onClick={next}>
                Continue <Icon name="arrow" size={18} />
              </button>
            </>
          )}

          {q.kind === "text" && (
            <>
              <label className="visually-hidden" htmlFor={`f-${q.id}`}>
                {q.label}
              </label>
              <input
                id={`f-${q.id}`}
                className="input"
                placeholder={q.placeholder}
                value={String(answers[q.id] ?? "")}
                onChange={(e) => setAnswers((a) => ({ ...a, [q.id]: e.target.value }))}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault();
                    next();
                  }
                }}
              />
              {errors[q.id] && <p className="error" role="alert">{errors[q.id]}</p>}
              <button type="button" className="btn btn--primary btn--block" onClick={next}>
                {q.optional && !String(answers[q.id] ?? "").trim() ? "Skip" : "Continue"} <Icon name="arrow" size={18} />
              </button>
            </>
          )}
        </fieldset>
      )}

      {isContactStep && (
        <form className="form-step" onSubmit={submit} noValidate>
          <h2 className="form-q" tabIndex={-1} ref={headingRef}>
            Where should we reach you?
          </h2>
          <p className="muted small">A broker will contact you on WhatsApp. No spam, ever.</p>

          <div className="field">
            <label htmlFor="f-name">Your name</label>
            <input
              id="f-name"
              className="input"
              autoComplete="name"
              value={contact.name}
              onChange={(e) => setContact({ ...contact, name: e.target.value })}
              aria-invalid={!!errors.name}
              aria-describedby={errors.name ? "e-name" : undefined}
            />
            {errors.name && <p className="error" id="e-name" role="alert">{errors.name}</p>}
          </div>

          <div className="field">
            <label htmlFor="f-phone">WhatsApp number</label>
            <input
              id="f-phone"
              className="input"
              type="tel"
              inputMode="tel"
              autoComplete="tel"
              placeholder="+92 300 1234567"
              value={contact.phone}
              onChange={(e) => setContact({ ...contact, phone: e.target.value })}
              aria-invalid={!!errors.phone}
              aria-describedby={errors.phone ? "e-phone" : undefined}
            />
            {errors.phone && <p className="error" id="e-phone" role="alert">{errors.phone}</p>}
          </div>

          {askCountry && (
            <div className="field">
              <label htmlFor="f-country">Country you live in</label>
              <select
                id="f-country"
                className="input"
                value={contact.country}
                onChange={(e) => setContact({ ...contact, country: e.target.value })}
                aria-invalid={!!errors.country}
                aria-describedby={errors.country ? "e-country" : undefined}
              >
                <option value="">Choose…</option>
                {countries.map((c) => (
                  <option key={c}>{c}</option>
                ))}
              </select>
              {errors.country && <p className="error" id="e-country" role="alert">{errors.country}</p>}
            </div>
          )}

          <div className="field">
            <label htmlFor="f-email">
              Email <span className="muted">(optional)</span>
            </label>
            <input
              id="f-email"
              className="input"
              type="email"
              autoComplete="email"
              value={contact.email}
              onChange={(e) => setContact({ ...contact, email: e.target.value })}
              aria-invalid={!!errors.email}
              aria-describedby={errors.email ? "e-email" : undefined}
            />
            {errors.email && <p className="error" id="e-email" role="alert">{errors.email}</p>}
          </div>

          {/* Spam trap: hidden from people, bots tend to fill it in. */}
          <div className="hp" aria-hidden="true">
            <label htmlFor="f-website">Website</label>
            <input
              id="f-website"
              tabIndex={-1}
              autoComplete="off"
              value={contact.website}
              onChange={(e) => setContact({ ...contact, website: e.target.value })}
            />
          </div>

          {status === "failed" && (
            <p className="error" role="alert">
              Sorry, something went wrong sending your details. Please try again, or message us on WhatsApp.
            </p>
          )}

          <button type="submit" className="btn btn--primary btn--block" disabled={status === "sending"}>
            {status === "sending" ? "Sending…" : "Send"} <Icon name="arrow" size={18} />
          </button>
          <p className="muted small">We only use your details to reply to this enquiry.</p>
        </form>
      )}

      {step > 0 && (
        <button type="button" className="link-btn" onClick={() => { setErrors({}); setStep((s) => s - 1); }}>
          ← Back
        </button>
      )}
    </div>
  );
}
