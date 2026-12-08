"use client";

import { useState } from "react";
import { Icon } from "@/components/Icon";

type Props = {
  listingId: string;
  listingTitle: string;
  intent: "Buy" | "Rent";
  propertyType: string;
  area: string;
};

/** Short enquiry about one listing: just name and WhatsApp. Goes to the listing's broker. */
export function ListingEnquiry({ listingId, listingTitle, intent, propertyType, area }: Props) {
  const [name, setName] = useState("");
  const [phone, setPhone] = useState("");
  const [website, setWebsite] = useState("");
  const [error, setError] = useState("");
  const [status, setStatus] = useState<"idle" | "sending" | "done">("idle");
  const [broker, setBroker] = useState<string | undefined>();

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    const digits = phone.replace(/\D/g, "");
    if (name.trim().length < 2) return setError("Please enter your name.");
    if (digits.length < 10 || digits.length > 15) return setError("Please enter your WhatsApp number with country code.");
    setError("");
    setStatus("sending");
    const params = new URLSearchParams(window.location.search);
    try {
      const res = await fetch("/api/leads", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          bucket: "find-a-home",
          listingId,
          answers: { intent, propertyType, area, listing: listingTitle },
          contact: { name, phone, website },
          source: {
            channel: "listing",
            page: window.location.pathname,
            referrer: document.referrer || undefined,
            campaign: params.get("utm_campaign") || undefined,
            medium: params.get("utm_medium") || undefined,
            sourceParam: params.get("utm_source") || undefined,
          },
        }),
      });
      if (!res.ok) throw new Error();
      const data = (await res.json()) as { brokerName?: string };
      setBroker(data.brokerName);
      setStatus("done");
    } catch {
      setStatus("idle");
      setError("Sorry, that didn't send. Please try again or message us on WhatsApp.");
    }
  }

  if (status === "done") {
    return (
      <div className="form-card" role="status">
        <div className="form-done__icon"><Icon name="check" size={26} /></div>
        <h2 className="form-q">Thank you, {name.trim().split(" ")[0]}.</h2>
        <p className="muted">
          {broker ? <><strong className="text">{broker}</strong> will</> : "Our broker will"} contact you on WhatsApp about this property.
        </p>
      </div>
    );
  }

  return (
    <form className="form-card" onSubmit={submit} noValidate>
      <h2 className="form-q">Interested in this property?</h2>
      <p className="muted small">Leave your WhatsApp number and the broker handling it will contact you.</p>
      <div className="field">
        <label htmlFor="le-name">Your name</label>
        <input id="le-name" className="input" autoComplete="name" value={name} onChange={(e) => setName(e.target.value)} />
      </div>
      <div className="field">
        <label htmlFor="le-phone">WhatsApp number</label>
        <input id="le-phone" className="input" type="tel" inputMode="tel" autoComplete="tel" placeholder="+92 300 1234567" value={phone} onChange={(e) => setPhone(e.target.value)} />
      </div>
      <div className="hp" aria-hidden="true">
        <label htmlFor="le-website">Website</label>
        <input id="le-website" tabIndex={-1} autoComplete="off" value={website} onChange={(e) => setWebsite(e.target.value)} />
      </div>
      {error && <p className="error" role="alert">{error}</p>}
      <button className="btn btn--primary btn--block" disabled={status === "sending"}>
        {status === "sending" ? "Sending…" : "Contact me"} <Icon name="arrow" size={18} />
      </button>
    </form>
  );
}
