"use client";

import { useState } from "react";
import { advanceTaxRate, pct, type TaxStatus } from "@/config/fees";
import { formatPKR } from "@/config/listings";

const UNITS = { crore: 10_000_000, lakh: 100_000 } as const;

/** Quick estimate of the advance tax (236K / 236C) on a deal. */
export function FeeCalculator() {
  const [side, setSide] = useState<"buy" | "sell">("buy");
  const [status, setStatus] = useState<TaxStatus>("atl");
  const [amount, setAmount] = useState("");
  const [unit, setUnit] = useState<keyof typeof UNITS>("crore");

  const n = Number(amount.replace(/,/g, ""));
  const value = n > 0 && Number.isFinite(n) ? Math.round(n * UNITS[unit]) : 0;
  const rate = advanceTaxRate(side, status, value);
  const tax = Math.round(value * rate);
  const other = status === "atl" ? null : Math.round(value * advanceTaxRate(side, "atl", value));

  return (
    <div className="form-card calc">
      <p className="eyebrow">Calculator</p>
      <h2 className="form-q">Estimate your advance tax</h2>

      <div className="calc__row" role="group" aria-label="Buying or selling">
        {(["buy", "sell"] as const).map((s) => (
          <button
            key={s}
            type="button"
            className={`option ${side === s ? "option--on" : ""}`}
            aria-pressed={side === s}
            onClick={() => setSide(s)}
          >
            {s === "buy" ? "I'm buying" : "I'm selling"}
          </button>
        ))}
      </div>

      <div className="calc__row" role="group" aria-label="Tax filer status">
        {(["atl", "nonAtl"] as const).map((s) => (
          <button
            key={s}
            type="button"
            className={`option ${status === s ? "option--on" : ""}`}
            aria-pressed={status === s}
            onClick={() => setStatus(s)}
          >
            {s === "atl" ? "I'm a filer (on the ATL)" : "I'm not a filer"}
          </button>
        ))}
      </div>

      <div className="field">
        <label htmlFor="calc-amount">{side === "buy" ? "Property value" : "Sale price"}</label>
        <div className="calc__amount">
          <input
            id="calc-amount"
            className="input"
            inputMode="decimal"
            placeholder="e.g. 4.5"
            value={amount}
            onChange={(e) => setAmount(e.target.value)}
          />
          <select className="input" aria-label="Unit" value={unit} onChange={(e) => setUnit(e.target.value as keyof typeof UNITS)}>
            <option value="crore">crore</option>
            <option value="lakh">lakh</option>
          </select>
        </div>
      </div>

      <div className="calc__result" aria-live="polite">
        {value > 0 ? (
          <>
            <p className="calc__big">{formatPKR(tax)}</p>
            <p className="muted small">
              {side === "buy" ? "Advance tax on purchase (236K)" : "Advance tax on sale (236C)"} at {pct(rate)} of{" "}
              {formatPKR(value)}.
              {other !== null && (
                <> As a filer you&apos;d pay {formatPKR(other)}, a saving of {formatPKR(tax - other)}.</>
              )}
            </p>
          </>
        ) : (
          <p className="muted small">Enter an amount to see the estimate.</p>
        )}
      </div>
      <p className="small muted">
        Advance tax only. Stamp duty, society fees and any capital gains tax are extra. Overseas Pakistanis with a
        NICOP or POC may qualify for the filer rate (see above).
      </p>
    </div>
  );
}
