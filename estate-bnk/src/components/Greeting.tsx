"use client";

import { useEffect } from "react";

/**
 * The one-second greeting shown on a visitor's first homepage view each session.
 * It's a plain off-white layer over the homepage; the homepage's own logo (and the
 * "Welcome" line under it) sit above that layer, so when it fades the logo simply
 * stays where it is and the rest of the page appears around it. A tiny script in
 * the root layout decides, before the first paint, whether to play it (class "greet"
 * on <html>). CSS does all the timing, so nothing waits on JavaScript.
 */
export function Greeting() {
  useEffect(() => {
    const root = document.documentElement;
    if (!root.classList.contains("greet")) return;
    const t = window.setTimeout(() => root.classList.remove("greet"), 2200);
    return () => window.clearTimeout(t);
  }, []);
  return <div className="greet-layer" aria-hidden="true" />;
}

/** Runs in <head> before paint: greet once per browser session, homepage only. */
export const greetScript = `try{if(location.pathname==="/"&&!sessionStorage.getItem("ebnk-greeted")){document.documentElement.classList.add("greet");sessionStorage.setItem("ebnk-greeted","1")}}catch(e){}`;
