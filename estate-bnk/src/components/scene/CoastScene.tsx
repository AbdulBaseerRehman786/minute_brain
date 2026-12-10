"use client";

import "./scene.css";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { Icon } from "@/components/Icon";
import type { IconName } from "@/config/buckets";
import { Office } from "./Office";
import { Mazar, Skyline, Cloud, Bird, WaveRow } from "./Backdrop";
import { InvestAnim } from "./InvestAnim";
import { isNightHour } from "./mode";

type BubbleDef = {
  slug: string;
  label: string;
  icon: IconName;
  side: "left" | "right";
  /** The ~1 second animation. Bubbles without one just open their page. */
  anim?: React.ComponentType;
};

const BUBBLES: BubbleDef[] = [
  { slug: "find-a-home", label: "Buy or Rent a Home", icon: "home", side: "left" },
  { slug: "overseas", label: "Overseas Property Management", icon: "globe", side: "left" },
  { slug: "invest", label: "Invest", icon: "invest", side: "right", anim: InvestAnim },
  { slug: "sell-or-rent-out", label: "Sell or Rent Out My Property", icon: "key", side: "right" },
];

const ANIM_MS = 1000;

function prefersReducedMotion() {
  return typeof window !== "undefined" && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function Bubble({ b, index, onCamera }: { b: BubbleDef; index: number; onCamera: (el: HTMLElement | null) => void }) {
  const router = useRouter();
  const href = `/${b.slug}`;
  const ref = useRef<HTMLAnchorElement>(null);
  const pointer = useRef<string>("");
  const timer = useRef<number | undefined>(undefined);
  const [play, setPlay] = useState(0); // bump to restart the animation
  const [going, setGoing] = useState(false);
  const Anim = b.anim;

  useEffect(() => () => window.clearTimeout(timer.current), []);

  function start() {
    if (!Anim || prefersReducedMotion()) return;
    router.prefetch(href);
    setPlay((p) => p + 1);
    onCamera(ref.current);
  }
  function stop() {
    if (going) return;
    setPlay(0);
    onCamera(null);
  }

  function onClick(e: React.MouseEvent) {
    // Mouse clicks and keyboard go straight to the page (the hover already showed the preview).
    if (!Anim || prefersReducedMotion() || pointer.current === "mouse" || pointer.current === "") return;
    // Touch: first tap plays the animation then opens the page; a second tap skips it.
    e.preventDefault();
    if (going) {
      window.clearTimeout(timer.current);
      router.push(href);
      return;
    }
    setGoing(true);
    start();
    timer.current = window.setTimeout(() => router.push(href), ANIM_MS);
  }

  return (
    <Link
      ref={ref}
      href={href}
      className={`bubble bubble--${b.side} ${play ? "is-playing" : ""} ${going ? "is-going" : ""}`}
      style={{ animationDelay: `${index * -1.3}s` }}
      onPointerDown={(e) => {
        pointer.current = e.pointerType;
      }}
      onMouseEnter={start}
      onMouseLeave={stop}
      onFocus={start}
      onBlur={stop}
      onClick={onClick}
    >
      <span className="bubble__orb">
        <Icon name={b.icon} size={26} />
      </span>
      <span className="bubble__label">{b.label}</span>
      {Anim && play > 0 && (
        <span className="bubble__stage" key={play} aria-hidden="true">
          <Anim />
          <span className="bubble__progress" />
        </span>
      )}
    </Link>
  );
}

export function CoastScene({ headline, eyebrow }: { headline: string; eyebrow: string }) {
  const sceneRef = useRef<HTMLDivElement>(null);
  const [cam, setCam] = useState<{ x: number; y: number } | null>(null);

  // Gentle 3D parallax: layers follow the mouse at different depths (desktop only).
  useEffect(() => {
    const el = sceneRef.current;
    if (!el || !window.matchMedia("(pointer: fine)").matches || document.documentElement.classList.contains("scene-lite")) return;
    let raf = 0;
    const onMove = (e: PointerEvent) => {
      cancelAnimationFrame(raf);
      raf = requestAnimationFrame(() => {
        const r = el.getBoundingClientRect();
        el.style.setProperty("--mx", (((e.clientX - r.left) / r.width) * 2 - 1).toFixed(3));
        el.style.setProperty("--my", (((e.clientY - r.top) / r.height) * 2 - 1).toFixed(3));
      });
    };
    el.addEventListener("pointermove", onMove);
    return () => {
      el.removeEventListener("pointermove", onMove);
      cancelAnimationFrame(raf);
    };
  }, []);

  // Switch between day and night by the visitor's clock while the page is open
  // (unless ?scene=day / ?scene=night was used to preview one).
  useEffect(() => {
    if (new URLSearchParams(location.search).get("scene")) return;
    const check = () => document.documentElement.classList.toggle("scene-night", isNightHour(new Date().getHours()));
    const t = window.setInterval(check, 60_000);
    return () => window.clearInterval(t);
  }, []);

  // "Camera" zooms gently towards the bubble that's playing.
  function onCamera(target: HTMLElement | null) {
    const el = sceneRef.current;
    if (!el || !target) return setCam(null);
    const s = el.getBoundingClientRect();
    const t = target.getBoundingClientRect();
    setCam({ x: ((t.left + t.width / 2 - s.left) / s.width) * 100, y: ((t.top + t.height / 2 - s.top) / s.height) * 100 });
  }

  return (
    <section className="scene" ref={sceneRef} aria-labelledby="scene-title">
      <div
        className={`scene__cam ${cam ? "is-zoomed" : ""}`}
        style={cam ? ({ "--cx": `${cam.x}%`, "--cy": `${cam.y}%` } as React.CSSProperties) : undefined}
      >
        <div className="scene__drift">
          <div className="scene__intro">
            {/* Sky (day and night layers cross-fade) */}
            <div className="sky sky--day" />
            <div className="sky sky--night">
              {Array.from({ length: 26 }, (_, i) => (
                <span
                  key={i}
                  className="star"
                  style={{
                    left: `${(i * 37.3) % 100}%`,
                    top: `${(i * 23.7) % 42}%`,
                    animationDelay: `${(i % 7) * 0.6}s`,
                  }}
                />
              ))}
              <span className="moon" />
            </div>
            <span className="sun" />

            <div className="layer layer--clouds" data-depth="1">
              <Cloud className="cloud--a" />
              <Cloud className="cloud--b" />
              <Cloud className="cloud--c" />
            </div>

            <div className="layer layer--birds" data-depth="2">
              <div className="birds">
                <Bird className="bird--1" />
                <Bird className="bird--2" />
                <Bird className="bird--3" />
              </div>
            </div>

            <div className="layer layer--far" data-depth="2">
              <Skyline className="skyline--back" />
              <Mazar className="mazar--pos" />
              <Skyline className="skyline--front" />
            </div>

            <div className="layer layer--sea" data-depth="4">
              <div className="sea">
                <div className="sea__glow" />
                <div className="wave-track wave-track--1">
                  <WaveRow amp={4} period={160} />
                </div>
                <div className="wave-track wave-track--2">
                  <WaveRow amp={6} period={200} />
                </div>
                <div className="wave-track wave-track--3">
                  <WaveRow amp={9} period={400} />
                </div>
              </div>
              <div className="shore">
                <div className="shore__wet" />
                <div className="shore__foam">
                  <div className="wave-track">
                    <WaveRow amp={5} period={80} />
                  </div>
                </div>
              </div>
            </div>

            <div className="layer layer--office" data-depth="3">
              <Office className="office--pos" />
            </div>
          </div>
        </div>
      </div>

      <div className="scene__title">
        <p className="eyebrow scene__eyebrow">{eyebrow}</p>
        <h1 id="scene-title" className="scene__h1">
          {headline}
        </h1>
      </div>

      <nav className="scene__bubbles" aria-label="What brings you here?">
        <div className="bubble-col bubble-col--left">
          {BUBBLES.filter((b) => b.side === "left").map((b, i) => (
            <Bubble key={b.slug} b={b} index={i} onCamera={onCamera} />
          ))}
        </div>
        <div className="bubble-gap" />
        <div className="bubble-col bubble-col--right">
          {BUBBLES.filter((b) => b.side === "right").map((b, i) => (
            <Bubble key={b.slug} b={b} index={i + 2} onCamera={onCamera} />
          ))}
        </div>
      </nav>
    </section>
  );
}
