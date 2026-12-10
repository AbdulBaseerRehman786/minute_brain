/**
 * The "buckets": the paths visitors pick on the homepage.
 *
 * To add a new bucket, add one more object to the list below. The homepage card,
 * the bucket page (estatebnk.com/<slug>) and its step-by-step form are all built
 * from this list automatically. No redesign needed.
 *
 * (Later, when the admin dashboard exists, this list moves into the database so
 * admins can edit it without touching code.)
 */

import { areaOptions, site } from "./site";

export type IconName = "invest" | "home" | "globe" | "key";

export type Question =
  | {
      id: string;
      kind: "choice"; // pick one; moves on automatically
      label: string;
      help?: string;
      options: string[];
      /** Also show a box where the visitor can type their own answer, with this label. */
      other?: { label: string; placeholder?: string };
      /**
       * Different wording/choices depending on an earlier answer, e.g. commercial
       * sizes in sq ft when they picked "Commercial". First match wins.
       */
      variants?: {
        // only: every answer to `question` is one of these. includes: at least one answer is this.
        when: { question: string; only?: string[]; includes?: string };
        label?: string;
        options: string[];
        other?: { label: string; placeholder?: string };
      }[];
    }
  | {
      id: string;
      kind: "multi"; // pick several, then "Continue"
      label: string;
      help?: string;
      options: string[];
    }
  | {
      id: string;
      kind: "text";
      label: string;
      help?: string;
      placeholder?: string;
      optional?: boolean;
    };

export type Bucket = {
  slug: string;
  title: string;
  cardText: string;
  icon: IconName;
  page: {
    headline: string;
    intro: string;
    points: { title: string; text: string }[];
    formTitle: string;
    ctaLabel: string;
  };
  whatsappMessage: string;
  /** Ask for the visitor's country on the contact step (overseas clients). */
  askCountry?: boolean;
  questions: Question[];
};

/** Size question (replaced the budget question). More options can be added to these lists any time. */
const sizeOptions = ["50 – 500 sq yards", "500 – 1,000 sq yards", "1,000 – 2,000 sq yards", "2,000+ sq yards"];
const commercialSizeOptions = ["100 – 900 sq ft (15 – 100 sq yards)"];

function sizeQuestion(typeQuestion: string): Question {
  return {
    id: "size",
    kind: "choice",
    label: "Which size of plot/house are you looking for?",
    options: sizeOptions,
    other: { label: "Or type your square yardage", placeholder: "e.g. 600 sq yards" },
    variants: [
      {
        // Only commercial picked: sizes in sq ft and sq yards.
        when: { question: typeQuestion, only: ["Commercial"] },
        label: "Which size of commercial property are you looking for?",
        options: commercialSizeOptions,
        other: { label: "Or type the size (sq ft or sq yards)", placeholder: "e.g. 1,200 sq ft" },
      },
      {
        // Commercial plus other types (investors): show both sets.
        when: { question: typeQuestion, includes: "Commercial" },
        label: "Which size are you looking for?",
        options: [...sizeOptions, ...commercialSizeOptions],
        other: { label: "Or type the size (sq yards or sq ft)", placeholder: "e.g. 600 sq yards" },
      },
    ],
  };
}

const timelines = ["Right away", "Within 3 months", "3 – 12 months", "Just exploring"];

export const buckets: Bucket[] = [
  {
    slug: "invest",
    title: "Invest",
    cardText: "Buying and selling through the year? Get deal flow, market insight and speed.",
    icon: "invest",
    page: {
      headline: "For investors who move fast.",
      intro:
        "If you buy and sell through the year, you need a broker who hears about opportunities early, knows what a fair price looks like, and can move the day you decide.",
      points: [
        {
          title: "Deal flow",
          text: "Tell us what you're looking for once. When something fits, your broker contacts you on WhatsApp.",
        },
        {
          title: "Market insight",
          text: `Four decades in Karachi real estate, with specialist knowledge of DHA Phase 8 and Clifton.`,
        },
        {
          title: "Speed",
          text: "Your enquiry goes straight to the broker who specialises in your area and property type.",
        },
      ],
      formTitle: "Tell us what you invest in",
      ctaLabel: "Start: 1 minute",
    },
    whatsappMessage: "Hi Estate BNK, I'm an investor and would like to hear about opportunities.",
    questions: [
      {
        id: "propertyTypes",
        kind: "multi",
        label: "What do you invest in?",
        help: "You can pick more than one.",
        options: ["Plots", "Houses", "Apartments", "Commercial", "Industrial / factory"],
      },
      {
        id: "areas",
        kind: "multi",
        label: "Which areas interest you?",
        help: "You can pick more than one.",
        options: areaOptions,
      },
      sizeQuestion("propertyTypes"),
      { id: "timeline", kind: "choice", label: "When are you looking to act?", options: timelines },
    ],
  },
  {
    slug: "find-a-home",
    title: "Buy or Rent a Home",
    cardText: "Buying or renting a house, apartment or plot to build on. We'll guide you to the right fit.",
    icon: "home",
    page: {
      headline: "Find the right home, safely.",
      intro:
        "Whether you're buying, building or renting, we'll help you understand your options, check the paperwork, and find a place that genuinely fits your family.",
      points: [
        {
          title: "Guidance",
          text: "Honest advice on areas, prices and what to look out for, from people who've worked in Karachi property for 40 years.",
        },
        {
          title: "Safety",
          text: "We help you avoid the common traps: unclear ownership, incomplete paperwork, and pressure to decide on the spot.",
        },
        {
          title: "The right fit",
          text: "Tell us what matters to you and we'll only show you places worth your time.",
        },
      ],
      formTitle: "What are you looking for?",
      ctaLabel: "Start: 1 minute",
    },
    whatsappMessage: "Hi Estate BNK, I'm looking for a home.",
    questions: [
      { id: "intent", kind: "choice", label: "Are you looking to buy or rent?", options: ["Buy", "Rent"] },
      {
        id: "propertyType",
        kind: "choice",
        label: "What kind of property?",
        options: ["House", "Apartment", "Plot to build on", "Not sure yet"],
      },
      { id: "area", kind: "choice", label: "Which area do you prefer?", options: areaOptions },
      sizeQuestion("propertyType"),
      { id: "timeline", kind: "choice", label: "When do you need it?", options: timelines },
    ],
  },
  {
    slug: "overseas",
    title: "Overseas Property Management",
    cardText: "Living abroad? We find tenants, collect rent, handle maintenance and report to you monthly.",
    icon: "globe",
    page: {
      headline: "Your property in Karachi, looked after like our own.",
      intro:
        "For overseas Pakistanis who want to invest at home but have no one they can trust on the ground. We handle tenants, rent, maintenance and paperwork, and you see everything.",
      points: [
        {
          title: "Trust",
          text: "A family-run brokerage with 40 years in Karachi real estate. You'll always know who is responsible for your property.",
        },
        {
          title: "Transparency",
          text: "A monthly report on rent, expenses and the condition of your property, with photos and video from inspections.",
        },
        {
          title: "Peace of mind",
          text: "Finding tenants, collecting rent, maintenance, utility bills and paperwork. We reply in your time zone.",
        },
      ],
      formTitle: "Tell us about your property",
      ctaLabel: "Start: 1 minute",
    },
    whatsappMessage: "Hi Estate BNK, I live abroad and I'm interested in property management in Karachi.",
    askCountry: true,
    questions: [
      {
        id: "situation",
        kind: "choice",
        label: "Where are you right now?",
        options: ["I already own property in Karachi", "I'm planning to buy", "Both"],
      },
      {
        id: "propertyType",
        kind: "choice",
        label: "What kind of property?",
        options: ["House", "Apartment", "Plot", "Commercial", "Not sure yet"],
      },
      { id: "area", kind: "choice", label: "Which area?", options: areaOptions },
      {
        id: "services",
        kind: "multi",
        label: "What would you like help with?",
        help: "You can pick more than one.",
        options: [
          "Finding tenants",
          "Rent collection",
          "Maintenance",
          "Inspections with photos & video",
          "Utility bills & paperwork",
          "Buying a property",
        ],
      },
    ],
  },
  {
    slug: "sell-or-rent-out",
    title: "Sell or Rent Out My Property",
    cardText: "Own a property? List it with brokers who know its true value and the right buyers.",
    icon: "key",
    page: {
      headline: "Sell or rent out with confidence.",
      intro:
        "List with a team that knows what your property is really worth and has the network to find serious buyers and reliable tenants.",
      points: [
        {
          title: "A realistic price",
          text: "We'll give you an honest view of what your property should sell or rent for. You can start with a free valuation request.",
        },
        {
          title: "Serious buyers",
          text: `${site.brokerCount} brokers working DHA, Clifton and beyond, matched to your property type and area.`,
        },
        {
          title: "Negotiation",
          text: "BNK means Buy · Negotiate · Keep. Negotiating the best terms for you is what we do.",
        },
      ],
      formTitle: "Tell us about your property",
      ctaLabel: "Start: 1 minute",
    },
    whatsappMessage: "Hi Estate BNK, I'd like to sell or rent out my property.",
    questions: [
      { id: "intent", kind: "choice", label: "Do you want to sell or rent out?", options: ["Sell", "Rent out", "Not sure yet"] },
      {
        id: "propertyType",
        kind: "choice",
        label: "What kind of property?",
        options: ["House", "Apartment", "Plot", "Commercial", "Industrial / factory"],
      },
      { id: "area", kind: "choice", label: "Where is it?", options: areaOptions },
      {
        id: "details",
        kind: "text",
        label: "Phase, block and size?",
        help: "Optional, but it helps us prepare.",
        placeholder: "e.g. Phase 8, Zone A, 500 sq yd",
        optional: true,
      },
      { id: "timeline", kind: "choice", label: "When would you like to sell or rent it out?", options: timelines },
    ],
  },
];

export function getBucket(slug: string): Bucket | undefined {
  return buckets.find((b) => b.slug === slug);
}

/** The wording and choices to show for a question, given the answers so far. */
export function resolveQuestion(q: Question, answers: Record<string, string | string[]>): Question {
  if (q.kind !== "choice" || !q.variants) return q;
  for (const v of q.variants) {
    const a = answers[v.when.question];
    const picked = Array.isArray(a) ? a : a ? [a] : [];
    if (!picked.length) continue;
    const matchOnly = v.when.only ? picked.every((p) => v.when.only!.includes(p)) : true;
    const matchIncludes = v.when.includes ? picked.includes(v.when.includes) : true;
    if (matchOnly && matchIncludes) {
      return { ...q, label: v.label ?? q.label, options: v.options, other: v.other ?? q.other };
    }
  }
  return q;
}
