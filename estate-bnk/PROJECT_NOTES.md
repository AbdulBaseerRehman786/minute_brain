# Estate BNK website: project notes

This is the running record of decisions, setup steps and what's left to do, so we can pick up where we left off.

_Last updated: 8 December 2026 (end of Phase 1, Step 1)_

---

## Where things stand

**Phase 1, Step 1 is done:** homepage, the four bucket pages, and step-by-step lead forms.

| Phase 1 step | Status |
|---|---|
| 1. Homepage and design, bucket pages, step-by-step forms, WhatsApp button | ✅ Done |
| 2. Database and logins (Supabase); leads saved for real | ⏳ Next |
| 3. Lead routing to brokers, email + WhatsApp alerts, response timer | ⏳ |
| 4. Basic CRM dashboard (Admin / Broker) | ⏳ |
| 5. Listings: public pages + phone-friendly editor for brokers | ⏳ |
| 6. AI chatbot (English, Urdu, Roman Urdu) | ⏳ |
| 7. Go live on a real domain, plus analytics | ⏳ |

---

## Decisions made (and why)

These were decided by Claude because Baseer said "Start" without answering the opening questions. Any of them can be changed.

1. **Code location:** the website lives in the `estate-bnk/` folder of the `minute_brain` repository, on branch `claude/estate-bnk-website-prompt-o0uf4h`. It's completely separate from the Python files in that repo. *It can be moved to its own repository later at no cost; recommended before going live.*
2. **Tech stack:** Next.js 16 (React) with TypeScript. Pages are pre-built, so they load fast on slow phone connections. Plain CSS (one small stylesheet, no heavy framework). Montserrat font, served from the site itself (no Google Fonts request).
3. **Hosting (planned):** Vercel (Pro, about $20/month, since the free plan doesn't allow business use). **Not signed up yet; needs Baseer's OK.**
4. **Database and logins (planned):** Supabase. Free while building; about $25/month once live. **Not signed up yet.**
5. **Buckets come from a config file** (`src/config/buckets.ts`). Adding one more object there automatically creates the homepage card, its page and its form. It moves into the database when the admin dashboard is built.
6. **Logo:** the `/brand` SVG files mentioned in the brief weren't in the project, so the symbol was **redrawn as an SVG from the PNG** (`public/brand/estate-bnk-mark.svg`). It should be swapped for the original files when available.
7. **Logo animation:** the two halves slide together in 0.85 seconds on the homepage. It's switched off for visitors who've asked their phone to reduce motion.
8. **Placeholders:** any business detail we haven't been given shows on the site in an **orange dashed box** reading `[PLACEHOLDER: …]`, so nothing invented ever goes live by accident.
9. **Budget options in forms** (e.g. "1–3 crore", "Rent: under 1 lakh / month") are only answer choices for visitors, not prices we're claiming. They're editable in `src/config/buckets.ts`, so please check they suit your market.
10. **Leads for now:** while there's no database, form submissions are saved to a local file when testing on a computer (`.data/leads.json`), and written to the server log on a live preview. Step 2 replaces this with the real database.
11. **Spam protection:** a hidden "spam trap" field, plus a limit of 5 submissions per visitor every 10 minutes.
12. **Copywriting:** all page text is a draft written from the brief, with no invented statistics. Please review the wording on each bucket page.

---

## What Baseer needs to supply

Everything below currently appears as a placeholder. Edit `src/config/site.ts`, or just send them to Claude.

- [ ] **Main WhatsApp number** (with country code, e.g. 92 300 1234567). Until this is set, the WhatsApp buttons show a dashed "not supplied" circle.
- [ ] **Office address**
- [ ] **Office phone number**
- [ ] **Office email address**
- [ ] **Office hours**
- [ ] **Your father's name**, as he'd like it shown on the site
- [ ] **How fast you promise to reply to a lead** (finishes the sentence "A broker will contact you on WhatsApp …", e.g. "within 2 working hours")
- [ ] **2+ real client testimonials**, with the client's permission (name or initials, and area)
- [ ] **The original logo SVG files** (`estate-bnk-mark.svg`, `estate-bnk-logo-on-black.svg`)
- [ ] **The 12 brokers:** name, email, WhatsApp number, and specialties (property types, and areas for some). Needed for Step 3.
- [ ] **Existing listings:** how many, and where they're kept now. Needed for Step 5.
- [ ] **Domain name:** do you already own one? Needed for Step 7.
- [ ] **Photos** of your father, the team and the office (optional, but very good for trust)
- [ ] **Budget OK?** Roughly $45–75/month in running costs once live

---

## How to see and test it

### Option A: on a computer (for now)

You only need to do steps 1–3 once.

1. Install **Node.js**: go to https://nodejs.org, download the "LTS" version, and install it like any other program.
2. Install **Git**: go to https://git-scm.com/downloads and install it.
3. Open **Terminal** (Mac) or **Command Prompt** (Windows) and paste these lines one at a time:
   ```
   git clone https://github.com/AbdulBaseerRehman786/minute_brain.git
   cd minute_brain
   git checkout claude/estate-bnk-website-prompt-o0uf4h
   cd estate-bnk
   npm install
   ```
4. Then start the site:
   ```
   npm run dev
   ```
5. Open **http://localhost:3000** in your browser.
   - To see it as a phone would, press `F12` (or right-click → Inspect), then click the small phone/tablet icon.
   - Fill in a form all the way through. Your test lead appears in `estate-bnk/.data/leads.json`.
6. Press `Ctrl + C` in the Terminal window to stop it.

### Option B: a live preview link you can open on your phone (recommended)

This needs a free Vercel account. Claude will walk you through it in Step 2 (with your OK first).

### What to check
- Homepage: does the logo slide together nicely? Are the four cards clear on your phone?
- Tap each card and go through each form. Is each question clear? Are any answer choices missing?
- The orange dashed boxes are things we need from you (see the list above).

---

## Project map (for whoever works on it next)

```
estate-bnk/
  src/config/site.ts        Business details, placeholders, areas list, WhatsApp link
  src/config/buckets.ts     The buckets: card text, page text, form questions
  src/app/page.tsx          Homepage
  src/app/[bucket]/page.tsx Bucket pages (one per bucket, built automatically)
  src/app/api/leads/        Receives form submissions
  src/lib/leads.ts          Checks and saves leads (local file for now → database in Step 2)
  src/components/           Logo, header, footer, cards, step-by-step form, WhatsApp button
  src/app/globals.css       All styling (colours at the top)
  src/app/sitemap.ts, robots.ts, opengraph-image.tsx   SEO and WhatsApp/Facebook share preview
  .env.example              List of secret settings (real values never go in the code)
```

Commands: `npm run dev` (test locally), `npm run build` (production build), `npm run typecheck`.

---

## Later phases (from the brief, not started)

- **Phase 2:** 2D map of DHA (Phase 8 first) and Clifton, area price guides, calculators (rental yield/ROI, currency converter, cost of buying with admin-editable fees and taxes), the full Overseas page, SEO area pages and a blog.
- **Phase 3:** plot-level map of DHA Phase 8, an owner portal for overseas clients, full Urdu (right-to-left), and a 3D view if it's fast on phones.
- Also: help setting up Google Business Profile, and a privacy policy page (we collect names and phone numbers).
