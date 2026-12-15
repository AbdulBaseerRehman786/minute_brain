# Estate BNK website: project notes

This is the running record of decisions, setup steps and what's left to do, so we can pick up where we left off.

_Last updated: 9 December 2026 (Phase 1, Step 5: listings done; preview live at https://estate-bnk.vercel.app)_

---

## Where things stand

**Phase 1, Steps 1, 2, 4 and 5 are done, and Step 3 is mostly done.**

**🔗 Preview (for checking, not launched):** https://estate-bnk.vercel.app · Dashboard: https://estate-bnk.vercel.app/admin
- Hidden from Google (`NEXT_PUBLIC_NOINDEX=1`) until launch.
- Baseer has an **admin** login (his mobile number), linked to his broker profile. The temporary password was given in chat; **change it** under Settings → Change my password. Every enquiry is saved, routed to the right broker, and the visitor is told who will contact them. Broker alerts are built but **won't actually send until a WhatsApp and/or email service is set up** (see "Alerts" below). Until then, each alert that would have gone out is recorded in the lead's history.

> ⚠️ **The GitHub repository `minute_brain` is PUBLIC.** Anyone can read the code. No passwords, keys or broker details are in it; those live only in the private database and secure settings. Recommended: make it private (GitHub → the repo → **Settings** → scroll to **Danger Zone** → **Change visibility** → **Private**).

| Phase 1 step | Status |
|---|---|
| 1. Homepage and design, bucket pages, step-by-step forms, WhatsApp button | ✅ Done |
| 2. Database (Supabase); leads saved for real, security rules for logins | ✅ Done |
| 3. Lead routing to brokers, email + WhatsApp alerts, response timer | 🟡 Built and tested; alerts need WhatsApp/email accounts; timer gets scheduled at go-live |
| 4. Basic CRM dashboard (Admin / Broker) | ✅ Done (first real logins get created at go-live) |
| 5. Listings: public pages + phone-friendly editor for brokers | ✅ Done |
| 6. AI chatbot (English, Urdu, Roman Urdu) | ⏳ Next |
| 7. Go live on a real domain, plus analytics | 🟡 Preview is live on Vercel; real domain, Pro plan and launch switches still to do |

---

## Saved versions (restore points)

To go back to one of these, ask Claude: "restore the website to the saved version from <date>". Every version is kept in GitHub history, and Vercel keeps each live version, so a restore is quick and nothing is lost.

| Saved | Website code (GitHub commit) | Live site (Vercel deployment) | What it includes |
|---|---|---|---|
| 10 Dec 2026 | `bb09bc8` on branch `claude/estate-bnk-website-prompt-o0uf4h` | `dpl_C7WXuWDkh5Y9AFg75sQP2r7RJrhR` | Off-white/charcoal colours, size question instead of budget, Sami ur Rehman on homepage, valuation box under the 4 options, "You can pick more than one" hint, Taxes & fees page + calculator, one-second greeting |

**14 Dec 2026:** Baseer asked to go back to the previous website, so the site was restored to the 10 Dec saved version. That undid the coastline scene preview (/new-home) and the "Find a Home" → "Buy or Rent a Home" rename. The scene work is kept in GitHub history (commit `5ff985a`) and can be brought back any time.

The database (leads, brokers, listings, settings) isn't part of these saves: website changes don't touch it.

## Decisions made (and why)

These were decided by Claude because Baseer said "Start" without answering the opening questions. Any of them can be changed.

1. **Code location:** the website lives in the `estate-bnk/` folder of the `minute_brain` repository, on branch `claude/estate-bnk-website-prompt-o0uf4h`. It's completely separate from the Python files in that repo. *It can be moved to its own repository later at no cost; recommended before going live.*
2. **Tech stack:** Next.js 16 (React) with TypeScript. Pages are pre-built, so they load fast on slow phone connections. Plain CSS (one small stylesheet, no heavy framework). Montserrat font, served from the site itself (no Google Fonts request).
3. **Hosting (planned):** Vercel (Pro, about $20/month, since the free plan doesn't allow business use). **Not signed up yet; needs Baseer's OK.**
4. **Database and logins:** Supabase, on the **Free plan** ($0). Project "Estate Bnk" (ID `cftdniqqwddycouoazpt`), in the Seoul region. Seoul was picked at sign-up instead of Mumbai; it's fine because visitors' pages don't come from the database. Recommend the **Pro plan (~$25/month)** once live, so the project never goes to sleep. *Not upgraded; needs Baseer's OK.*
5. **Buckets come from a config file** (`src/config/buckets.ts`). Adding one more object there automatically creates the homepage card, its page and its form. It moves into the database when the admin dashboard is built.
6. **Logo:** the `/brand` SVG files mentioned in the brief weren't in the project, so the symbol was **redrawn as an SVG from the PNG** (`public/brand/estate-bnk-mark.svg`). It should be swapped for the original files when available.
7. **Logo animation:** the two halves slide together in 0.85 seconds on the homepage. It's switched off for visitors who've asked their phone to reduce motion.
8. **Placeholders:** any business detail we haven't been given shows on the site in an **orange dashed box** reading `[PLACEHOLDER: …]`, so nothing invented ever goes live by accident.
9. **Size question instead of budget** (Baseer's change, Dec 2026). The Invest and Find a Home forms ask "Which size of plot/house are you looking for?": 50 – 500, 500 – 1,000, 1,000 – 2,000 or 2,000+ sq yards, or the visitor types their own size. Someone looking only for commercial property sees "100 – 900 sq ft (15 – 100 sq yards)" plus a typed sq ft/sq yards box. An investor who picks commercial alongside other types sees both sets. Options are lists at the top of `src/config/buckets.ts` (`sizeOptions`, `commercialSizeOptions`), so more can be added any time. The answer is stored in the `size_wanted` column (migration `0007_size.sql`); older leads still show their budget.
10. **Leads are saved in the database** (table `leads`). The key facts (buy/sell/rent, property type, area, size wanted, timeline) are pulled out of the answers for routing and stats, and every answer is also kept as given. Where each lead came from (page, referrer, campaign) is recorded too. If the database settings are ever missing, a computer test falls back to a local file (`.data/leads.json`).
11. **Spam protection:** a hidden "spam trap" field, plus a limit of 5 submissions per visitor every 10 minutes.
12. **Copywriting:** all page text is a draft written from the brief, with no invented statistics. Please review the wording on each bucket page.
13. **Database security:** every table has Row Level Security switched on. Visitors who aren't logged in can't read or write anything directly; only the website's server can add leads. Brokers will see only leads assigned to them, and admins see everything. This was tested with pretend brokers in a test that was undone afterwards. Supabase's security check is clean apart from two intentional notes: logged-in users can call `is_admin()` and `my_broker_id()`, which the rules need and which only reveal the caller's own role.
14. **Database changes are kept as files** in `supabase/migrations/` (run in number order), so the database can be rebuilt exactly.
15. **Colours changed** (Baseer's change, Dec 2026). The brief's black background and #00B4FF blue were replaced with an **off-white background (#FAF9F6)** and **charcoal (#1C1C1C)** for buttons, highlights, the logo and text. Grey text is #5C5C62 (easy to read on off-white). Placeholders stay amber so they're easy to spot. All colours are set at the top of `src/app/globals.css`; the dashboard, browser tab icon and link-preview image follow the same colours.
16. **Taxes & fees page** (`/taxes-and-fees`, Baseer's request, Dec 2026). The homepage has a "Be more informed" box (below the valuation box) with a button to this page. It covers advance tax on buying (236K) and selling (236C), capital gains tax, the overseas Pakistani filer rate, what changed in July 2026, and a small advance-tax calculator. **Federal rates come only from FBR's own documents** (rate card, Finance Act 2026, FBR circulars), all linked on the page. **Sindh stamp duty/registration, society transfer fees and the annual Sindh property tax are described without numbers**, because no official current figure could be confirmed. Baseer can supply the figures he uses and we'll add them. All rates live in `src/config/fees.ts`: **check them every year after the budget (1 July)** and update `lastChecked`. This needed the FBR sites (fbr.gov.pk, download1.fbr.gov.pk) added to the environment's allowed hosts.
17. **Greeting** (Baseer's request, Dec 2026). The first time someone opens the homepage in a browser session, an off-white layer shows only the logo and "Welcome" for about a second, then fades to reveal the homepage. The logo is the homepage's own logo, kept above the layer, so it doesn't move or change size; the rest of the page fades in around it. It plays once per session (reloading or coming back to the homepage doesn't replay it), only on the homepage, and it's skipped for visitors whose phone asks for reduced motion. No button; nothing waits on it. Code: `src/components/Greeting.tsx` and the "Greeting" section of `globals.css`. Change the word "Welcome" in `src/app/(site)/page.tsx`.
18. **Office plots + categories on Listings** (Baseer's request, 14 Dec 2026). The 23 typed plots from Baseer's sheet were added as published "for sale" plot listings with **no broker** (the office's own stock): enquiries on them go to the **admin queue**, not round-robin (`saveLead` in `src/lib/leads.ts`). Demand on the sheet was read as **crore** (60 = PKR 60 crore). Phase 8 plots are under "DHA Phase 8"; Phase 6 plots under "DHA (other phases)" with "Phase 6" in the street field. Only clear abbreviations were spelled out (st → Street, cor → corner, kh → Khayaban-e-). **To confirm with Baseer:** "Al M 3", "Def Street 4", and "Khayaban-e-Shahbaz" (sheet says "kh Shabaz"). The two handwritten lines were left out for now. **Plot numbers are private:** they live in a separate table, `listing_private` (migration 0008), which visitors can't read at all; the team sees them in the dashboard list and editor ("Plot / house number, team only"). Plot numbers are **never stored in this repo** (it's public); they were inserted straight into the database. The public `/listings` page now has **category tabs** (All, Plots, Houses & bungalows, Apartments, Commercial, Industrial & factories) with counts; "All" shows each category as its own section (first 6, then "See all"). Admins can set a listing's broker to "No broker: enquiries go to the admin queue".
19. **Office photo banner** (Baseer's request, 14 Dec 2026). The homepage opens with a full-width banner of the office at dusk (`public/brand/office-dusk*`), about 55% of the screen on phones and 66% on computers. The building is never cropped (only road, from the bottom). Because the photo is portrait, wide screens show a pre-blurred, darkened mirror of the same photo at the sides (a tiny image inlined in `globals.css`, so it also acts as the loading placeholder), blended into the sharp photo. The bottom fades into the off-white page; the logo, headline and buttons ("How can we help?" → the four options, "See listings") sit over the fade. A very slow zoom plays, turned off for "reduce motion" users. **Photo clean-up:** the BankIslami sign is blurred and the person on the entrance stairs was removed (stairs filled in). Images are AVIF/WebP at 480/720/864 px wide plus a JPG fallback; 864 px is the original's full width, so a **higher-resolution original** would look sharper on big screens. The hero's separate "ESTATE BNK" wordmark was dropped (the menu bar already shows it). The greeting still works: the logo stays put and the office appears around it.
20. **Key details on listings** (Baseer's answers, 14 Dec 2026). Listings now have four public fields: **Facing**, **Location** (corner, main road, cul-de-sac, etc.), **Road width** and **Paperwork** (migration 0009). They show on the listing page, as a short line on each card ("West-facing · Corner"), and in the dashboard editor (with suggestions; blank = not shown). Baseer answered for 20 of the 23 office plots (all transfer-ready). Changes from his answers: the 200 sq yd plot on "AL M 3" (PKR 35 crore) moved to **Commercial**, and "AL M 3" is **Al-Murtaza Commercial, Lane 3** (applied to both plots on that street); "Def st 4" is **Defence Street 4**; the 2,000 sq yd Roomi + Street 28 plot, the 1,000 sq yd Street 28 plot (PKR 41 crore) and the Sahil 16 plot are corner plots. **Still to do:** key details for the two Phase 6 200 sq yd plots (Nishat, Shahbaz) and the PKR 36 crore Al-Murtaza plot, left for later at Baseer's request, and whether they are commercial. (Plot numbers are never written in this repo.)
21. **Dimensions** (Baseer's pen notes on the plot sheet, 14 Dec 2026). New public field "Dimensions" (feet, e.g. "120 × 150 ft"; migration 0010), shown on the listing page, on the cards and in the dashboard editor. Filled for 22 of the 23 office plots; the Tipu + Street 37 plot had only a dash. Written exactly as on the sheet. Two don't multiply out to their listed size (the 1,000 sq yd Qasim plot and the 2,000 sq yd Beach Street 1 plot); Baseer confirmed the figures are correct: they are irregular plots. At his request their sizes were changed to the actual areas (955 and 1,867 sq yd) and both carry an "Irregular plot" label (a Location option in the editor).

---

## Database setup (done, recorded here for reference)

What's in the database (Supabase → **Table Editor**):

| Table | What it holds |
|---|---|
| `leads` | Every enquiry: who, what they want, where it came from, status, assigned broker |
| `lead_events` | History of each lead (created, assigned, status changes, reminders) |
| `lead_notes` | Notes and follow-up reminders on a lead |
| `brokers` | The 12 brokers, their specialty tags and areas (filled in during Step 3) |
| `profiles` | One per login, with the role **admin** or **broker** |
| `settings` | Adjustable numbers: response timer (30 min), escalate after (60 min), listing stale after (30 days) |

**How to see enquiries now:** log in at https://supabase.com/dashboard, open the **Estate Bnk** project, click **Table Editor** in the left menu, then **leads**. (The CRM dashboard in Step 4 will make this much nicer.) There's one test enquiry named "TEST LEAD (delete me)". To delete it, tick its row and click **Delete**.

**Where the keys live:**
- In this cloud workspace, a Supabase **access token** is stored securely in the "Estate BNK website" environment settings (not in the code). It expires in 30 days, or Baseer can delete it any time under Supabase → Account preferences → Access Tokens. Keep it until Phase 1 is finished, because more tables are coming.
- The website's own keys (`NEXT_PUBLIC_SUPABASE_URL`, `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY`, `SUPABASE_SECRET_KEY`) are in `.env.local`. That file is **never** saved to GitHub. When we go live, the same three values get pasted into Vercel's settings (Claude will give step-by-step instructions).

## Hosting (preview)

- **Vercel** project `estate-bnk`, on Baseer's account (Hobby plan, free). Address: https://estate-bnk.vercel.app
- Settings stored in Vercel (Project → Settings → Environment Variables): `NEXT_PUBLIC_SITE_URL`, `NEXT_PUBLIC_NOINDEX`, `NEXT_PUBLIC_SUPABASE_URL`, `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY`, `SUPABASE_SECRET_KEY` (sensitive), `CRON_SECRET` (sensitive).
- How it's updated: Claude uploads a new version with the Vercel command-line tool, using a Vercel token stored in this workspace's secure settings (expires in 30 days). `.vercelignore` makes sure the private `.env.local` file is never uploaded.
- Supabase login "Site URL" is set to the preview address.
- Tested on the live preview: all pages load (most in under 0.4 s); a real enquiry was routed and showed in the live dashboard; every dashboard page works. The test data was deleted afterwards.

**Before real launch (Step 7):**
- [ ] Upgrade Vercel to **Pro (~$20/month)**, required for business use, and Supabase to **Pro (~$25/month)** (Baseer's OK needed)
- [ ] Buy/connect the domain (e.g. estatebnk.com) and set `NEXT_PUBLIC_SITE_URL` to it
- [ ] Remove `NEXT_PUBLIC_NOINDEX` so Google can list the site, then submit the sitemap in Google Search Console
- [ ] Schedule the response-timer check (`/api/cron/lead-timers`) every 5 minutes. Vercel Hobby only allows once a day, so this needs Pro or a Supabase schedule.
- [ ] Connect GitHub to Vercel so every saved change deploys automatically
- [ ] Replace every orange PLACEHOLDER box with real details
- [ ] Recommended: turn on two-factor login for the Vercel account (https://vercel.com/account/settings/authentication) and the Supabase account

## Listings (Step 5)

**Public website**
- `/listings`: all available and under-offer properties, newest first, with filters (buy/rent, property type, area). The homepage shows the 3 latest when there are any.
- `/listings/<id>`: swipeable photos; price in crore/lakh with **"Last updated [date]"**; size, phase/block, bedrooms; description.
- A short **"Interested?" form** (name + WhatsApp) **goes straight to the broker who owns the listing**, and the visitor is told their name. Plus an "Ask on WhatsApp" button.
- Good share previews (title, price, first photo) and listing schema for Google; listings are in the sitemap.
- Sold/rented listings disappear from the list; their page says "no longer available" and offers to find similar.

**Dashboard (Listings tab), built for phones**
- *Add listing*: sale/rent, type, area, phase/block, size (sq yd / kanal / sq ft), bedrooms/bathrooms (houses/apartments), price with a live **"= PKR 4.5 crore"** helper (or *Price on request*), title, details, photos, status (Available / Under offer / Sold-rented), *Show on the website*.
- **Photos are shrunk on the phone before uploading**: a 3000-pixel camera photo became a 26 KB website photo plus a 7 KB thumbnail, so they're fast on slow connections. Brokers can choose the cover photo and remove photos.
- Brokers edit **only their own** listings (enforced by the database). They can view everyone's, to help clients. Admins edit all and choose the owner.
- **Stale flag:** listings not updated for 30 days (adjustable in Settings) show "Needs updating", with a banner on the broker's Leads page and a one-tap **"Still accurate"** button.
- Deleting asks for confirmation and removes the photos too. Setting the status to Sold/rented is preferred, to keep the record.

**Tested** with two temporary brokers on a phone-sized screen:
- Adding a listing with photos, choosing a cover photo
- The public list, filters, homepage section and listing page
- A visitor enquiry reaching the listing's broker
- The second broker getting view-only access
- The 30-day flag and "Still accurate"

All test data and photos were deleted afterwards.

**Not yet:** WhatsApp alerts for stale listings (shown in the dashboard for now); area price guides (Phase 2).

## Team dashboard (Step 4)

Address: **`/admin`** on the website (e.g. `https://www.estatebnk.com/admin` once live). Hidden from Google.

**Logging in**
- Team members log in with their **mobile number** (e.g. 0300 1234567) or an email, plus a password.
- **Nobody can sign themselves up.** Only an admin can create a login (Team → a broker → *Create login*). The dashboard then shows a temporary password **once**, with a *Send on WhatsApp* button to pass it on.
- Forgot password? An admin clicks *Reset password* on the Team page. Anyone can change their own password (brokers: *Account*; admins: *Settings*).
- Behind the scenes, a mobile-number login is stored as `923001234567@team.estatebnk.invalid`. It can never receive email; it's only a login name.

**What brokers see:** only **their own leads** (enforced by the database itself, not just the screens).
- **Leads:** Open / New / Won / Lost / All, with a "No contact yet" badge when the response timer has passed
- **Follow-ups due** box at the top (today's and overdue reminders from notes)
- **Lead page:** one-tap **WhatsApp** (with a ready-made greeting) and **Call** buttons, the **stage** buttons (New → Contacted → Viewing → Negotiation → Closed won/lost), all the client's answers and where the lead came from, **notes** with an optional follow-up reminder, and the full **history**
- Moving a lead out of "New" counts as **contacted** and stops the reminder timer

**What admins see, in addition:**
- **All leads**, filter by broker or the **admin queue**
- **Reassign** a lead to a broker, or back to automatic rotation. The new broker is alerted and their timer restarts.
- **Stats:** leads, deals won, win rate, typical first response; a broker table (leads, % contacted, typical response, won, win rate); leads by service, area and source (campaign); and the pipeline. Periods: 30 days, 90 days, 12 months, all time.
- **Team:** edit each broker's specialties, areas, backup and active flags (this is how routing rules are changed, with no code); add brokers; create, reset or remove logins; make someone an admin
- **Settings:** response timer minutes, alert-admins-after minutes, who receives admin alerts, listing "stale" days

**Security**
- Brokers can't change who a lead belongs to or the client's details, even by bypassing the screens. The database refuses it (tested).
- A broker opening another broker's lead gets "not found" (tested).

**Tested end to end** on a phone-sized screen with a temporary admin and a temporary broker:
- Logging in, including a wrong password
- Creating a broker and their login
- Leads arriving and being routed
- A broker working their lead (stage, note, follow-up)
- The broker being blocked from others' leads and from Stats
- An admin reassigning, and the stats and settings pages
- Logging out

All test accounts and data were deleted afterwards.

**Logins:** Baseer's admin login exists (created when the preview went live). He creates everyone else's from the Team page.

**Not yet:** WhatsApp/email reminders for note follow-ups. For now they show in the dashboard's "Follow-ups due" box.

## Lead routing (Step 3)

**Brokers:** 8 brokers are in the database (table `brokers`), with their WhatsApp numbers and specialty tags. Their details are **only** in the database, never in the code, because the repository is public.

**How a lead's category is worked out** (`src/config/routing.ts`):

| Visitor's answers | Category |
|---|---|
| Overseas Property Management (any) | overseas |
| Looking to rent, or renting a property out | rentals |
| Plot / plots / plot to build on | plots |
| House, houses, apartment(s) (incl. bungalows) | residential |
| Commercial | commercial |
| Industrial / factory | industrial |
| Find a Home + "Not sure yet" | residential |

**How a broker is chosen** (database function `route_lead`, in `supabase/migrations/0004_routing.sql`):
1. Brokers tagged for that category **and** that specific area (e.g. the Bahria Town specialist gets Bahria Town leads)
2. Otherwise: brokers tagged for that category who work in any area
3. Otherwise: **backup** brokers ("specialises in everything"). They also receive overseas and industrial leads, since nobody else specialises in those yet.
4. Otherwise: nobody → **admin queue** (lead stays unassigned and admins are alerted)

Within each group it **rotates fairly**: whoever got a lead longest ago goes next. Admins will change tags, areas, the backup flag and "active" from the dashboard (Step 4). For now they can be edited in Supabase → Table Editor → `brokers`.

**Tested** with 11 test enquiries: plots rotated between the 3 plot brokers in turn, commercial, rentals, houses and Bahria Town each went to their specialist, overseas and factory went to the backup broker, and switching off the backup sent a lead to the admin queue. All test data was then deleted, and the rotation reset.

**Visitor's thank-you message** now names the broker: "*[broker name]*, our broker who specialises in what you're looking for, will contact you on WhatsApp …"

**Response timer** (`src/lib/lead-timers.ts`, settings in the `settings` table):
- Lead still "new" after **30 min** → reminder to the broker (once)
- Still "new" after **60 min** → alert to admins (once), who can reassign
- Unassigned for over **30 min** → alert to admins (once)
- The timer stops when the broker moves the lead out of "New" (e.g. to "Contacted")
- Admin alerts currently go to Baseer's number (setting `admin_alert_whatsapp`). Add his father's number once supplied.
- ⏳ **Scheduling:** the check runs at `/api/cron/lead-timers` (protected by `CRON_SECRET`). It gets scheduled to run every 5 minutes when the site goes live.
- Not yet: pausing the timer outside office hours (needs the office hours).

### Alerts: options and costs (Baseer to choose)

| Option | What it is | Cost | Effort | Verdict |
|---|---|---|---|---|
| **A. Official WhatsApp Business Platform (Meta)** | Alerts sent automatically from an Estate BNK WhatsApp number | About **$0.015 (≈ PKR 4) per alert**; ~100 leads/month is roughly **$2–5/month** | Medium: needs a Meta Business account, **a phone number not already used on WhatsApp** (e.g. a new SIM), and 3 message templates approved by Meta (usually within a day) | ✅ **Recommended**: official and reliable |
| B. Email alerts (Resend) | Alert emails to each broker | **Free** up to 3,000 emails/month | Easy, but needs the brokers' email addresses and our own domain (to send from it) | ✅ Add alongside A as a backup |
| C. Unofficial free WhatsApp bots (e.g. CallMeBot) | Free alerts via a third party | Free | Each broker activates it themselves | ❌ Not recommended: no guarantee, can stop working any time |

Pakistan rate per Meta's pricing as reported Sept–Oct 2026 (utility messages are billable from 1 Oct 2026). To be re-checked on Meta's official pricing page before signing up.

**WhatsApp message templates to submit to Meta** (category: *Utility*, language: *English*):
- `new_lead_alert`: "New Estate BNK lead for you: {{1}}. Client: {{2}}, WhatsApp {{3}}. Please contact them and mark the lead as contacted."
- `lead_reminder`: "Reminder: your Estate BNK lead {{1}} ({{2}}) has not been marked as contacted yet. Please reply to the client now."
- `admin_alert`: "Estate BNK admin alert: {{1}}. Lead: {{2}}, client WhatsApp {{3}}."

## What Baseer needs to supply

Everything below currently appears as a placeholder. Edit `src/config/site.ts`, or just send them to Claude.

- [x] **Main WhatsApp number**: supplied 15 Dec 2026; stored only in Vercel as `NEXT_PUBLIC_WHATSAPP_NUMBER` (not in this repo). Was: (with country code, e.g. 92 300 1234567). Until this is set, the WhatsApp buttons show a dashed "not supplied" circle.
- [ ] **Office address**
- [ ] **Office phone number**
- [ ] **Office email address**
- [ ] **Office hours**
- [x] **Your father's name**: Sami ur Rehman (added Dec 2026)
- [ ] **How fast you promise to reply to a lead** (finishes the sentence "A broker will contact you on WhatsApp …", e.g. "within 2 working hours")
- [ ] **2+ real client testimonials**, with the client's permission (name or initials, and area)
- [ ] **The original logo SVG files** (`estate-bnk-mark.svg`, `estate-bnk-logo-on-black.svg`)
- [x] ~~Brokers~~: 8 supplied and added to the database
- [ ] **Brokers' email addresses** (optional, for email alerts)
- [ ] **Stamp duty, registration and society transfer fees** you quote clients for DHA, Clifton etc. (optional), so the Taxes & fees page can show figures. Also your **commission**, if you want it on that page.
- [ ] **Your father's WhatsApp number**, for admin alerts (and his email for his dashboard login)
- [ ] **Choose the alert option** (A recommended, plus B), and for A, a spare phone number/SIM that isn't on WhatsApp
- [ ] **Existing listings:** 23 office plots added (14 Dec 2026). Still to come: the 2 handwritten plots, photos of the plots, and any houses/apartments/commercial listings.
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
   - Fill in a form all the way through. Your test lead appears in `estate-bnk/.data/leads.json`, or in Supabase if you've created `.env.local` with the database keys (see `.env.example`).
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
  src/lib/leads.ts          Checks and saves leads to the database
  src/lib/supabase-admin.ts Server-only database connection (uses the secret key)
  src/config/routing.ts     Visitor answers → routing category
  src/lib/notify.ts         WhatsApp (Meta) + email (Resend) alerts, logged to lead history
  src/lib/lead-timers.ts    Response timer: reminders and admin escalation
  src/app/api/cron/lead-timers/  Scheduled endpoint for the timer
  src/app/(site)/           Public website pages (own header/footer)
  src/app/admin/            Team dashboard: login, leads, lead page, stats, team, settings, account
  src/app/admin/actions.ts  Everything the dashboard can change (each checks who's allowed)
  src/lib/auth.ts           Who is logged in; mobile-number logins
  src/lib/supabase-server.ts Database connection as the logged-in person (security rules apply)
  src/proxy.ts              Sends logged-out visitors of /admin to the login page
  src/config/listings.ts    Listing options, crore/lakh price formatting
  src/lib/listings-public.ts Listings as a visitor sees them
  src/app/(site)/listings/  Public listings pages
  src/app/admin/(app)/listings/ Dashboard listing editor, photo upload (resized in the browser)
  src/app/admin/listing-actions.ts Everything that changes listings
  .vercelignore             Keeps private files out of uploads to Vercel
  supabase/migrations/      Database structure and security rules, in order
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
