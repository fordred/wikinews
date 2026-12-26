# Wikinews — Wikipedia current events to mobile in <10 packets

Clean-slate rebuild (2026-12-25): pull-through transforming proxy on
Cloudflare Workers Caching, invalidated by a 1-minute cron poller.
Supersedes the previous push-to-KV design (kept only as rollback).

## Goal and budgets

- Repeat visits in <10 TCP packets (single-file pages, no subresources;
  body ~3.6KB Brotli for a full day ≈ 3 segments @1460 MSS vs 24 before).
  Cold TCP/TLS first visits cannot beat handshake+cert (~14 packets);
  HTTP/3 advertised via `alt-svc`.
- Freshness: Wikipedia edit → visible p95 <2 min for today (cron detects
  ≤60s, tag purge, next request revalidates); historical edits same path.
- Cost $0: Workers/KV free tiers + Wikimedia public APIs. GitHub is not
  in the hot path (its scheduled workflows measured median ~5.5h gaps).

```mermaid
flowchart LR
  subgraph Phone["📱 Mobile browser"]
    U[GET /261224<br/>revalidate with ETag revid]
  end
  subgraph CF["☁️ Cloudflare workers.dev"]
    WC[Workers Caching<br/>Cache-Tag: day-YYYY-MM-DD]
    W[Worker fetch: pull wikitext,<br/>render minimal HTML]
    CRON[Worker cron 1 min<br/>RC poll → purge changed tags]
    KV[(KV registry only<br/>rev:YYYY-MM-DD → revid)]
    WC --> W
    CRON --> KV
    CRON -->|SELF service binding<br/>POST /__admin/purge| W
  end
  subgraph WM["🏛️ Wikimedia API (en.wikipedia.org)"]
    API[revisions ids check · content on change]
  end
  U --> WC
  W --> API
  CRON --> API
```

## Serving (pull)

- Routes: `/` (today, falling back to yesterday while today's page is
  empty), `/YYMMDD`, `/YYYY-MM-DD` (optional `.html`). Range-validated
  before any upstream call: pre-2002-01-01 dates get the bare
  `Not found` page; dates beyond tomorrow render the no-news shell
  directly without an upstream call; missing in-range upstream
  pages likewise 404 with 60s negative cache, rendered as the normal
  day-page shell (nav/date header, footer) with a "No news for this
  date." message — bare `Not found` is kept only for pre-archive/no-date routes.
- On miss: single content fetch (returns revid too). Conditional
  requests (`If-None-Match`) and HEAD use a cheap ids-only revid check
  first → `304` when unchanged. HEAD skips content fetch.
- Archive routes `/archive`, `/archive/YYYY`, `/archive/YYYY-MM`
  (pure date math, long-cached, tagged `archive…`).
- `/robots.txt` and `/sitemap.xml` (all day URLs 2002→today, generated
  from date math, ETag `sitemap-<today>`, tagged `sitemap,archive`).
- `GET /__admin/status` (same token) returns the revid registry and
  last changing poll summary (`meta:lastpoll` in KV).
- `POST /__admin/purge` — Bearer token from Worker secret
  `ADMIN_TOKEN` (`secret_text` binding; endpoint disabled when unset).
  Body: `{tags:[…]}`, `{days:[…]}`,
  or `{}` (= all `wikinews`-tagged entries). Use after template/CSS
  deploys, since cross-version caching otherwise serves old shells
  until TTL.
- Service worker at `/sw.js`: precaches `/` on install, then
  stale-while-revalidate for same-origin GETs (repeat visits can be
  0 packets). Registered from every page.
- Hardening on all responses: CSP `default-src 'none'` (+ inline
  style/script for SW registration), `nosniff`, `Referrer-Policy:
  same-origin`; content in `<main>`, page date as `<h1>`.
- Response: `Cache-Tag: wikinews,day-<iso>` (+ `current` on `/`),
  `ETag: "<revid>"`,
  attribution footer with `Updated HH:MM UTC` from the revision
timestamp (CC BY-SA). Nav at top: ← Yesterday, centered date,
  Tomorrow → (disabled when the adjacent page cannot exist yet).
- TTLs: today `max-age=30, s-maxage=60, SWR 120, stale-if-error 86400`;
  yesterday `300/300, SWR 3600`; historical browser `max-age=300` with
  edge `s-maxage=3600, SWR 86400, stale-if-error 604800`
  (cross-version caching on, so deploys stay warm).
  (Edge may strip `ETag`/`Cache-Tag` client-side;
  cache layer still revalidates correctly — observed.)

## Invalidation

Cron (`* * * * *`, the only schedule): RecentChanges 10-min overlap
window (namespace 100, day-page titles) + forced today/yesterday revid
check. On revid change vs KV registry: write `rev:<iso>`, then
purge via the `SELF` service binding to `/__admin/purge`
(+ `current`/`archive`/`sitemap` tags as applicable) — direct
scheduled-handler `ctx.cache.purge` was observed live **not**
evicting other PoPs, while the fetch-context endpoint purge does;
the binding is required because a same-zone global `fetch()` to our
own workers.dev URL never invokes the handler (edge 404; found
2026-12-26 via Worker Issues `a156ba1c…` — external curl/node
purges returned 200 in telemetry while every cron self-fetch
404'd; the earlier spike passed via the direct-purge fallback in
the local PoP) — then warm-fetch (also via `SELF`) the purged hot
day pages so first visitors hit cache.
No KV page storage, no sweep/seeding — archive is pull-on-demand back
to 2002-01-01 (sporadic before 2003; missing dates 404 gracefully).

Rendering (`worker/src/render.ts`): modern `top=no` and legacy
`|content=` wrapper eras (incl. leading-comment 2004 pages), `;`/`'''`
section headings, nested `*` lists, `[[links]]`, external source links,
template/comment/ref stripping, full escaping. Measured ~43µs/page on a
CF isolate; busy poll invocation ~0.2–0.5ms of the 10ms CPU cap.

## Quotas (free tier)

| resource | usage | limit |
|---|---|---|
| Worker requests | cron 1,440/day + visits/misses | 100,000/day |
| KV reads/writes | poller only; writes ≈ edits/day | 100k / 1k per day |
| CPU | ~0.5ms typical invocation | 10ms |
| Subrequests | ≤3/invocation | 50 |
| Wikimedia API | ~1.5k/day typical, UA + `maxlag=5` | — |

## Failure modes

- Upstream down: `stale-if-error` serves cache copies; no copy → 502 (30s).
- Quota exhausted (1027): serving/polls pause until 00:00 UTC; first
  poll after reset re-invalidates hot tags.
- Renderer surprise: text-length guard (<40 chars → treat as empty);
  new Worker version = new cache keys by default, so deploys bypass
  stale-cache entries automatically.

## Rollout status

- [x] Spike: Workers Caching on workers.dev (MISS→HIT, tag purge evicts,
      conditional 304 flow) — temp account, deleted after test
- [x] TypeScript rebuild (`worker/src/*.ts`), 12/12 tests, `tsc` clean
- [x] Local wrangler-dev verification (pull, 304, scheduled poll, 2003 page)
- [x] Deployed directly over `wikinews` script 2026-12-25:
      `wikinews.ford-red.workers.dev`, cache enabled, cron `* * * * *`,
      KV registry namespace `wikinews-registry`
- [x] Improvements 1–6 deployed (2026-12-25): single-fetch miss path,
      `wikinews` all-tag + admin purge (proven live: wrong token 403,
      correct token purge → MISS→HIT), archive routes, 27 tests green
      (serve/poll/admin/archive paths), CSP/main/h1 hardening,
      service worker served at `/sw.js`
- [x] Improvements 1–7 deployed (2026-12-26): worker CI (push/PR
      test+typecheck), hourly freshness watchdog workflow (self-heals
      drift via admin purge), updated-timestamp footer, robots/sitemap,
      admin status endpoint, warm-on-purge; wrangler login done and
      `deploy --dry-run` validates the config
- [x] Verified live: nav states, footer, 304 conditional, 2003 page,
      future-date 404, compressed sizes (today 1,055B partial day;
      full day ~3.6KB ≈ 3 segments)
- Rollback: JS v1 bundle preserved at `worker/legacy/wikinews-v1.bundle.mjs`;
  old KV namespace (page store) intentionally left intact. GitHub Pages
  legacy site still published as further fallback.

## Deploy notes

Auth is a scoped Cloudflare API token (`wikinews-deploy`: Workers Scripts
Read+Write, this account only) via `CLOUDFLARE_API_TOKEN` env or the macOS
Keychain item `wikinews-deploy-token`; wrangler's interactive OAuth login
is not used (it expired mid-session 2026-12-26 and broke deploys).
Preferred: `ADMIN_TOKEN=... node scripts/deploy.mjs` — bundles via
esbuild and uploads via API with `workers/commit_sha` +
`workers/message` version annotations (git SHA + subject), so every
deployment records its source commit. Auth: `CLOUDFLARE_API_TOKEN` env
or the wrangler OAuth token from `wrangler login`. `--dry-run` prints
the exact metadata without uploading.

`cd worker && npx wrangler deploy` also works (config carries cache
block, cron, KV binding, `secrets.required`) but does **not** set
commit annotations for local deploys (verified 2026-12-25, even with
`GITHUB_ACTIONS=true`/`GITHUB_SHA` env set) — versions then carry only
`workers/triggered_by`. Schedules and the workers.dev route are
separate resources that persist across uploads; if creating them fresh:
`PUT …/workers/scripts/wikinews/schedules` with a bare array body
`[{cron: "* * * * *"}]`, and enable the route via
`POST …/scripts/wikinews/subdomain {enabled: true}` (omitting this
causes error 1042 on workers.dev). API upload metadata gotcha: the field
is `cache_options`, not wrangler's `cache`.
