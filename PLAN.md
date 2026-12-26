# Wikinews — Wikipedia current events to mobile in <10 packets

Pull-through transforming proxy on Cloudflare Workers Caching,
invalidated by a 1-minute cron poller. No page storage: any day page
since 2002-01-01 renders on demand from Wikimedia APIs.

## Goal and budgets

- Repeat visits in <10 TCP packets (single-file pages, no subresources;
  measured full-day Brotli 3.2–5.3 KB ≈ 2–4 segments @1460 MSS depending
  on the day; partial today ~1 KB ≈ 1 segment. Cold TCP/TLS first
  visits cannot beat handshake+cert (~14 packets); HTTP/3 advertised
  via `alt-svc`).
- Freshness: Wikipedia edit → visible p95 <2 min for today (cron detects
  ≤60s, tag purge, next request revalidates); historical edits same path.
- Cost $0: Workers/KV free tiers + Wikimedia public APIs. GitHub is not
  in the hot path (its scheduled workflows measured median ~5.5h gaps);
  the hourly watchdog is a backstop only.

```mermaid
flowchart LR
  subgraph Phone["📱 Mobile browser"]
    U[GET /261224<br/>revalidate with ETag revid]
  end
  subgraph CF["☁️ Cloudflare workers.dev"]
    WC[Workers Caching<br/>Cache-Tag: day-YYYY-MM-DD]
    W[Worker fetch: pull wikitext,<br/>render minimal HTML]
    CRON[Worker cron 1 min<br/>merged RC poll → purge changed tags]
    KV[(KV registry only<br/>rev:YYYY-MM-DD → revid + metadata)]
    WC --> W
    CRON --> KV
    CRON -->|SELF service binding<br/>POST /__admin/purge| W
  end
  subgraph WM["🏛️ Wikimedia API (en.wikipedia.org)"]
    API[revisions ids·size check · content on change]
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
  directly without an upstream call; missing in-range upstream pages
  likewise 404 with 60s negative cache (ETag `0-<iso>-<today>-r…`,
  304-capable), rendered as the normal day-page shell (nav/date header,
  footer) with a "No news for this date." message — bare `Not found` is
  kept only for pre-archive/no-date routes. Query strings 302 to the
  bare path with leading slashes collapsed (`//evil…` cannot become a
  scheme-relative off-origin redirect).
- On miss: single content fetch (returns revid too). Conditional
  requests and HEAD first do a cheap `rvprop=ids|size` check:
  - KV fast path (conditional only): client revid == poller registry
    revid → `304` with zero upstream calls; client behind registry →
    straight to content fetch.
  - Size < 80 bytes = bare empty shell → skip content fetch, try next
    candidate / 404 shell.
  - HEAD with size ≥ 1000 bytes → headers-only `200` from the revid
    (no content fetch/render). Ambiguous sizes (80–999) fall through to
    the content path with the rendered-text (<40 chars) emptiness guard,
    so HEAD/GET parity holds where it matters.
- Archive routes `/archive`, `/archive/YYYY`, `/archive/YYYY-MM`
  (pure date math, long-cached, tagged `archive…`, content-hash ETags).
- `/robots.txt` (ETag) and `/sitemap.xml` (all day URLs 2002→today from
  date math, ETag `sitemap-<today>`, tagged `wikinews,sitemap,archive`).
  The sitemap is **streamed** (~500 URLs per chunk) on a cache miss —
  no 611 KB string build, no KV copy.
- `GET /__admin/status` (same token, `Cache-Control: no-store`, empty
  body for HEAD) returns summary liveness by default (`today`,
  `meta:lastpoll` — poll day, `forcedOk`, `rcOk`/`rcError`, `kvError`;
  the watchdog's only need, no growing registry listing); `?full=1`
  additionally returns the revid registry (KV list metadata +
  pagination; `503` if KV list fails — never a fake-healthy empty
  registry). `POST /__admin/purge` validates strictly: tags match
  `^[a-z0-9][a-z0-9-]{0,63}$`, days are real ISO dates, urls are
  same-origin relative paths; `tags`+`days` union; ≤100 tags/urls per
  call (400 beyond — callers chunk); request body streaming-capped at
  512 KB (413 beyond). All `/__admin/*` routes first pass the
  `ADMIN_LIMITER` ratelimit binding (100 req/60 s per PoP per client IP,
  429 + `Retry-After` beyond; SELF cron calls share the no-IP key at
  ~1/min). Body `{tags:[…]}`, `{days:[…]}`,
  `{urls:[…]}`, or `{}` (= all `wikinews`-tagged entries). Token-gated
  by Worker secret `ADMIN_TOKEN` (`secret_text`); disabled (404) when
  unset. Use after template/CSS deploys.
- Service worker at `/sw.js` (ETag `sw-r<version>`, 304-capable; own CSP
  `default-src 'none'; connect-src 'self'`): precaches `/` + yesterday
  on install (offline fallback), navigations are network-first,
  non-navigations SWR, runtime cache bounded to 16 entries. Registered
  from every page via a Trusted Types policy + CSP SHA-256 hash.
- Speculation rules on day pages: `prefetch` (moderate eagerness) for both
  enabled nav targets, `prerender` (moderate) only for targets before
  today — today's page is never prerendered, because a prerendered
  snapshot can sit for minutes and would bypass the SW network-first
  path and the ~1-minute freshness guarantee. List rules only, so
  external story links are never speculated. `script-src` blocks the
  JSON element unless hashed, and the JSON varies per page, so each
  day-page response (200/304/HEAD/no-news alike) gets its own
  speculation JSON SHA-256 injected into its CSP header.
- Hardening on all responses: CSP `default-src 'none'` (+ hashed inline
  script, `worker-src 'self'`, `style-src` (SHA-256 hashes of both inline style bodies), Trusted
  Types), `nosniff`, `Referrer-Policy: same-origin`,
  `Permissions-Policy: camera=(), microphone=(), geolocation=(), payment=()`,
  HSTS (with inert
  `preload` token), COOP `same-origin`; `img-src data:` (data-URI
  favicon) and `connect-src 'self'` (without it Lighthouse's in-page
  robots.txt fetch is CSP-blocked and the SEO `robots-txt` audit fails
  on a valid file — real crawlers fetch outside page CSP); content in `<main>`, page date
  as `<h1>`. Cross-document view transitions are opted in under
  `prefers-reduced-motion: no-preference` only, and `theme-color` metas
  track the light/dark backgrounds. Disabled nav placeholders use
  opacity 0.6 (0.45 computed to 3.4:1/4.0:1 contrast, below AA).
- Response: `Cache-Tag: wikinews,day-<iso>` (+ `current` on `/`),
  `ETag: "<revid>-<todayIso>-r<renderVersion>"` (todayIso included
  because nav state depends on the current UTC day), attribution footer
  with `Updated HH:MM UTC` from the revision timestamp (CC BY-SA).
  Nav at top: ← Yesterday, centered date, Tomorrow → (disabled when the
  adjacent page cannot exist yet).
- TTLs: browser `Cache-Control` carries `max-age` only (today 30,
  yesterday/historical 300); edge freshness is the former `s-maxage`
  values (60/300/3600) sent as `max-age` in
  `Cloudflare-CDN-Cache-Control` — `s-maxage` itself implies
  proxy-revalidate and disables edge SWR/stale-if-error (RFC 9111
  §4.2.4). SWR/stale-if-error windows unchanged (today 120/86400,
  yesterday 3600/86400, historical 86400/604800; cross-version
  caching on).
  (Edge may strip `ETag`/`Cache-Tag` client-side; cache layer still
  revalidates correctly — observed.)

## Invalidation

Cron (`* * * * *`, the only schedule): one **merged** API request per
minute carries the forced today/yesterday revid check
(`prop=revisions&rvprop=ids`) and RecentChanges page 1
(`list=recentchanges`, namespace 100, 10-min overlap window,
`rcprop=…|loginfo`), paginating RC-only up to 5 pages total (hitting
the cap with `rccontinue` still pending is reported as a degraded
truncation, never a healthy full scan). Real
delete/move rows arrive as `type:"log"` + `logtype` — handled
chronologically (timestamp, then rcid: delete beats an earlier edit,
but a recreate after a delete wins). MediaWiki
HTTP-200 `error` payloads throw (retry only `maxlag`/`ratelimited`)
instead of reading as "no data"; upstream JSON is byte-capped (1 MB)
while streaming and parse errors are not retried.

On revid change vs the KV registry: purge tags first (chunked 50/call
via the `SELF` service binding to `/__admin/purge` — direct
scheduled-handler `ctx.cache.purge` was observed live **not** evicting
other PoPs, and a same-zone global `fetch()` to our own workers.dev URL
never invokes the handler; the binding is required), then write
`rev:<iso>` (value + `{revid}` metadata) only after a successful
global purge. At UTC-day rollover (detected via `day` in
`meta:lastpoll`) the poller additionally purges `archive`+`sitemap`
once — not on every today-page edit. Warm-fetch (via `SELF`, body
streamed to discard) the purged hot day pages (today/yesterday) so
first visitors in the cron's PoP hit cache (other PoPs fill on their
first post-purge visitor). `meta:lastpoll` heartbeat ≤ every 30 min
on quiet polls and ≤ every 5 min on changed polls (edit-storm KV
quota throttle) records `day`, `forcedOk`, `rcOk`/`rcError`,
`kvError`, so degraded polls — including lastpoll/registry KV
failures and any failed purge, rollover-only included — never
masquerade as healthy; the scheduled handler logs when
changed > 0 or degraded.

Rendering (`worker/src/render.ts`): modern `top=no` and legacy
`|content=` wrapper eras (incl. leading-comment 2004 pages), `;`/`'''`
section headings, nested `*` lists, `[[links]]`, external source links,
template/comment/ref stripping, full escaping. Source-link
`aria-label` story context is emitted only for labels that repeat on
the page (capped 80 chars) — unique labels need no disambiguation and
skip the packet cost. External links are constrained to http(s).

## Quotas (free tier)

| resource | usage | limit |
|---|---|---|
| Worker requests | cron 1,440/day + ≤3 SELF/change poll + visits | 100,000/day |
| KV reads | poller registry+lastpoll, conditional fast path, sitemap none (streamed), admin status | 100k/day |
| KV writes | ≈1 registry write/change poll + `meta:lastpoll` ≤288/day (5-min throttle incl. 30-min heartbeat) + rollover | 1k/day |
| CPU | ~0.2 ms/render full day (local measure); sitemap streamed | 10ms |
| Subrequests | cron ≤8 (1 merged + ≤4 RC pages + purge + ≤2 warm); serving ≤2 | 50 |
| Wikimedia API | 1,440/day merged base + RC pagination + warm/miss/conditional; UA + `maxlag=5` | — |

## Failure modes

- Upstream down / API error payload: `stale-if-error` serves cache
  copies; no copy → 502 (30s, tagged with the candidate `day-…` tags so
  a day purge clears it). Oversized wikitext (>100k chars) or upstream
  JSON (>1 MB) → 502, never a missing-day 404.
- Quota exhausted (1027): serving/polls pause until 00:00 UTC; the
  staleness shows in `meta:lastpoll` (`at` age, `rcError`) and the
  watchdog alerts; first poll after reset re-invalidates hot tags.
- Renderer surprise: text-length guard (<40 chars → treat as empty);
  derived `RENDER_VERSION` (FNV-1a over shell CSS/templates, SW logic,
  renderer sources incl. date/title helpers) busts ETags + SW cache
  automatically on any output change.

## Rollout status (2026-12-26)

- Production: `wikinews.ford-red.workers.dev` (Workers Caching on,
  cross-version cache, cron `* * * * *`, KV registry `wikinews-registry`).
- Audit batches A–D implemented: correctness/security (open-redirect
  collapse, date-aware ETags, RC log-event handling, API error payloads,
  rollover purge, chunked purge, admin validation/no-store, 502 day
  tags); ops (deploy purge guarantee + dirty guard + pinned esbuild +
  timeouts + `--rollback`, watchdog cron-liveness check, Bandit moved to
  PR CI, status 503/metadata/pagination, check-sw hardening); perf
  (aria dedupe/cap, merged poll query, yesterday TTL, SW precache/bounds,
  streamed sitemap, size-based HEAD/conditional paths, deploy purge
  gated on render-version change); CI/docs (runtime smoke job via
  wrangler dev, deploy dry-run in CI, tests typechecked, watchdog unit
  tests, this PLAN rewritten to match code).
- Follow-up batch (2026-12-26): RC chronology (timestamp/rcid) +
  truncation/degraded completeness (lastpoll/registry KV failures,
  rollover-only purge failures), lastpoll 5-min change throttle, exact
  CSP-hash unit test, deploy metadata derived from `wrangler.jsonc` +
  post-upload verification (render version, `/`, status, cron
  schedules) + CI dry-run parity assert, status summary mode
  (`?full=1` for registry), purge body cap, `Permissions-Policy`,
  `If-None-Match: *` no-304-on-missing fix, pinned canonical origin,
  dead `buildSitemap` removed (oracle moved to tests), watchdog
  rotating historical-day sample.
- Auto-deploy batch (2026-12-26): `deploy` job in `worker-ci`
  (main-push only, `needs`-gated on all test jobs, deployed-commit
  path filter, `deploy.mjs` unchanged; Workers Builds rejected — no
  purge/verify, deploys before required checks);
  `CLOUDFLARE_API_TOKEN` repo secret set from the Keychain item via
  stdin (value never printed). First cut ran as a separate
  `workflow_run` workflow (`deploy-main.yml`, commit `6ebcddd4f`),
  folded into `worker-ci` the same day after review (one run to watch;
  cancel-in-progress disabled for main pushes so a queueing merge
  cannot kill a deploy mid-upload).
- Interaction batch (2026-12-26): speculation rules (prefetch both nav
  targets, prerender only pre-today; per-page CSP script-src hash
  injected per response — Chrome blocks unhashed speculation JSON, and
  the same Lighthouse pre-flight caught the data-URI favicon needing
  `img-src data:`) + cross-document view transitions,
  `theme-color` metas, disabled-nav contrast fix, footer Archive link,
  `ADMIN_LIMITER` ratelimit binding on `/__admin/*` (deploy.mjs mapping
  + CI parity + regenerated types), upstream retry drain via
  `body.cancel()`, weekly `lighthouse-weekly` gate (>=90 all categories,
  zero binary/numeric audit failures; home + yesterday, mobile).
- CI: `worker-ci` (unit tests, typecheck src+tests, lint/SARIF, deploy
  dry-run + wrangler.jsonc parity, python watchdog tests + Bandit,
  wrangler-dev runtime smoke);
  hourly `freshness-watchdog` (revid drift today/yesterday + rotating
  historical sample + lastPoll liveness, heals
  via admin purge; exit 1 when cron stale/degraded even after healing);
  weekly `lighthouse-weekly` (lab CWV/scored-audit regression gate
  against the live site — no client RUM, by design);
  `deploy` job (auto-deploy on main pushes after all test jobs pass,
  worker-path-filtered via the deployed-commit annotation). Remaining
  workflow logic lives in scripts, runnable locally:
  `scripts/check_deploy_parity.py` (deploy dry-run parity),
  `scripts/runtime-smoke.sh` (workerd smoke), and
  `scripts/lighthouse_gate.py` (weekly gate).

## Deploy notes

Auth is a scoped Cloudflare API token (`wikinews-deploy`: Workers Scripts
Read+Write, this account only) via `CLOUDFLARE_API_TOKEN` env or the macOS
Keychain item `wikinews-deploy-token`; wrangler's interactive OAuth login
is not used (it expired mid-session 2026-12-26 and broke deploys).
Auto-deploy (`deploy` job in `worker-ci`): runs only on pushes to
`main` and only when every test job passes (`needs` — Workers Builds
was rejected: push-triggered `wrangler deploy` has no cache purge or
post-deploy verification and races CI). It resolves the deployed
commit from the live version's `workers/commit_sha` annotation and
deploys via this same script only if `worker/src/**`,
`worker/wrangler.jsonc`, `worker/package*.json`, or
`scripts/deploy.mjs` changed since; an unresolvable deployed commit
defaults to deploy (decision logic in `scripts/deploy_decision.py`,
unit-tested by the `python` job). Repo secrets: `CLOUDFLARE_API_TOKEN` (same
scoped token) + `WIKINEWS_ADMIN_TOKEN` (the watchdog's, mapped to
`ADMIN_TOKEN`); a missing CF secret warns and skips. Workflow
concurrency disables cancel-in-progress for main pushes so a newer
merge cannot cancel a deploy between upload and purge/verify (PR and
branch runs still cancel stale runs). Manual deploy and `--rollback`
are unchanged.
Preferred: `ADMIN_TOKEN=... node scripts/deploy.mjs` — bundles with the
pinned local esbuild (`npm ci` in `worker/` first; never `npx -y`) into a
private temp dir, refuses a dirty tree unless `--allow-dirty`, uploads via
API with `workers/commit_sha` + `workers/message` annotations (git SHA +
subject). The linked esbuild source map is uploaded as the `worker.mjs.map`
multipart part (same shape Wrangler sends; sources normalized relative to
`worker/`), so Workers Issues/log stack traces resolve to TS lines.
It records the previous version id, re-applies observability
script-settings (non-fatally), and purges the `wikinews` edge tag via
`/__admin/purge` **unless** the live `/sw.js` render version already
matches the new bundle (`--force-purge` overrides); purge failure retries
once then exits nonzero (`--allow-stale` to accept). Upload metadata
(bindings, cache options, compatibility date) is derived
from `wrangler.jsonc` at deploy time — unmapped binding keys fail the
deploy loudly instead of being dropped. After purge it verifies the
live deployment (polls `/sw.js` for the new render version, checks
`/` + `/__admin/status`, asserts cron schedules intact) and exits
nonzero on failure unless `--allow-stale`. `--dry-run` prints
the exact metadata without uploading. Rollback:
`node scripts/deploy.mjs --rollback <previousVersionId>` (printed at
deploy time), which redeploys that version at 100% and purges.

`cd worker && npm run deploy` delegates to `scripts/deploy.mjs`
(same annotations/purge/verify). Invoking `npx wrangler deploy`
directly also works (config carries cache
block, cron, KV binding, `secrets.required`) but does **not** set
commit annotations or the purge/previous-version/verification
handling — prefer `scripts/deploy.mjs` for production. Schedules and the workers.dev route are
separate resources that persist across uploads; if creating them fresh:
`PUT …/workers/scripts/wikinews/schedules` with a bare array body
`[{cron: "* * * * *"}]`, and enable the route via
`POST …/scripts/wikinews/subdomain {enabled: true}` (omitting this
causes error 1042 on workers.dev). API upload metadata gotcha: the field
is `cache_options`, not wrangler's `cache`. Note `deploy.mjs` parses
`wrangler.jsonc` as strict JSON — keep it comment-free.
