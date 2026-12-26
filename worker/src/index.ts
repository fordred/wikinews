// Wikinews Worker (pull architecture):
// - Serving: Workers Caching in front; on miss/revalidation this handler
//   pulls the day's wikitext from Wikipedia (single content fetch on miss;
//   revid-only check only for conditional requests), renders minimal HTML,
//   and returns it with Cache-Tag/ETag for the platform cache to store.
// - The scheduled handler (ingest.ts) invalidates changed days' tags
//   within ~1 minute of a Wikipedia edit. No page storage.
// - Routes: / (today), /YYMMDD, /YYYY-MM-DD, /archive[/YYYY[-MM]],
//   /sw.js (service worker), POST /__admin/purge (token-gated).

import { renderWikitext, RENDER_SOURCE } from "./render.js";
import { OversizedWikitextError, fetchContent, pollInvalidator, purgeTags, revidAndSize, textLength } from "./ingest.js";
import { NAV_CSS, navHtml } from "./nav.js";
import {
  parseArchiveRoute, archiveIndexBody, archiveMonthBody, archiveYearBody, sitemapStream, type ArchiveRoute,
} from "./archive.js";
import {
  MONTHS, START_ISO, dateFromIso, humanDate, isoForDate, parseRoute, slugForIso, titleForDate, titleForIso,
} from "./dates.js";
import { SITE_ORIGIN } from "./env.js";

const SECURITY_HEADERS: Record<string, string> = {
  // script-src hash = sha256 of the SW_REGISTER inline script body below;
  // style-src hashes = sha256 of the two inline <style> bodies (main
  // CSS+NAV_CSS, NOT_FOUND subset); recompute on any CSS edit (tests assert
  // both) or browsers drop all styling. worker-src 'self' lets that script
  // register /sw.js (script-src is the fallback for workers, so
  // 'unsafe-inline' alone blocked registration).
  "content-security-policy":
    "default-src 'none'; script-src 'sha256-q29nsannLNL2BqpjDEuFV+wCItAhTGks9pnjSu5eJPU='; worker-src 'self'; img-src data:; connect-src 'self'; style-src 'sha256-WnLv7NOJj8o1PiqU2xpOOI5dzmlWshndQQec3tURSjA=' 'sha256-bdKu6YYHYNOaRYxWcwqXxAb5NluByZxSmWKUMCex3bA='; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; require-trusted-types-for 'script'; trusted-types default",
  "x-content-type-options": "nosniff",
  "referrer-policy": "same-origin",
  "permissions-policy": "accelerometer=(), browsing-topics=(), camera=(), clipboard-read=(), clipboard-write=(), geolocation=(), gyroscope=(), magnetometer=(), microphone=(), payment=(), usb=(), xr-spatial-tracking=()",
  // preload is inert until ford-red.workers.dev is submitted to the browser
  // preload lists (hstspreload.org); token present declares intent.
  "strict-transport-security": "max-age=31536000; includeSubDomains; preload",
  "cross-origin-opener-policy": "same-origin",
};

function sec(headers: Record<string, string>): Record<string, string> {
  return { ...headers, ...SECURITY_HEADERS };
}

const CSS =
  ":root{color-scheme:light dark}" +
  "@media(prefers-reduced-motion:no-preference){@view-transition{navigation:auto}}" +
  "body{font:1rem/1.45 system-ui,sans-serif;margin:16px auto;max-width:42em;padding:0 12px}" +
  "h2{font-size:1em;margin:1em 0 .3em}ul{margin:.2em 0;padding-left:1.4em}li{margin:.3em 0}" +
  "a{color:#0645ad}footer{margin-top:2em;font-size:.85em;opacity:.75}" +
  "a:focus-visible{outline:2px solid currentColor;outline-offset:2px}" +
  "@media(prefers-color-scheme:dark){body{background:#111;color:#eee}a{color:#8ab4ff}}";

const FAVICON =
  `<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='6' fill='%23111'/%3E%3Ctext x='16' y='23' font-family='system-ui,sans-serif' font-size='19' font-weight='700' fill='%23eee' text-anchor='middle'%3EW%3C/text%3E%3C/svg%3E">`;

// Browser-chrome tint matching the light/dark page backgrounds in CSS.
const THEME_COLORS =
  `<meta name="theme-color" media="(prefers-color-scheme:light)" content="#ffffff">` +
  `<meta name="theme-color" media="(prefers-color-scheme:dark)" content="#111111">`;

/** Speculation rules for the two nav targets (the only interactions most
 * visits make): prefetch both at `moderate` eagerness, prerender only
 * targets strictly before the current day. Prerendering today/`/` is
 * excluded on purpose — a prerendered snapshot can sit for minutes and
 * would show news older than the 1-minute poller's freshness guarantee,
 * bypassing the SW's network-first navigation path. List rules (not
 * document rules) so external story links are never speculated. */
function speculationJson(iso: string, currentIso: string): string {
  const prev = isoMinusDays(iso, 1);
  const next = isoMinusDays(iso, -1);
  const targets = [
    ...(prev >= START_ISO ? [prev] : []),
    ...(next <= currentIso ? [next] : []),
  ];
  if (!targets.length) return "";
  const prefetch = targets.map((t) => `/${slugForIso(t)}`);
  const prerender = targets.filter((t) => t < currentIso).map((t) => `/${slugForIso(t)}`);
  const rules: Record<string, unknown> = {};
  if (prerender.length) rules.prerender = [{ source: "list", urls: prerender, eagerness: "moderate" }];
  rules.prefetch = [{ source: "list", urls: prefetch, eagerness: "moderate" }];
  return JSON.stringify(rules);
}

function speculationRules(iso: string, currentIso: string): string {
  const json = speculationJson(iso, currentIso);
  return json ? `<script type="speculationrules">${json}</script>` : "";
}

/** Add this page's speculation-rules JSON hash to its CSP `script-src`:
 * Chrome subjects the JSON script element to script-src, and the JSON
 * varies per page (dates), so no static header can cover it. Applied to
 * every day-page response carrying the script — 200s, HEADs and 304
 * revalidations alike, so a bfcache/HTTP-cache update of stored headers
 * never strips the hash the cached body needs. */
async function withSpeculationCsp(headers: Record<string, string>, iso: string, currentIso: string): Promise<void> {
  const json = speculationJson(iso, currentIso);
  if (!json) return;
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(json));
  let bin = "";
  for (const b of new Uint8Array(digest)) bin += String.fromCharCode(b);
  headers["content-security-policy"] = headers["content-security-policy"].replace(
    /(script-src 'sha256-[^']+')/,
    `$1 'sha256-${btoa(bin)}'`,
  );
}

// Trusted Types (require-trusted-types-for 'script') makes register() a
// TrustedScriptURL sink, so the URL goes through a 'default' policy that
// only accepts this origin's /sw.js; the string fallback covers browsers
// without Trusted Types. Keep the CSP hash above in sync with the body.
const SW_REGISTER = `<script>navigator.serviceWorker&&navigator.serviceWorker.register(window.trustedTypes?trustedTypes.createPolicy("default",{createScriptURL:s=>{const u=new URL(s,location.href);if(u.origin!==location.origin||u.pathname!=="/sw.js")throw new TypeError("blocked sw url");return u.href}}).createScriptURL("/sw.js"):"/sw.js")</script>`;

function wrapPage(iso: string, revid: number, bodyHtml: string, currentIso: string, updatedTs: string | undefined, origin: string): string {
  const dayUrl = `https://en.wikipedia.org/wiki/${titleForIso(iso).replace(/ /g, "_")}`;
  const updated =
    updatedTs && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(updatedTs)
      ? `<time datetime="${updatedTs.slice(0, 16)}">Updated ${updatedTs.slice(11, 16)} UTC</time> · `
      : "";
  const desc = `News for ${humanDate(iso)} from Wikipedia's Portal:Current events, with links to sources.`;
  return (
    `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
    `<meta name="viewport" content="width=device-width,initial-scale=1">` +
    `<meta name="color-scheme" content="light dark">` +
    `${THEME_COLORS}` +
    `<meta name="wikinews-revid" content="${revid}">` +
    `<meta name="description" content="${desc}">` +
    `<link rel="canonical" href="${origin}/${slugForIso(iso)}">` +
    `${FAVICON}` +
    `<meta property="og:type" content="website">` +
    `<meta property="og:url" content="${origin}/${slugForIso(iso)}">` +
    `<meta property="og:title" content="Wikipedia news — ${humanDate(iso)}">` +
    `<meta property="og:description" content="${desc}">` +
    `<meta name="twitter:card" content="summary">` +
    `<title>Wikipedia news — ${humanDate(iso)}</title><style>${CSS}${NAV_CSS}</style>${speculationRules(iso, currentIso)}</head>` +
    `<body>${navHtml(iso, currentIso)}<main>${bodyHtml}</main>` +
    `<footer>${updated}Source: <a href="${dayUrl}">Wikipedia — Portal:Current events</a> · ` +
    `<a href="https://creativecommons.org/licenses/by-sa/4.0/">CC BY-SA 4.0</a> · <a href="/archive">Archive</a></footer>` +
    `${SW_REGISTER}</body></html>`
  );
}

function wrapArchivePage(title: string, bodyHtml: string, leftHtml: string, origin: string, path: string): string {
  const desc = "Archive of Wikipedia Portal:Current events day pages, listed by year and month.";
  return (
    `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
    `<meta name="viewport" content="width=device-width,initial-scale=1">` +
    `<meta name="color-scheme" content="light dark">` +
    `${THEME_COLORS}` +
    `<meta name="description" content="${desc}">` +
    `<link rel="canonical" href="${origin}${path}">` +
    `${FAVICON}` +
    `<meta property="og:type" content="website">` +
    `<meta property="og:url" content="${origin}${path}">` +
    `<meta property="og:title" content="${title} — Wikipedia news archive">` +
    `<meta property="og:description" content="${desc}">` +
    `<meta name="twitter:card" content="summary">` +
    `<title>${title} — Wikipedia news archive</title><style>${CSS}${NAV_CSS}</style></head>` +
    `<body><nav><span>${leftHtml}</span><h1 class="dt">${title}</h1>` +
    `<span class="next"><a href="/archive">Archive</a></span></nav>` +
    `<main>${bodyHtml}</main>${SW_REGISTER}</body></html>`
  );
}

const NOT_FOUND =
  `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
  `<meta name="viewport" content="width=device-width,initial-scale=1"><meta name="color-scheme" content="light dark">${THEME_COLORS}${FAVICON}<meta name="description" content="No Wikipedia news page exists for that date."><title>Not found</title>` +
  `<style>:root{color-scheme:light dark}body{font:1rem/1.45 system-ui,sans-serif;margin:16px auto;max-width:42em;padding:0 12px}` +
  `@media(prefers-color-scheme:dark){body{background:#111;color:#eee}}</style></head>` +
  `<body><main><h1>Not found</h1><p>No news for that date.</p></main>${SW_REGISTER}</body></html>`;

// Derived render version: FNV-1a over every input that determines rendered
// output (shell CSS/templates, SW logic, renderer sources), so day-page
// ETags and the SW cache name bust automatically when output changes —
// revalidation can never pair new headers with a stale cached body, and
// there is no manual version bump to forget. Archive pages carry their own
// content-hash ETags and don't need it. An edit to any input changes this
// value; a one-time cache bust on refactors is harmless.
const SW_LOGIC = `
self.addEventListener("install", (e) => {
  e.waitUntil((async () => {
    const c = await caches.open(CACHE);
    // Precache only "/" + yesterday: navigations are network-first, so
    // precached copies are an offline fallback, not a packet saving.
    // (Previously 8 pages were fetched on every install/version bump.)
    const now = new Date();
    const y = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - 1));
    const urls = ["/", "/" + String(y.getUTCFullYear()).slice(2).padStart(2, "0") + String(y.getUTCMonth() + 1).padStart(2, "0") + String(y.getUTCDate()).padStart(2, "0")];
    await Promise.allSettled(urls.map((u) => c.add(u)));
    await self.skipWaiting();
  })());
});
self.addEventListener("activate", (e) => {
  e.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(keys.filter((k) => k !== CACHE).map((k) => caches.delete(k)));
    await self.clients.claim();
  })());
});
self.addEventListener("fetch", (e) => {
  const req = e.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin || url.pathname === "/sw.js" || url.pathname.startsWith("/__admin")) return;
  e.respondWith((async () => {
    const cache = await caches.open(CACHE);
    const cached = await cache.match(req, { ignoreSearch: true });
    const network = fetch(req).then(async (res) => {
      if (res.status === 200) {
        await cache.put(req, res.clone());
        // Bound runtime growth: keep at most 16 entries per cache version
        // (was unbounded — every visited day retained until version bump).
        const keys = await cache.keys();
        for (let i = 0; i + 16 < keys.length; i++) await cache.delete(keys[i]);
      }
      else if (res.status === 404 || res.status === 410) await cache.delete(req);
      return res;
    }).catch(() => cached);
    if (req.mode === "navigate") return network;
    return cached || network;
  })());
});
`;

const RENDER_VERSION = fnv1a(
  CSS + NAV_CSS + FAVICON + THEME_COLORS + speculationRules.toString() + speculationJson.toString() + SW_REGISTER + SW_LOGIC + RENDER_SOURCE +
  wrapPage.toString() + navHtml.toString() + humanDate.toString() + slugForIso.toString() +
  titleForIso.toString() + titleForDate.toString() + dateFromIso.toString() + isoForDate.toString() +
  MONTHS.join(",") + START_ISO,
);
const SW_CACHE = `wikinews-v${RENDER_VERSION}`;
const SW_JS = `const CACHE = "${SW_CACHE}";${SW_LOGIC}`;

// NOTE: no named exports besides the default handler — workerd rejects
// non-handler entry exports ("Incorrect type for map entry"). Deploy
// tooling reads SW_CACHE from a throwaway appended-export bundle copy.

/** Browser-facing Cache-Control. No `s-maxage`: per RFC 9111 §4.2.4 it
 * implies proxy-revalidate for shared caches, which disables
 * stale-while-revalidate/stale-if-error at the edge — Workers Cache
 * documents the same. Edge freshness therefore goes in the separate
 * Cloudflare-CDN-Cache-Control header (max-age based, stripped by
 * Cloudflare, highest precedence). */
export function cacheControlFor(iso: string, todayIso: string): string {
  if (iso >= todayIso) {
    return "public, max-age=30, stale-while-revalidate=120, stale-if-error=86400";
  }
  if (iso === isoMinusDays(todayIso, 1)) {
    // Yesterday: documented 300/300. Tag purge handles edits within ~1 min,
    // so today's aggressive TTL bought nothing here but 10x revalidations.
    return "public, max-age=300, stale-while-revalidate=3600, stale-if-error=86400";
  }
  return "public, max-age=300, stale-while-revalidate=86400, stale-if-error=604800";
}

/** Edge-facing Cache-Control for Cloudflare-CDN-Cache-Control: the
 * former s-maxage values, expressed as max-age so SWR/stale-if-error
 * stay in effect at the edge. */
export function cdnCacheControlFor(iso: string, todayIso: string): string {
  if (iso >= todayIso) {
    return "public, max-age=60, stale-while-revalidate=120, stale-if-error=86400";
  }
  if (iso === isoMinusDays(todayIso, 1)) {
    return "public, max-age=300, stale-while-revalidate=3600, stale-if-error=86400";
  }
  return "public, max-age=3600, stale-while-revalidate=86400, stale-if-error=604800";
}

/** Day-page ETag. Includes todayIso because the rendered nav (Tomorrow
 * link state) depends on the current UTC day, not only on the revision:
 * without it, a conditional request the day after publication wrongly
 * 304s with yesterday's nav state baked into the cached body. */
function dayEtag(revid: number, todayIso: string): string {
  return `"${revid}-${todayIso}-r${RENDER_VERSION}"`;
}

/** Wikitext byte sizes from revprop=size: below this is a bare empty
 * shell ({{Current events|top=no}} is 26 bytes; anything rendering real
 * news is larger); at/above HEAD_DEFINITIVE_MIN_BYTES is definitely a
 * real day page. Between them, HEAD/conditional fall through to the
 * content fetch + rendered-text guard. */
const EMPTY_SHELL_MAX_BYTES = 80;
const HEAD_DEFINITIVE_MIN_BYTES = 1000;

/** Revid embedded in the first entity-tag of an If-None-Match header, or
 * null. Used for the KV-registry conditional fast path. */
function etagRevid(header: string | null): number | null {
  if (!header) return null;
  const m = header.match(/"?(\d+)(?:-|")/);
  return m ? Number(m[1]) : null;
}

function isoMinusDays(iso: string, days: number): string {
  return isoForDate(new Date(dateFromIso(iso).getTime() - days * 86_400_000));
}

function ifNoneMatchMatches(header: string | null, etag: string): boolean {
  if (!header) return false;
  if (header.trim() === "*") return true;
  return header.split(",").some((t) => t.trim().replace(/^W\//, "") === etag);
}

function fnv1a(s: string): string {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h.toString(16);
}

function handleArchive(request: Request, route: ArchiveRoute, todayIso: string): Response {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD", "cache-control": "no-store" }) });
  }
  let title: string;
  let bodyHtml: string;
  let leftHtml: string;
  const tags = ["wikinews", "archive"];
  if (route.kind === "index") {
    title = "Archive";
    bodyHtml = archiveIndexBody(todayIso);
    leftHtml = `<a href="/">← Today</a>`;
  } else if (route.kind === "year") {
    title = String(route.year);
    bodyHtml = archiveYearBody(route.year, todayIso);
    leftHtml = `<a href="/archive">← Archive</a>`;
    tags.push(`archive-${route.year}`);
  } else {
    title = `${MONTHS[route.month - 1]} ${route.year}`;
    bodyHtml = archiveMonthBody(route.year, route.month, todayIso);
    leftHtml = `<a href="/archive/${route.year}">← ${route.year}</a>`;
    tags.push(`archive-${route.year}-${String(route.month).padStart(2, "0")}`);
  }
  const reqUrl = new URL(request.url);
  const full = wrapArchivePage(title, bodyHtml, leftHtml, SITE_ORIGIN, reqUrl.pathname);
  const etag = `"a${fnv1a(full)}"`;
  const headers = sec({
    "content-type": "text/html; charset=utf-8",
    etag,
    "cache-control": "public, max-age=300, stale-while-revalidate=86400, stale-if-error=604800",
    "cloudflare-cdn-cache-control": "public, max-age=3600, stale-while-revalidate=86400, stale-if-error=604800",
    "cache-tag": tags.join(","),
  });
  if (ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
    return new Response(null, { status: 304, headers });
  }
  return new Response(request.method === "HEAD" ? null : full, { headers });
}

/** Admin JSON response: never cacheable (token-gated registry/purge data
 * must not be stored by shared caches), empty body for HEAD. */
function adminJson(request: Request, data: unknown, status = 200): Response {
  const headers = sec({ "cache-control": "no-store", vary: "Authorization" });
  if (request.method === "HEAD") return new Response(null, { status, headers });
  return Response.json(data, { status, headers });
}

const TAG_RE = /^[a-z0-9][a-z0-9-]{0,63}$/;

function isValidIsoDay(s: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(s) && isoForDate(dateFromIso(s)) === s;
}

/** Cap on purge request bodies, enforced while streaming (mirrors the
 * upstream JSON cap in ingest.ts). Legit requests are a few KB; the cap
 * is sized for 100 max-length urls (~210 KB) with headroom. */
const MAX_ADMIN_BODY_BYTES = 512 * 1024;

class AdminBodyTooLargeError extends Error {
  constructor(bytes: number) {
    super(`admin request body exceeded ${MAX_ADMIN_BODY_BYTES} byte cap (>${bytes})`);
    this.name = "AdminBodyTooLargeError";
  }
}

/** Read a request body under a byte cap, then JSON-parse it. */
async function readAdminJsonCapped(request: Request): Promise<unknown> {
  const declared = Number(request.headers.get("content-length") ?? "");
  if (Number.isFinite(declared) && declared > MAX_ADMIN_BODY_BYTES) {
    throw new AdminBodyTooLargeError(declared);
  }
  if (!request.body) return await request.json();
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.length;
    if (total > MAX_ADMIN_BODY_BYTES) {
      await reader.cancel().catch(() => undefined);
      throw new AdminBodyTooLargeError(total);
    }
    chunks.push(value);
  }
  const buf = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    buf.set(c, off);
    off += c.length;
  }
  return JSON.parse(new TextDecoder().decode(buf)) as unknown;
}

/** Per-client rate limit on the token-gated admin routes (binding:
 * ADMIN_LIMITER, 100 req/60s per PoP). Keyed on the edge client IP;
 * SELF-binding cron calls carry no IP and share the "unknown" key at
 * ~1/min, far under the limit. Absent binding (unit tests) = no limit. */
async function adminRateLimited(request: Request, env: Env): Promise<Response | null> {
  const limiter = env.ADMIN_LIMITER;
  if (!limiter) return null;
  const key = request.headers.get("cf-connecting-ip") ?? "unknown";
  const { success } = await limiter.limit({ key });
  if (success) return null;
  return new Response("Too many requests", {
    status: 429,
    headers: sec({ "cache-control": "no-store", "retry-after": "60" }),
  });
}

async function handleAdminPurge(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
  if (request.method !== "POST") {
    return adminJson(request, { error: "method not allowed" }, 405);
  }
  const auth = await adminAuth(request, env);
  if (!auth.ok) {
    return adminJson(request, { error: auth.status === 404 ? "not found" : "forbidden" }, auth.status);
  }
  let tags: string[] = [];
  const urls: string[] = [];
  let body: { tags?: unknown; days?: unknown; urls?: unknown };
  try {
    const parsed: unknown = await readAdminJsonCapped(request);
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      return adminJson(request, { error: "request body must be a JSON object" }, 400);
    }
    body = parsed as { tags?: unknown; days?: unknown; urls?: unknown };
  } catch (e) {
    if (e instanceof AdminBodyTooLargeError) {
      return adminJson(request, { error: `request body too large: chunk purge requests (max ${MAX_ADMIN_BODY_BYTES} bytes)` }, 413);
    }
    console.error(JSON.stringify({ msg: "admin purge: invalid JSON body", error: String(e).slice(0, 200) }));
    return adminJson(request, { error: "invalid JSON body" }, 400);
  }
  for (const key of ["tags", "days", "urls"] as const) {
    if (body[key] !== undefined && !Array.isArray(body[key])) {
      return adminJson(request, { error: `${key} must be an array` }, 400);
    }
  }
  const hasSelector = body.tags !== undefined || body.days !== undefined || body.urls !== undefined;
  if (!hasSelector) {
    // Explicit {} = purge everything tagged wikinews (deploy-time flush).
    tags = ["wikinews"];
  } else {
    // tags + days union (previously tags silently shadowed days).
    if (Array.isArray(body.tags)) {
      for (const t of body.tags) {
        if (typeof t !== "string" || !TAG_RE.test(t)) {
          return adminJson(request, { error: `invalid tag: ${String(t).slice(0, 80)}` }, 400);
        }
        tags.push(t);
      }
    }
    if (Array.isArray(body.days)) {
      for (const d of body.days) {
        if (typeof d !== "string" || !isValidIsoDay(d)) {
          return adminJson(request, { error: `invalid day: ${String(d).slice(0, 80)}` }, 400);
        }
        tags.push(`day-${d}`);
      }
    }
    tags = [...new Set(tags)];
    if (tags.length > 100) {
      return adminJson(request, { error: "too many tags: chunk purge requests at 100 tags" }, 400);
    }
    if (Array.isArray(body.urls)) {
      const origin = new URL(request.url).origin;
      for (const u of body.urls) {
        // Same-origin relative paths only: absolute/foreign URLs, "//host"
        // scheme-relative and backslash tricks are rejected.
        if (typeof u !== "string" || u.length > 2048 || !u.startsWith("/") || u.startsWith("//") || u.includes("\\")) {
          return adminJson(request, { error: `invalid purge url: ${String(u).slice(0, 80)}` }, 400);
        }
        urls.push(`${origin}${u}`);
      }
      if (urls.length > 100) {
        return adminJson(request, { error: "too many urls: chunk purge requests at 100 urls" }, 400);
      }
    }
    if (!tags.length && !urls.length) {
      return adminJson(request, { error: "empty purge request: provide non-empty tags, days, or urls (or {} to purge all)" }, 400);
    }
  }
  let purgeFailed = false;
  if (tags.length && !(await purgeTags(ctx, tags))) purgeFailed = true;
  if (urls.length) {
    const cache = ctx.cache;
    if (!cache?.purge) {
      console.error(JSON.stringify({ msg: "admin purge by URL unavailable (no ctx.cache.purge)", urls }));
      purgeFailed = true;
    } else {
      try {
        // Workers Cache purge has no per-URL mode: pathPrefixes is the
        // supported equivalent (paths, not full URLs). Prefix matching
        // also covers a day slug's .html variant — a harmless over-purge.
        const result = await cache.purge({ pathPrefixes: urls.map((u) => new URL(u).pathname) });
        if (!result.success) {
          console.error(JSON.stringify({ msg: "admin purge by URL rejected", errors: JSON.stringify(result.errors).slice(0, 200) }));
          purgeFailed = true;
        }
      } catch (e) {
        console.error(JSON.stringify({ msg: "admin purge by URL failed", error: String(e).slice(0, 200) }));
        purgeFailed = true;
      }
    }
  }
  if (purgeFailed) {
    return adminJson(request, { error: "cache purge failed", purged: tags, purgedUrls: urls }, 502);
  }
  return adminJson(request, { purged: tags, purgedUrls: urls });
}

/** Constant-time secret compare: hash both sides to fixed-size digests
 * first (no length leak, no early exit), then WebCrypto compare. */
async function timingSafeEqualStr(a: string, b: string): Promise<boolean> {
  const enc = new TextEncoder();
  const [ah, bh] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(a)),
    crypto.subtle.digest("SHA-256", enc.encode(b)),
  ]);
  // workerd exposes SubtleCrypto.timingSafeEqual; Node (unit tests) may
  // not. Digests are fixed-size, so a non-early-exit XOR fold over them
  // is equally constant-time where the native API is absent.
  if (typeof crypto.subtle.timingSafeEqual === "function") {
    return crypto.subtle.timingSafeEqual(ah, bh);
  }
  const x = new Uint8Array(ah);
  const y = new Uint8Array(bh);
  let diff = 0;
  for (let i = 0; i < x.length; i++) diff |= x[i] ^ y[i];
  return diff === 0;
}

type AdminAuth = { ok: true } | { ok: false; status: 404 | 403 };

async function adminAuth(request: Request, env: Env): Promise<AdminAuth> {
  const stored = env.ADMIN_TOKEN ?? null;
  if (!stored) return { ok: false, status: 404 };
  const supplied =
    (request.headers.get("authorization") ?? "").replace(/^Bearer\s+/i, "") ||
    request.headers.get("x-admin-token") ||
    "";
  return (await timingSafeEqualStr(supplied, stored)) ? { ok: true } : { ok: false, status: 403 };
}

async function handleAdminStatus(request: Request, env: Env): Promise<Response> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return adminJson(request, { error: "method not allowed" }, 405);
  }
  const auth = await adminAuth(request, env);
  if (!auth.ok) {
    return adminJson(request, { error: auth.status === 404 ? "not found" : "forbidden" }, auth.status);
  }
  // Summary (default) skips the registry listing entirely: the watchdog
  // only needs lastPoll liveness, and the registry grows ~1 key/day
  // forever. ?full=1 returns it via KV list metadata (poller stores
  // revid in metadata), so ceil(N/1000) list calls and zero per-key
  // reads in the common case. Values written before metadata existed
  // fall back to a read. Paginates on cursor; a KV failure in full
  // mode is a 503, never a healthy-looking empty registry.
  const full = new URL(request.url).searchParams.get("full") === "1";
  const registry: Record<string, number> = {};
  let degraded = false;
  if (full) {
    try {
      let cursor: string | undefined;
      do {
        const listed = await env.KV.list({ prefix: "rev:", cursor });
        for (const k of listed.keys) {
          const meta = k.metadata;
          const metaRevid =
            meta && typeof meta === "object" && "revid" in meta ? meta.revid : undefined;
          if (typeof metaRevid === "number") {
            registry[k.name.slice(4)] = metaRevid;
          } else {
            const v = await env.KV.get(k.name);
            if (v !== null) registry[k.name.slice(4)] = Number(v);
          }
        }
        cursor = listed.list_complete === false ? listed.cursor : undefined;
      } while (cursor);
    } catch (e) {
      console.error(JSON.stringify({ msg: "status: KV list failed", error: String(e).slice(0, 200) }));
      return adminJson(request, { error: "registry unavailable" }, 503);
    }
  }
  let lastPoll: unknown = null;
  try {
    const raw = await env.KV.get("meta:lastpoll");
    if (raw) lastPoll = JSON.parse(raw);
  } catch (e) {
    degraded = true;
    console.error(JSON.stringify({ msg: "status: lastpoll read failed", error: String(e).slice(0, 200) }));
  }
  return adminJson(request, { today: isoForDate(new Date()), ...(full ? { registry } : {}), lastPoll, ...(degraded ? { degraded: true } : {}) });
}

function handleRobots(request: Request, origin: string): Response {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD", "cache-control": "no-store" }) });
  }
  const body = `User-agent: *\nAllow: /\nDisallow: /__admin/\nSitemap: ${origin}/sitemap.xml\n`;
  const etag = `"robots-${fnv1a(body)}"`;
  const headers = sec({
    "content-type": "text/plain; charset=utf-8",
    etag,
    "cache-control": "public, max-age=86400",
    "cloudflare-cdn-cache-control": "public, max-age=86400",
    "cache-tag": "wikinews,robots",
  });
  if (ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
    return new Response(null, { status: 304, headers });
  }
  return new Response(request.method === "HEAD" ? null : body, { headers });
}

async function handleSitemap(
  request: Request, origin: string,
): Promise<Response> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD", "cache-control": "no-store" }) });
  }
  const todayIso = isoForDate(new Date());
  const etag = `"sitemap-${todayIso}"`;
  const headers = sec({
    "content-type": "application/xml; charset=utf-8",
    etag,
    "cache-control": "public, max-age=300, stale-while-revalidate=86400, stale-if-error=604800",
    "cloudflare-cdn-cache-control": "public, max-age=3600, stale-while-revalidate=86400, stale-if-error=604800",
    "cache-tag": "wikinews,sitemap,archive",
  });
  if (ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
    return new Response(null, { status: 304, headers });
  }
  if (request.method === "HEAD") {
    return new Response(null, { headers });
  }
  // Streamed generation (see sitemapStream): no 611 KB string build and
  // no KV copy to keep in sync. Edge cache absorbs repeats per PoP.
  return new Response(sitemapStream(origin, todayIso), { headers });
}

/** No-news shell for a missing in-range day: normal day-page chrome, 404. */
async function noNewsResponse(iso: string, todayIso: string, origin: string, method: string, ifNoneMatch?: string | null): Promise<Response> {
  const placeholder = wrapPage(iso, 0, "<p>No news for this date.</p>", todayIso, undefined, origin);
  const etag = `"0-${iso}-${todayIso}-r${RENDER_VERSION}"`;
  const headers = sec({
    "content-type": "text/html; charset=utf-8",
    etag,
    "cache-control": "public, max-age=60",
    "cloudflare-cdn-cache-control": "public, max-age=60",
    "cache-tag": `wikinews,day-${iso}`,
  });
  await withSpeculationCsp(headers, iso, todayIso);
  // "*" matches only existing representations; this 404 must not 304 on
  // it (a specific matching etag of the 404 shell still may).
  if ((ifNoneMatch ?? "").trim() !== "*" && ifNoneMatchMatches(ifNoneMatch ?? null, etag)) {
    return new Response(null, { status: 304, headers });
  }
  return new Response(method === "HEAD" ? null : placeholder, { status: 404, headers });
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname.startsWith("/__admin")) {
      const limited = await adminRateLimited(request, env);
      if (limited) return limited;
    }
    if (url.pathname === "/__admin/purge") {
      return handleAdminPurge(request, env, ctx);
    }
    if (request.method === "GET" || request.method === "HEAD") {
      // Canonical day URLs are the short slug (the form canonical/OG tags
      // and the sitemap emit). The long ISO and .html forms parse to the
      // same day but are separate cache entries serving duplicate 200s;
      // redirect them permanently instead of relying on rel=canonical.
      // Runs before the query-string strip below, so alias+query hops once.
      const dayRoute = parseRoute(url.pathname);
      if (dayRoute && "iso" in dayRoute) {
        const canonical = `/${slugForIso(dayRoute.iso)}`;
        if (url.pathname !== canonical) {
          return new Response(null, {
            status: 301,
            headers: sec({ location: canonical, "cache-control": "public, max-age=86400" }),
          });
        }
      }
    }
    if (
      (request.method === "GET" || request.method === "HEAD") &&
      url.search &&
      !url.pathname.startsWith("/__admin")
    ) {
      // Collapse leading slashes: pathname "//evil.example/" (from
      // "//evil.example/?x=1", backslash-normalised by the URL parser)
      // would otherwise become a scheme-relative off-origin redirect.
      const location = `/${url.pathname.replace(/^\/+/, "")}`;
      return new Response(null, { status: 301, headers: sec({ location, "cache-control": "public, max-age=86400" }) });
    }
    if (url.pathname === "/sw.js") {
      if (request.method !== "GET" && request.method !== "HEAD") {
        return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD", "cache-control": "no-store" }) });
      }
      // Worker CSP, not the document one: default-src 'none' would block the
      // SW context's own fetch() (connect-src fallback), failing install at
      // caches.addAll(["/"]). The fetch handler only proxies same-origin GETs.
      const swEtag = `"sw-r${RENDER_VERSION}"`;
      const swHeaders = sec({
        "content-type": "text/javascript; charset=utf-8",
        etag: swEtag,
        "cache-control": "public, max-age=0, must-revalidate",
        "cache-tag": "wikinews,sw",
      });
      swHeaders["content-security-policy"] = "default-src 'none'; connect-src 'self'";
      if (ifNoneMatchMatches(request.headers.get("if-none-match"), swEtag)) {
        return new Response(null, { status: 304, headers: swHeaders });
      }
      return new Response(request.method === "HEAD" ? null : SW_JS, { headers: swHeaders });
    }

    if (url.pathname === "/__admin/status") {
      return handleAdminStatus(request, env);
    }
    if (url.pathname === "/robots.txt") {
      return handleRobots(request, SITE_ORIGIN);
    }
    if (url.pathname === "/sitemap.xml") {
      return handleSitemap(request, SITE_ORIGIN);
    }

    const todayIso = isoForDate(new Date());

    const archiveRoute = parseArchiveRoute(url.pathname, todayIso);
    if (archiveRoute) {
      return handleArchive(request, archiveRoute, todayIso);
    }

    const route = parseRoute(url.pathname);
    if (!route) {
      return new Response(NOT_FOUND, {
        status: 404,
        headers: sec({ "content-type": "text/html; charset=utf-8", "cache-control": "public, max-age=60" }),
      });
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD", "cache-control": "no-store" }) });
    }

    const tomorrowIso = isoMinusDays(todayIso, -1);
    const yesterdayIso = isoMinusDays(todayIso, 1);

    // Before the archive start: bare 404, never reaches upstream.
    if ("iso" in route && route.iso < START_ISO) {
      return new Response(NOT_FOUND, {
        status: 404,
        headers: sec({
          "content-type": "text/html; charset=utf-8",
          "cache-control": "public, max-age=60",
          "cache-tag": `wikinews,day-${route.iso}`,
        }),
      });
    }
    // Beyond tomorrow no day page can exist yet (every timezone is at most
    // tomorrow): render the no-news shell directly, skipping upstream.
    if ("iso" in route && route.iso > tomorrowIso) {
      return await noNewsResponse(route.iso, todayIso, SITE_ORIGIN, request.method, request.headers.get("if-none-match"));
    }

    const candidates: string[] = "iso" in route ? [route.iso] : [todayIso, yesterdayIso];
    const conditional = request.headers.has("if-none-match");
    let upstreamFailed = false;

    for (const iso of candidates) {
      const title = titleForIso(iso);
      const tags = ["wikinews", `day-${iso}`, ...("home" in route ? ["current"] : [])];
      try {
        // Conditional requests and HEAD first do a cheap revid+size check.
        // - KV fast path: if the client's revid equals the poller registry
        //   revid, answer 304 with zero upstream calls; if the client is
        //   behind the registry, skip straight to the content fetch.
        // - Size < EMPTY_SHELL_MAX: bare template shell (page created, no
        //   news yet) — skip the content fetch, try next candidate / 404.
        // - HEAD with size >= HEAD_DEFINITIVE_MIN: definitely a real page,
        //   answer headers-only from revid (ETag is revid+date+version).
        // - HEAD in the ambiguous band, and GET mismatches, fall through
        //   to the single content fetch (emptiness guard needs content).
        // Plain GET misses go straight to that content fetch too.
        if (conditional || request.method === "HEAD") {
          const inm = request.headers.get("if-none-match");
          const clientRevid = etagRevid(inm);
          let regRevid: number | null = null;
          if (clientRevid !== null) {
            try {
              // cacheTtl floor (30s): bounds how long this PoP can serve a
              // stale registry revid (and false-304 against it) after the
              // poller writes a new one. Default would be 60s.
              regRevid = Number((await env.KV.get(`rev:${iso}`, { cacheTtl: 30 })) ?? "") || null;
            } catch { /* registry read best-effort; upstream check below */ }
          }
          if (conditional && regRevid !== null && clientRevid === regRevid) {
            const etag = dayEtag(regRevid, todayIso);
            if (ifNoneMatchMatches(inm, etag)) {
              const headers = sec({
                "content-type": "text/html; charset=utf-8",
                etag,
                "cache-control": cacheControlFor(iso, todayIso),
                "cloudflare-cdn-cache-control": cdnCacheControlFor(iso, todayIso),
                "cache-tag": tags.join(","),
              });
              await withSpeculationCsp(headers, iso, "home" in route && iso !== todayIso ? iso : todayIso);
              return new Response(null, { status: 304, headers });
            }
          }
          const behindRegistry =
            regRevid !== null && clientRevid !== null && clientRevid < regRevid;
          if (!behindRegistry) {
            const info = await revidAndSize(title);
            if (!info) continue;
            if (info.size !== undefined && info.size < EMPTY_SHELL_MAX_BYTES) continue;
            const etag = dayEtag(info.revid, todayIso);
            const headers = sec({
              "content-type": "text/html; charset=utf-8",
              etag,
              "cache-control": cacheControlFor(iso, todayIso),
              "cloudflare-cdn-cache-control": cdnCacheControlFor(iso, todayIso),
              "cache-tag": tags.join(","),
            });
            await withSpeculationCsp(headers, iso, "home" in route && iso !== todayIso ? iso : todayIso);
            if (conditional && ifNoneMatchMatches(inm, etag)) {
              return new Response(null, { status: 304, headers });
            }
            if (
              request.method === "HEAD" && info.size !== undefined &&
              info.size >= HEAD_DEFINITIVE_MIN_BYTES
            ) {
              return new Response(null, { headers });
            }
            // GET mismatch / ambiguous HEAD: fall through to content fetch.
          }
        }

        const content = await fetchContent(title);
        if (!content) continue;

        const bodyHtml = renderWikitext(content.wikitext);
        if (textLength(bodyHtml) < 40) continue; // day page created, no news yet

        const etag = dayEtag(content.revid, todayIso);
        const currentForNav = "home" in route && iso !== todayIso ? iso : todayIso;
        const headers = sec({
          "content-type": "text/html; charset=utf-8",
          etag,
          "cache-control": cacheControlFor(iso, todayIso),
          "cloudflare-cdn-cache-control": cdnCacheControlFor(iso, todayIso),
          "cache-tag": tags.join(","),
        });
        await withSpeculationCsp(headers, iso, currentForNav);
        if (conditional && ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
          return new Response(null, { status: 304, headers });
        }
        const full = wrapPage(iso, content.revid, bodyHtml, currentForNav, content.timestamp, SITE_ORIGIN);
        return new Response(request.method === "HEAD" ? null : full, { headers });
      } catch (e) {
        upstreamFailed = true;
        if (e instanceof OversizedWikitextError) {
          console.error(JSON.stringify({ msg: "oversized wikitext", title, wikitextLength: e.wikitextLength }));
        } else {
          console.error(JSON.stringify({ msg: "upstream fetch failed", title, error: String(e).slice(0, 200) }));
        }
        continue;
      }
    }

    if (upstreamFailed) {
      const errTags = [
        "wikinews",
        ...candidates.map((c) => `day-${c}`),
        ...("home" in route ? ["current"] : []),
      ];
      return new Response("Upstream unavailable", {
        status: 502,
        headers: sec({ "cache-control": "public, max-age=30", "cache-tag": errTags.join(",") }),
      });
    }
    // In-range day with no Wikipedia page (or an empty shell) yet: render
    // the normal day-page shell (nav header, date, footer) with a no-news
    // message instead of the bare Not found page. Status stays 404 with
    // the short negative cache, so the day appears as soon as Wikipedia
    // publishes it and crawlers/SW keep treating it as missing.
    const missIso = "iso" in route ? route.iso : todayIso;
    return await noNewsResponse(missIso, todayIso, SITE_ORIGIN, request.method, request.headers.get("if-none-match"));
  },

  async scheduled(event: ScheduledController, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(
      pollInvalidator(env, ctx)
        .then((r) => { if (r.changed > 0 || r.degraded) console.log(JSON.stringify(r)); })
        .catch((e) => console.error(JSON.stringify({ msg: "scheduled job failed", cron: event.cron, error: String(e).slice(0, 500) }))),
    );
  },
} satisfies ExportedHandler<Env>;
