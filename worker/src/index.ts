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
import { OversizedWikitextError, fetchContent, pollInvalidator, purgeTags, revidOnly, textLength } from "./ingest.js";
import { NAV_CSS, navHtml } from "./nav.js";
import {
  buildSitemap, parseArchiveRoute, archiveIndexBody, archiveMonthBody, archiveYearBody, type ArchiveRoute,
} from "./archive.js";
import {
  MONTHS, START_ISO, dateFromIso, humanDate, isoForDate, parseRoute, slugForIso, titleForIso,
} from "./dates.js";
import type { Env } from "./env.js";

const SECURITY_HEADERS: Record<string, string> = {
  // script-src hash = sha256 of the SW_REGISTER inline script body below;
  // worker-src 'self' lets that script register /sw.js (script-src is the
  // fallback for workers, so 'unsafe-inline' alone blocked registration).
  "content-security-policy":
    "default-src 'none'; script-src 'sha256-q29nsannLNL2BqpjDEuFV+wCItAhTGks9pnjSu5eJPU='; worker-src 'self'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; require-trusted-types-for 'script'; trusted-types default",
  "x-content-type-options": "nosniff",
  "referrer-policy": "same-origin",
  // preload is inert until ford-red.workers.dev is submitted to the browser
  // preload lists (hstspreload.org); token present declares intent.
  "strict-transport-security": "max-age=31536000; includeSubDomains; preload",
  "cross-origin-opener-policy": "same-origin",
};

function sec(headers: Record<string, string>): Record<string, string> {
  return { ...headers, ...SECURITY_HEADERS };
}

const CSS =
  "body{font:16px/1.45 system-ui,sans-serif;margin:16px auto;max-width:42em;padding:0 12px}" +
  "h2{font-size:1em;margin:1em 0 .3em}ul{margin:.2em 0;padding-left:1.4em}li{margin:.3em 0}" +
  "a{color:#0645ad}footer{margin-top:2em;font-size:.85em;opacity:.75}" +
  "@media(prefers-color-scheme:dark){body{background:#111;color:#eee}a{color:#8ab4ff}}";

// Trusted Types (require-trusted-types-for 'script') makes register() a
// TrustedScriptURL sink, so the URL goes through a 'default' policy that
// only accepts this origin's /sw.js; the string fallback covers browsers
// without Trusted Types. Keep the CSP hash above in sync with the body.
const SW_REGISTER = `<script>navigator.serviceWorker&&navigator.serviceWorker.register(window.trustedTypes?trustedTypes.createPolicy("default",{createScriptURL:s=>{const u=new URL(s,location.href);if(u.origin!==location.origin||u.pathname!=="/sw.js")throw new TypeError("blocked sw url");return u.href}}).createScriptURL("/sw.js"):"/sw.js")</script>`;

function wrapPage(iso: string, revid: number, bodyHtml: string, currentIso: string, updatedTs: string | undefined, origin: string): string {
  const dayUrl = `https://en.wikipedia.org/wiki/${titleForIso(iso).replace(/ /g, "_")}`;
  const updated = updatedTs && updatedTs.length >= 16 ? `Updated ${updatedTs.slice(11, 16)} UTC · ` : "";
  const desc = `News for ${humanDate(iso)} from Wikipedia's Portal:Current events, with links to sources.`;
  return (
    `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
    `<meta name="viewport" content="width=device-width,initial-scale=1">` +
    `<meta name="wikinews-revid" content="${revid}">` +
    `<meta name="description" content="${desc}">` +
    `<link rel="canonical" href="${origin}/${slugForIso(iso)}">` +
    `<meta property="og:type" content="website">` +
    `<meta property="og:title" content="Wikipedia news — ${humanDate(iso)}">` +
    `<meta property="og:description" content="${desc}">` +
    `<title>Wikipedia news — ${iso}</title><style>${CSS}${NAV_CSS}</style></head>` +
    `<body>${navHtml(iso, currentIso)}<main>${bodyHtml}</main>` +
    `<footer>${updated}Source: <a href="${dayUrl}">Wikipedia — Portal:Current events</a> · ` +
    `<a href="https://creativecommons.org/licenses/by-sa/4.0/">CC BY-SA 4.0</a></footer>` +
    `${SW_REGISTER}</body></html>`
  );
}

function wrapArchivePage(title: string, bodyHtml: string, leftHtml: string, origin: string, path: string): string {
  const desc = "Archive of Wikipedia Portal:Current events day pages, listed by year and month.";
  return (
    `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
    `<meta name="viewport" content="width=device-width,initial-scale=1">` +
    `<meta name="description" content="${desc}">` +
    `<link rel="canonical" href="${origin}${path}">` +
    `<meta property="og:type" content="website">` +
    `<meta property="og:title" content="${title} — Wikipedia news archive">` +
    `<meta property="og:description" content="${desc}">` +
    `<title>${title} — Wikipedia news archive</title><style>${CSS}${NAV_CSS}</style></head>` +
    `<body><nav><span>${leftHtml}</span><h1 class="dt">${title}</h1>` +
    `<span class="next"><a href="/archive">Archive</a></span></nav>` +
    `<main>${bodyHtml}</main>${SW_REGISTER}</body></html>`
  );
}

const NOT_FOUND =
  `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
  `<meta name="viewport" content="width=device-width,initial-scale=1"><meta name="description" content="No Wikipedia news page exists for that date."><title>Not found</title>` +
  `<style>body{font:16px/1.45 system-ui,sans-serif;margin:16px auto;max-width:42em;padding:0 12px}` +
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
    const now = new Date();
    const urls = ["/"];
    for (let i = 1; i <= 7; i++) {
      const d = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - i));
      urls.push("/" + String(d.getUTCFullYear()).slice(2).padStart(2, "0") + String(d.getUTCMonth() + 1).padStart(2, "0") + String(d.getUTCDate()).padStart(2, "0"));
    }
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
      if (res.status === 200) await cache.put(req, res.clone());
      else if (res.status === 404 || res.status === 410) await cache.delete(req);
      return res;
    }).catch(() => cached);
    if (req.mode === "navigate") return network;
    return cached || network;
  })());
});
`;

const RENDER_VERSION = fnv1a(
  CSS + NAV_CSS + SW_REGISTER + SW_LOGIC + RENDER_SOURCE +
  wrapPage.toString() + navHtml.toString() + humanDate.toString() + slugForIso.toString(),
);
const SW_CACHE = `wikinews-v${RENDER_VERSION}`;
const SW_JS = `const CACHE = "${SW_CACHE}";${SW_LOGIC}`;

export function cacheControlFor(iso: string, todayIso: string): string {
  const hot = iso >= isoMinusDays(todayIso, 1);
  return hot
    ? "public, max-age=30, s-maxage=60, stale-while-revalidate=120, stale-if-error=86400"
    : "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400, stale-if-error=604800";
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
    return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD" }) });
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
  const full = wrapArchivePage(title, bodyHtml, leftHtml, reqUrl.origin, reqUrl.pathname);
  const etag = `"a${fnv1a(full)}"`;
  const headers = sec({
    "content-type": "text/html; charset=utf-8",
    etag,
    "cache-control": "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400, stale-if-error=604800",
    "cache-tag": tags.join(","),
  });
  if (ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
    return new Response(null, { status: 304, headers });
  }
  return new Response(request.method === "HEAD" ? null : full, { headers });
}

async function handleAdminPurge(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
  if (request.method !== "POST") {
    return Response.json({ error: "method not allowed" }, { status: 405, headers: sec({}) });
  }
  const auth = adminAuth(request, env);
  if (!auth.ok) {
    return Response.json(
      { error: auth.status === 404 ? "not found" : "forbidden" },
      { status: auth.status, headers: sec({}) },
    );
  }
  let tags: string[] = [];
  let urls: string[] = [];
  let body: { tags?: unknown; days?: unknown; urls?: unknown };
  try {
    const parsed: unknown = await request.json();
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      return Response.json({ error: "request body must be a JSON object" }, { status: 400, headers: sec({}) });
    }
    body = parsed as { tags?: unknown; days?: unknown; urls?: unknown };
  } catch (e) {
    console.error("admin purge: invalid JSON body", String(e).slice(0, 200));
    return Response.json({ error: "invalid JSON body" }, { status: 400, headers: sec({}) });
  }
  for (const key of ["tags", "days", "urls"] as const) {
    if (body[key] !== undefined && !Array.isArray(body[key])) {
      return Response.json({ error: `${key} must be an array` }, { status: 400, headers: sec({}) });
    }
  }
  const hasSelector = body.tags !== undefined || body.days !== undefined || body.urls !== undefined;
  if (!hasSelector) {
    // Explicit {} = purge everything tagged wikinews (deploy-time flush).
    tags = ["wikinews"];
  } else {
    if (Array.isArray(body.tags)) {
      tags = body.tags.filter((t): t is string => typeof t === "string").slice(0, 100);
    } else if (Array.isArray(body.days)) {
      tags = body.days
        .filter((d): d is string => typeof d === "string")
        .map((d) => `day-${d}`)
        .slice(0, 100);
    }
    if (Array.isArray(body.urls)) {
      const origin = new URL(request.url).origin;
      urls = body.urls
        .filter((u): u is string => typeof u === "string")
        .map((u) => (u.startsWith("/") ? `${origin}${u}` : u))
        .slice(0, 100);
    }
    if (!tags.length && !urls.length) {
      return Response.json(
        { error: "empty purge request: provide non-empty tags, days, or urls (or {} to purge all)" },
        { status: 400, headers: sec({}) },
      );
    }
  }
  let purgeFailed = false;
  if (tags.length && !(await purgeTags(ctx, tags))) purgeFailed = true;
  if (urls.length) {
    const urlCache = (ctx as ExecutionContext & { cache?: { purge: (o: { urls: string[] }) => Promise<unknown> } }).cache;
    if (!urlCache?.purge) {
      console.error("admin purge by URL unavailable (no ctx.cache.purge)", urls);
      purgeFailed = true;
    } else {
      try {
        await urlCache.purge({ urls });
      } catch (e) {
        console.error("admin purge by URL failed", String(e).slice(0, 200));
        purgeFailed = true;
      }
    }
  }
  if (purgeFailed) {
    return Response.json({ error: "cache purge failed", purged: tags, purgedUrls: urls }, { status: 502, headers: sec({}) });
  }
  return Response.json({ purged: tags, purgedUrls: urls }, { headers: sec({}) });
}

function timingSafeEqualStr(a: string, b: string): boolean {
  let diff = a.length ^ b.length;
  for (let i = 0; i < b.length; i++) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
}

type AdminAuth = { ok: true } | { ok: false; status: 404 | 403 };

function adminAuth(request: Request, env: Env): AdminAuth {
  const stored = env.ADMIN_TOKEN ?? null;
  if (!stored) return { ok: false, status: 404 };
  const supplied =
    (request.headers.get("authorization") ?? "").replace(/^Bearer\s+/i, "") ||
    request.headers.get("x-admin-token") ||
    "";
  return timingSafeEqualStr(supplied, stored) ? { ok: true } : { ok: false, status: 403 };
}

async function handleAdminStatus(request: Request, env: Env): Promise<Response> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return Response.json({ error: "method not allowed" }, { status: 405, headers: sec({}) });
  }
  const auth = adminAuth(request, env);
  if (!auth.ok) {
    return Response.json(
      { error: auth.status === 404 ? "not found" : "forbidden" },
      { status: auth.status, headers: sec({}) },
    );
  }
  const registry: Record<string, number> = {};
  try {
    const listed = await env.KV.list({ prefix: "rev:" });
    for (const k of listed.keys) {
      const v = await env.KV.get(k.name);
      if (v !== null) registry[k.name.slice(4)] = Number(v);
    }
  } catch (e) {
    console.error("status: KV list failed", String(e).slice(0, 200));
  }
  let lastPoll: unknown = null;
  try {
    const raw = await env.KV.get("meta:lastpoll");
    if (raw) lastPoll = JSON.parse(raw);
  } catch (e) {
    console.error("status: lastpoll read failed", String(e).slice(0, 200));
  }
  return Response.json({ today: isoForDate(new Date()), registry, lastPoll }, { headers: sec({}) });
}

function handleRobots(request: Request, origin: string): Response {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD" }) });
  }
  const body = `User-agent: *\nAllow: /\nSitemap: ${origin}/sitemap.xml\n`;
  return new Response(request.method === "HEAD" ? null : body, {
    headers: sec({
      "content-type": "text/plain; charset=utf-8",
      "cache-control": "public, max-age=86400, s-maxage=86400",
      "cache-tag": "wikinews,robots",
    }),
  });
}

async function handleSitemap(
  request: Request, origin: string, env: Env, ctx: ExecutionContext,
): Promise<Response> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD" }) });
  }
  const todayIso = isoForDate(new Date());
  const etag = `"sitemap-${todayIso}"`;
  const headers = sec({
    "content-type": "application/xml; charset=utf-8",
    etag,
    "cache-control": "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400, stale-if-error=604800",
    "cache-tag": "wikinews,sitemap,archive",
  });
  if (ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
    return new Response(null, { status: 304, headers });
  }
  if (request.method === "HEAD") {
    return new Response(null, { headers });
  }
  // Serve the poller-maintained KV copy when current; generate (and store
  // for other PoPs) only on the first miss of the day.
  let body: string | null = null;
  try {
    if ((await env.KV.get("meta:sitemap-date")) === todayIso) {
      body = await env.KV.get("meta:sitemap");
    }
  } catch (e) {
    console.error("sitemap KV read failed", String(e).slice(0, 200));
  }
  if (!body) {
    body = buildSitemap(origin, todayIso);
    const generated = body;
    ctx.waitUntil(
      (async () => {
        try {
          await env.KV.put("meta:sitemap", generated);
          await env.KV.put("meta:sitemap-date", todayIso);
        } catch (e) {
          console.error("sitemap KV store failed", String(e).slice(0, 200));
        }
      })(),
    );
  }
  return new Response(body, { headers });
}

/** No-news shell for a missing in-range day: normal day-page chrome, 404. */
function noNewsResponse(iso: string, todayIso: string, origin: string, method: string): Response {
  const placeholder = wrapPage(iso, 0, "<p>No news for this date.</p>", todayIso, undefined, origin);
  return new Response(method === "HEAD" ? null : placeholder, {
    status: 404,
    headers: sec({
      "content-type": "text/html; charset=utf-8",
      "cache-control": "public, max-age=60",
      "cache-tag": `wikinews,day-${iso}`,
    }),
  });
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/__admin/purge") {
      return handleAdminPurge(request, env, ctx);
    }
    if (
      (request.method === "GET" || request.method === "HEAD") &&
      url.search &&
      !url.pathname.startsWith("/__admin")
    ) {
      return new Response(null, { status: 302, headers: sec({ location: url.pathname }) });
    }
    if (url.pathname === "/sw.js") {
      if (request.method !== "GET" && request.method !== "HEAD") {
        return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD" }) });
      }
      // Worker CSP, not the document one: default-src 'none' would block the
      // SW context's own fetch() (connect-src fallback), failing install at
      // caches.addAll(["/"]). The fetch handler only proxies same-origin GETs.
      const swHeaders = sec({
        "content-type": "text/javascript; charset=utf-8",
        "cache-control": "public, max-age=0, must-revalidate",
        "cache-tag": "wikinews,sw",
      });
      swHeaders["content-security-policy"] = "default-src 'none'; connect-src 'self'";
      return new Response(request.method === "HEAD" ? null : SW_JS, { headers: swHeaders });
    }

    if (url.pathname === "/__admin/status") {
      return handleAdminStatus(request, env);
    }
    if (url.pathname === "/robots.txt") {
      return handleRobots(request, url.origin);
    }
    if (url.pathname === "/sitemap.xml") {
      return handleSitemap(request, url.origin, env, ctx);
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
      return new Response("Method not allowed", { status: 405, headers: sec({ allow: "GET, HEAD" }) });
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
      return noNewsResponse(route.iso, todayIso, url.origin, request.method);
    }

    const candidates: string[] = "iso" in route ? [route.iso] : [todayIso, yesterdayIso];
    const conditional = request.headers.has("if-none-match");
    let upstreamFailed = false;

    for (const iso of candidates) {
      const title = titleForIso(iso);
      const tags = ["wikinews", `day-${iso}`, ...("home" in route ? ["current"] : [])];
      try {
        // Conditional GETs (browser or platform revalidation) use a cheap
        // revid-only check first, answering 304 without a content fetch.
        // HEAD deliberately skips it: a revid alone cannot distinguish an
        // empty shell (page created, no news yet — GET 404s) from a real
        // page, so HEAD takes the content path below (guard included) and
        // returns headers only. Plain misses likewise go straight to the
        // single content fetch, which also returns the revid.
        if (conditional && request.method !== "HEAD") {
          const revid = await revidOnly(title);
          if (revid === null) continue;
          const etag = `"${revid}-r${RENDER_VERSION}"`;
          if (ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
            return new Response(null, {
              status: 304,
              headers: sec({
                "content-type": "text/html; charset=utf-8",
                etag,
                "cache-control": cacheControlFor(iso, todayIso),
                "cache-tag": tags.join(","),
              }),
            });
          }
          // Mismatch: fall through to the content fetch.
        }

        const content = await fetchContent(title);
        if (!content) continue;

        const bodyHtml = renderWikitext(content.wikitext);
        if (textLength(bodyHtml) < 40) continue; // day page created, no news yet

        const etag = `"${content.revid}-r${RENDER_VERSION}"`;
        const headers = sec({
          "content-type": "text/html; charset=utf-8",
          etag,
          "cache-control": cacheControlFor(iso, todayIso),
          "cache-tag": tags.join(","),
        });
        if (conditional && ifNoneMatchMatches(request.headers.get("if-none-match"), etag)) {
          return new Response(null, { status: 304, headers });
        }
        const currentForNav = "home" in route && iso !== todayIso ? iso : todayIso;
        const full = wrapPage(iso, content.revid, bodyHtml, currentForNav, content.timestamp, url.origin);
        return new Response(request.method === "HEAD" ? null : full, { headers });
      } catch (e) {
        upstreamFailed = true;
        if (e instanceof OversizedWikitextError) {
          console.error("oversized wikitext", title, e.wikitextLength);
        } else {
          console.error("upstream fetch failed", title, String(e).slice(0, 200));
        }
        continue;
      }
    }

    if (upstreamFailed) {
      return new Response("Upstream unavailable", {
        status: 502,
        headers: sec({ "cache-control": "public, max-age=30", "cache-tag": "wikinews,current" }),
      });
    }
    // In-range day with no Wikipedia page (or an empty shell) yet: render
    // the normal day-page shell (nav header, date, footer) with a no-news
    // message instead of the bare Not found page. Status stays 404 with
    // the short negative cache, so the day appears as soon as Wikipedia
    // publishes it and crawlers/SW keep treating it as missing.
    const missIso = "iso" in route ? route.iso : todayIso;
    return noNewsResponse(missIso, todayIso, url.origin, request.method);
  },

  async scheduled(event: ScheduledEvent, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(
      pollInvalidator(env, ctx)
        .then((r) => { if (r.changed > 0) console.log(JSON.stringify(r)); })
        .catch((e) => console.error("scheduled job failed", event.cron, String(e).slice(0, 500))),
    );
  },
};
