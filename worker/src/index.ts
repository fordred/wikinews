// Wikinews Worker (clean-slate pull architecture):
// - Serving: Workers Caching in front; on miss/revalidation this handler
//   pulls the day's wikitext from Wikipedia, renders minimal HTML, and
//   returns it with Cache-Tag/ETag for the platform cache to store.
// - Freshness: the scheduled handler (ingest.ts) invalidates changed
//   days' tags within ~1 minute of a Wikipedia edit. No page storage.

import { renderWikitext } from "./render.js";
import { fetchContent, pollInvalidator, revidOnly, textLength } from "./ingest.js";
import { NAV_CSS, navHtml } from "./nav.js";
import {
  START_ISO, dateFromIso, isoForDate, parseRoute, titleForIso,
} from "./dates.js";
import type { Env } from "./env.js";

const CSS =
  "body{font:16px/1.45 system-ui,sans-serif;margin:16px auto;max-width:42em;padding:0 12px}" +
  "h4{margin:1em 0 .3em}ul{margin:.2em 0;padding-left:1.4em}li{margin:.3em 0}" +
  "a{color:#0645ad}footer{margin-top:2em;font-size:.85em;opacity:.75}" +
  "@media(prefers-color-scheme:dark){body{background:#111;color:#eee}a{color:#8ab4ff}}";

function wrapPage(iso: string, revid: number, bodyHtml: string, currentIso: string): string {
  const d = dateFromIso(iso);
  const dayUrl = `https://en.wikipedia.org/wiki/${titleForIso(iso).replace(/ /g, "_")}`;
  return (
    `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
    `<meta name="viewport" content="width=device-width,initial-scale=1">` +
    `<meta name="wikinews-revid" content="${revid}">` +
    `<title>Wikipedia news — ${iso}</title><style>${CSS}${NAV_CSS}</style></head>` +
    `<body>${navHtml(iso, currentIso)}${bodyHtml}` +
    `<footer>Source: <a href="${dayUrl}">Wikipedia — Portal:Current events</a> · ` +
    `<a href="https://creativecommons.org/licenses/by-sa/4.0/">CC BY-SA 4.0</a></footer>` +
    `</body></html>`
  );
}

const NOT_FOUND =
  `<!doctype html><html lang="en"><head><meta charset="utf-8">` +
  `<meta name="viewport" content="width=device-width,initial-scale=1"><title>Not found</title>` +
  `<style>body{font:16px/1.45 system-ui,sans-serif;margin:16px auto;max-width:42em;padding:0 12px}` +
  `@media(prefers-color-scheme:dark){body{background:#111;color:#eee}}</style></head>` +
  `<body><h1>Not found</h1><p>No news for that date.</p></body></html>`;

function cacheControlFor(iso: string, todayIso: string): string {
  const hot = iso >= isoMinusDays(todayIso, 1);
  return hot
    ? "public, max-age=30, s-maxage=60, stale-while-revalidate=120, stale-if-error=86400"
    : "public, max-age=3600, s-maxage=3600, stale-while-revalidate=86400, stale-if-error=604800";
}

function isoMinusDays(iso: string, days: number): string {
  return isoForDate(new Date(dateFromIso(iso).getTime() - days * 86_400_000));
}

function ifNoneMatchMatches(header: string | null, etag: string): boolean {
  if (!header) return false;
  if (header.trim() === "*") return true;
  return header.split(",").some((t) => t.trim().replace(/^W\//, "") === etag);
}

export default {
  async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const route = parseRoute(url.pathname);
    if (!route) {
      return new Response(NOT_FOUND, {
        status: 404,
        headers: { "content-type": "text/html; charset=utf-8", "cache-control": "public, max-age=60" },
      });
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method not allowed", { status: 405, headers: { allow: "GET, HEAD" } });
    }

    const todayIso = isoForDate(new Date());
    const tomorrowIso = isoMinusDays(todayIso, -1);
    const yesterdayIso = isoMinusDays(todayIso, 1);

    // Dated routes outside the supported range never reach upstream.
    if ("iso" in route && (route.iso < START_ISO || route.iso > tomorrowIso)) {
      return new Response(NOT_FOUND, {
        status: 404,
        headers: {
          "content-type": "text/html; charset=utf-8",
          "cache-control": "public, max-age=60",
          "cache-tag": `day-${route.iso}`,
        },
      });
    }

    const candidates: string[] =
      "iso" in route ? [route.iso] : [todayIso, yesterdayIso];
    let upstreamFailed = false;

    for (const iso of candidates) {
      const title = titleForIso(iso);
      let revid: number | null;
      try {
        revid = await revidOnly(title);
      } catch (e) {
        upstreamFailed = true;
        console.error("revid check failed", title, String(e).slice(0, 200));
        continue;
      }
      if (revid === null) continue;

      const tags = [`day-${iso}`, ...("home" in route ? ["current"] : [])];
      const headers: Record<string, string> = {
        "content-type": "text/html; charset=utf-8",
        etag: `"${revid}"`,
        "cache-control": cacheControlFor(iso, todayIso),
        "cache-tag": tags.join(","),
      };

      if (ifNoneMatchMatches(request.headers.get("if-none-match"), `"${revid}"`)) {
        return new Response(null, { status: 304, headers });
      }
      if (request.method === "HEAD") {
        return new Response(null, { headers });
      }

      let content: { revid: number; wikitext: string } | null;
      try {
        content = await fetchContent(title);
      } catch (e) {
        upstreamFailed = true;
        console.error("content fetch failed", title, String(e).slice(0, 200));
        continue;
      }
      if (!content) continue;

      const bodyHtml = renderWikitext(content.wikitext);
      if (textLength(bodyHtml) < 40) continue; // day page created, no news yet

      const currentForNav = "home" in route && iso !== todayIso ? iso : todayIso;
      const full = wrapPage(iso, content.revid, bodyHtml, currentForNav);
      return new Response(full, {
        headers: { ...headers, etag: `"${content.revid}"` },
      });
    }

    if (upstreamFailed) {
      return new Response("Upstream unavailable", {
        status: 502,
        headers: { "cache-control": "public, max-age=30", "cache-tag": "current" },
      });
    }
    const missIso = "iso" in route ? route.iso : todayIso;
    return new Response(NOT_FOUND, {
      status: 404,
      headers: {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "public, max-age=60",
        "cache-tag": `day-${missIso}`,
      },
    });
  },

  async scheduled(event: ScheduledEvent, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(
      pollInvalidator(env, ctx)
        .then((r) => console.log(JSON.stringify(r)))
        .catch((e) => console.error("scheduled job failed", event.cron, String(e).slice(0, 500))),
    );
  },
};
