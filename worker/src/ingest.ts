// Upstream access + cache invalidation.
//
// Serving is pull-based (see index.ts): Wikipedia is fetched only on cache
// miss/revalidation. This module's cron job exists solely to invalidate
// Workers Caching entries when Wikipedia edits land, detected via the
// RecentChanges feed. KV holds only a tiny revid registry (rev:<iso>),
// written by the poller when a revid actually changes.

import { filterDayChanges, type RcEvent } from "./render.js";
import { isoForDate, isoFromTitle, slugForIso, titleForDate } from "./dates.js";
import { buildSitemap } from "./archive.js";
import type { Env } from "./env.js";

const API = "https://en.wikipedia.org/w/api.php";
const UA = "wikinews-worker/2.0 (https://github.com/fordred/wikinews; ford.red@gmail.com)";
const SITE_ORIGIN = "https://wikinews.ford-red.workers.dev";

/** Bound every upstream/self fetch: a hung Wikipedia must surface as an
 * error (triggering stale-if-error / retry next poll), not hang the
 * request or cron invocation. */
const FETCH_TIMEOUT_MS = 5_000;
/** Quiet polls refresh meta:lastpoll at most this often (heartbeat), so
 * /__admin/status can distinguish a dead cron from no edits without
 * burning the 1k/day KV write quota (≤48 writes/day). */
const LASTPOLL_HEARTBEAT_MS = 30 * 60_000;
/** Brief pause between the two apiJson attempts (rate-limit backoff). */
function retryPause(): Promise<void> {
  // Executor form: Promise.withResolvers is absent from the ES2022 lib
  // typing this project compiles against (TS2550).
  return new Promise((resolve) => setTimeout(resolve, 250));
}

interface WikiPage {
  title: string;
  missing?: boolean;
  revisions?: { revid: number; timestamp?: string; slots?: { main: { content: string } } }[];
}
interface WikiResp {
  query?: { pages?: WikiPage[]; recentchanges?: RcEvent[] };
  continue?: { rccontinue?: string };
}

async function apiJson(params: string): Promise<WikiResp> {
  const url = `${API}?${params}&format=json&formatversion=2&maxlag=5`;
  for (let attempt = 0; attempt < 2; attempt++) {
    let retryable = true;
    try {
      const resp = await fetch(url, {
        headers: { "User-Agent": UA, "Accept-Encoding": "gzip" },
        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      });
      if ((resp.status === 429 || resp.status === 503) && attempt === 0) {
        // Wikimedia rate-limit / maxlag=5 shed: drain, brief pause, retry once.
        await resp.text().catch(() => undefined);
        await retryPause();
        continue;
      }
      if (!resp.ok) {
        retryable = false;
        throw new Error(`Wikipedia API ${resp.status} for ${params.slice(0, 60)}`);
      }
      return (await resp.json()) as WikiResp;
    } catch (e) {
      if (!retryable || attempt === 1) throw e;
      await retryPause();
    }
  }
  throw new Error("unreachable");
}

/** Latest revid for one day title, or null if the page does not exist. */
export async function revidOnly(title: string): Promise<number | null> {
  const data = await apiJson(
    `action=query&prop=revisions&rvslots=main&rvprop=ids&titles=${encodeURIComponent(title)}`,
  );
  const page = data.query?.pages?.[0];
  return page?.revisions?.[0]?.revid ?? null;
}

/** Wikitext exceeded the size guard. Distinct from "page does not exist":
 * serving surfaces this as 502, never as a missing-day 404. */
export class OversizedWikitextError extends Error {
  readonly wikitextLength: number;
  constructor(title: string, wikitextLength: number) {
    super(`oversized wikitext for ${title}: ${wikitextLength} chars`);
    this.name = "OversizedWikitextError";
    this.wikitextLength = wikitextLength;
  }
}

/** Full wikitext + revid for one day title, or null if it does not exist.
 * Throws OversizedWikitextError when content exceeds the size guard. */
export async function fetchContent(
  title: string,
): Promise<{ revid: number; wikitext: string; timestamp: string } | null> {
  const data = await apiJson(
    `action=query&prop=revisions&rvslots=main&rvprop=content%7Cids%7Ctimestamp&titles=${encodeURIComponent(title)}`,
  );
  const rev = data.query?.pages?.[0]?.revisions?.[0];
  const wikitext = rev?.slots?.main?.content;
  if (!rev || wikitext === undefined) return null;
  if (wikitext.length > 100_000) {
    throw new OversizedWikitextError(title, wikitext.length);
  }
  return { revid: rev.revid, wikitext, timestamp: rev.timestamp ?? "" };
}

export function textLength(html: string): number {
  // Rough text-length estimate for the empty-page guard only; not a
  // sanitizer (rendered output is escaped in render.ts).
  let n = 0;
  for (const part of html.split("<")) {
    const gt = part.indexOf(">");
    n += (gt === -1 ? part : part.slice(gt + 1)).length;
  }
  return n;
}

async function latestRevids(titles: string[]): Promise<Map<string, number | null>> {
  const map = new Map<string, number | null>();
  for (let i = 0; i < titles.length; i += 50) {
    const chunk = titles.slice(i, i + 50);
    const data = await apiJson(
      `action=query&prop=revisions&rvslots=main&rvprop=ids&titles=${encodeURIComponent(chunk.join("|"))}`,
    );
    for (const page of data.query?.pages ?? []) {
      map.set(page.title, page.revisions?.[0]?.revid ?? null);
    }
  }
  return map;
}

type CacheCtx = ExecutionContext & {
  cache?: { purge: (o: { tags: string[] }) => Promise<unknown> };
};

/** Returns true only when the purge actually ran. Callers must not advance
 * the revid registry on false (the poller retries on the next tick). */
export async function purgeTags(ctx: ExecutionContext, tags: string[]): Promise<boolean> {
  const cache = (ctx as CacheCtx).cache;
  if (!cache?.purge) {
    console.error("cache purge unavailable (no ctx.cache.purge)", tags);
    return false;
  }
  try {
    await cache.purge({ tags });
    return true;
  } catch (e) {
    console.error("cache purge failed", tags, String(e).slice(0, 200));
    return false;
  }
}

/** Invoke our own fetch handler. A global fetch() to our own workers.dev URL
 * from inside the Worker never reaches the handler (same-zone limitation:
 * edge 404, no invocation), so route via the SELF service binding when
 * present; fall back to global fetch where no binding exists (tests). */
function selfFetch(env: Env, url: string, init?: RequestInit): Promise<Response> {
  const withTimeout: RequestInit = { ...init, signal: init?.signal ?? AbortSignal.timeout(FETCH_TIMEOUT_MS) };
  return env.SELF ? env.SELF.fetch(url, withTimeout) : fetch(url, withTimeout);
}

async function getRegistryRev(env: Env, iso: string): Promise<number | null> {
  try {
    const v = await env.KV.get(`rev:${iso}`);
    return v ? Number(v) : null;
  } catch {
    return null;
  }
}

export interface PollResult {
  kind: "poll";
  rcEvents: number;
  checked: number;
  changed: number;
  purgedTags: number;
  warmed: number;
}

/** Every-minute poll: detect Wikipedia edits, invalidate affected cache tags. */
export async function pollInvalidator(env: Env, ctx: ExecutionContext): Promise<PollResult> {
  const now = new Date();
  const todayIso = isoForDate(now);
  const yesterdayIso = isoForDate(new Date(now.getTime() - 86_400_000));
  const latest = new Map<string, number | null>();
  const force = [titleForDate(now), titleForDate(new Date(now.getTime() - 86_400_000))];
  for (const [t, r] of await latestRevids(force)) latest.set(t, r);

  let rcCount = 0;
  try {
    const rcstart = new Date(now.getTime() - 10 * 60_000).toISOString().replace(/\.\d+Z$/, "Z");
    // Paginate with rccontinue: one 500-event page over the whole Portal
    // namespace can truncate the 10-min window (rcdir=newer returns the
    // oldest first), permanently dropping historical-day edits behind
    // the cut. Cap at 5 pages (2,500 events / 5 subrequests); sustained
    // volume beyond that still leaves today/yesterday covered by the
    // forced revid check above.
    const events: RcEvent[] = [];
    let rccontinue: string | undefined;
    for (let page = 0; page < 5; page++) {
      const cont = rccontinue ? `&rccontinue=${encodeURIComponent(rccontinue)}` : "";
      const rc = await apiJson(
        `action=query&list=recentchanges&rcnamespace=100&rcstart=${encodeURIComponent(rcstart)}${cont}&rcdir=newer&rclimit=500&rcprop=title%7Ctimestamp%7Cids%7Ctype`,
      );
      const batch = rc.query?.recentchanges ?? [];
      events.push(...batch);
      rccontinue = rc.continue?.rccontinue;
      if (!rccontinue || batch.length === 0) break;
    }
    rcCount = events.length;
    for (const [title, e] of filterDayChanges(events)) {
      if (e.type === "delete") latest.set(title, null);
      else if (!latest.has(title) || (e.revid ?? 0) > (latest.get(title) ?? 0)) latest.set(title, e.revid ?? null);
    }
  } catch (e) {
    console.error("poll: recentchanges failed", String(e).slice(0, 200));
  }

  const tags: string[] = [];
  const warmIsos: string[] = [];
  // Registry writes are deferred until the purge below succeeds: writing
  // first would make a failed purge unretryable (the next poll would see
  // reg === revid and skip). Purge-then-write may re-purge once if a KV
  // write fails after a successful purge — harmless.
  const pending: { iso: string; revid: number | null }[] = [];
  let sitemapDirty = false;
  for (const [title, revid] of latest) {
    const iso = isoFromTitle(title);
    if (!iso) continue;
    const reg = await getRegistryRev(env, iso);
    if (revid === null) {
      if (reg !== null) {
        pending.push({ iso, revid: null });
        tags.push(`day-${iso}`);
      }
      continue;
    }
    if (reg !== revid) {
      pending.push({ iso, revid });
      tags.push(`day-${iso}`);
      if (iso >= yesterdayIso) {
        tags.push("current");
        warmIsos.push(iso);
      }
      if (iso === todayIso) {
        tags.push("archive", "sitemap");
        sitemapDirty = true;
      }
    }
  }
  const changed = pending.length;
  const uniqueTags = [...new Set(tags)];
  let purgedOk = uniqueTags.length === 0;
  if (uniqueTags.length) {
    // ctx.cache.purge from the scheduled handler does not reliably evict
    // entries in other PoPs (observed live 2026-12-25), so purge via the
    // admin endpoint in fetch context when a token is set. That call must
    // go through the SELF service binding: a same-zone global fetch() to
    // our workers.dev URL is edge-404'd and never invokes the handler
    // (observed live 2026-12-26, Issues fingerprint a156ba1c).
    let purgedViaEndpoint = false;
    const token = env.ADMIN_TOKEN ?? "";
    if (token) {
      try {
        const r = await selfFetch(env, `${SITE_ORIGIN}/__admin/purge`, {
          method: "POST",
          headers: { "content-type": "application/json", authorization: `Bearer ${token}`, "user-agent": UA },
          body: JSON.stringify({ tags: uniqueTags }),
        });
        await r.text();
        purgedViaEndpoint = r.ok;
        if (!r.ok) console.error("purge endpoint failed", r.status);
      } catch (e) {
        console.error("purge endpoint failed", String(e).slice(0, 200));
      }
    }
    let fallbackOk = false;
    if (!purgedViaEndpoint) fallbackOk = await purgeTags(ctx, uniqueTags);
    // Advance the registry only on a purge that actually evicts globally:
    // endpoint success, or the ctx.cache fallback when no token is set
    // (with a token set but the endpoint down, the local-PoP-only fallback
    // must not advance it — the next poll retries the endpoint purge).
    purgedOk = purgedViaEndpoint || (!token && fallbackOk);
  }
  if (!purgedOk) {
    console.error("purge failed; revid registry not updated, will retry next poll", uniqueTags);
  } else {
    for (const p of pending) {
      if (p.revid === null) await env.KV.delete(`rev:${p.iso}`);
      else await env.KV.put(`rev:${p.iso}`, String(p.revid));
    }
  }
  // meta:lastpoll: record applied changes; on quiet polls refresh it at
  // most every LASTPOLL_HEARTBEAT_MS so status shows cron liveness.
  let heartbeatDue = true;
  try {
    const raw = await env.KV.get("meta:lastpoll");
    const parsed = raw ? (JSON.parse(raw) as { at?: unknown }) : null;
    const atMs = typeof parsed?.at === "string" ? Date.parse(parsed.at) : Number.NaN;
    heartbeatDue = !Number.isFinite(atMs) || Date.now() - atMs >= LASTPOLL_HEARTBEAT_MS;
  } catch (e) {
    console.error("lastpoll read failed", String(e).slice(0, 200));
  }
  if ((purgedOk && changed > 0) || heartbeatDue) {
    try {
      await env.KV.put(
        "meta:lastpoll",
        JSON.stringify({
          at: new Date().toISOString(),
          changed: purgedOk ? changed : 0,
          ...(!purgedOk ? { pendingChanged: changed } : {}),
          checked: latest.size,
          rcEvents: rcCount,
          purgedTags: purgedOk ? uniqueTags.length : 0,
        }),
      );
    } catch (e) {
      console.error("lastpoll store failed", String(e).slice(0, 200));
    }
  }
  // Warm the purged hot pages so the first visitor after an edit hits cache
  // instead of paying the upstream pull. Self-fetch invokes our own fetch
  // handler, whose response the platform stores.
  if (sitemapDirty && purgedOk) {
    try {
      // Sitemap content depends only on today's date, not the revid: skip
      // the rebuild (9k-URL string) and the KV writes when this date is
      // already stored — today's page may change many times a day.
      // handleSitemap also regenerates lazily on a miss regardless.
      if ((await env.KV.get("meta:sitemap-date")) !== todayIso) {
        await env.KV.put("meta:sitemap", buildSitemap(SITE_ORIGIN, todayIso));
        await env.KV.put("meta:sitemap-date", todayIso);
      }
    } catch (e) {
      console.error("sitemap store failed", String(e).slice(0, 200));
    }
  }
  for (const iso of purgedOk ? warmIsos.slice(0, 2) : []) {
    try {
      const r = await selfFetch(env, `${SITE_ORIGIN}/${slugForIso(iso)}`, { headers: { "user-agent": UA } });
      await r.text();
      // 404 is expected while today's page is still an empty shell
      // (handler's designed not-found); keep it visible but not an error.
      if (!r.ok) console.warn("warm failed", iso, r.status);
    } catch (e) {
      console.error("warm failed", iso, String(e).slice(0, 200));
    }
  }
  return {
    kind: "poll",
    rcEvents: rcCount,
    checked: latest.size,
    changed: purgedOk ? changed : 0,
    purgedTags: purgedOk ? uniqueTags.length : 0,
    warmed: purgedOk ? Math.min(warmIsos.length, 2) : 0,
  };
}
