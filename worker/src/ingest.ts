// Upstream access + cache invalidation.
//
// Serving is pull-based (see index.ts): Wikipedia is fetched only on cache
// miss/revalidation. This module's cron job exists solely to invalidate
// Workers Caching entries when Wikipedia edits land, detected via the
// RecentChanges feed. KV holds only a tiny revid registry (rev:<iso>),
// written by the poller when a revid actually changes.

import { filterDayChanges, isDeleteEvent, type RcEvent } from "./render.js";
import { isoForDate, isoFromTitle, slugForIso, titleForDate } from "./dates.js";
import { SITE_ORIGIN } from "./env.js";

const API = "https://en.wikipedia.org/w/api.php";
const UA = "wikinews-worker/2.0 (https://github.com/fordred/wikinews; ford.red@gmail.com)";

/** Bound every upstream/self fetch: a hung Wikipedia must surface as an
 * error (triggering stale-if-error / retry next poll), not hang the
 * request or cron invocation. */
const FETCH_TIMEOUT_MS = 5_000;
/** Quiet polls refresh meta:lastpoll at most this often (heartbeat), so
 * /__admin/status can distinguish a dead cron from no edits without
 * burning the 1k/day KV write quota (≤48 writes/day). */
const LASTPOLL_HEARTBEAT_MS = 30 * 60_000;
/** Changed polls also refresh meta:lastpoll, but at most this often: a
 * page edited every minute would otherwise write lastpoll+registry
 * every minute (~2,880 KV writes/day, over the 1k/day free quota). */
const LASTPOLL_CHANGE_THROTTLE_MS = 5 * 60_000;
/** Brief pause between the two apiJson attempts (rate-limit backoff). */
function retryPause(): Promise<void> {
  // Executor form: Promise.withResolvers is absent from the ES2022 lib
  // typing this project compiles against (TS2550).
  return new Promise((resolve) => setTimeout(resolve, 250));
}

interface WikiPage {
  title: string;
  missing?: boolean;
  revisions?: { revid: number; size?: number; timestamp?: string; slots?: { main: { content: string } } }[];
}
interface WikiResp {
  query?: { pages?: WikiPage[]; recentchanges?: RcEvent[] };
  continue?: { rccontinue?: string };
  // MediaWiki returns HTTP 200 with an error object for API-level failures
  // (bad params, maxlag, ratelimited); must not be read as "no data".
  error?: { code?: string; info?: string };
}

/** Hard cap on one upstream JSON body, enforced while streaming so an
 * oversized / hostile response never buffers unboundedly in memory. The
 * 100k-char wikitext guard in fetchContent applies after parse; this cap
 * (well above any legitimate day-page response) backstops it. */
const MAX_JSON_BYTES = 1_000_000;

class OversizedResponseError extends Error {
  constructor(bytes: number) {
    super(`upstream JSON exceeded ${MAX_JSON_BYTES} byte cap (>${bytes})`);
    this.name = "OversizedResponseError";
  }
}

/** Read a response body under a byte cap, then JSON-parse it. */
async function readJsonCapped(resp: Response): Promise<WikiResp> {
  const declared = Number(resp.headers.get("content-length") ?? "");
  if (Number.isFinite(declared) && declared > MAX_JSON_BYTES) {
    throw new OversizedResponseError(declared);
  }
  if (!resp.body) return (await resp.json()) as WikiResp;
  const reader = resp.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.length;
    if (total > MAX_JSON_BYTES) {
      await reader.cancel().catch(() => undefined);
      throw new OversizedResponseError(total);
    }
    chunks.push(value);
  }
  const buf = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    buf.set(c, off);
    off += c.length;
  }
  return JSON.parse(new TextDecoder().decode(buf)) as WikiResp;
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
        await resp.body?.cancel().catch(() => undefined);
        await retryPause();
        continue;
      }
      if (!resp.ok) {
        retryable = false;
        throw new Error(`Wikipedia API ${resp.status} for ${params.slice(0, 60)}`);
      }
      // Parse errors are not retryable: refetching a malformed body just
      // doubles upstream bytes. Only network/timeout/429/503 retry.
      let data: WikiResp;
      try {
        data = await readJsonCapped(resp);
      } catch (e) {
        retryable = false;
        throw e;
      }
      if (data.error) {
        const code = data.error.code ?? "unknown";
        retryable = code === "maxlag" || code === "ratelimited";
        throw new Error(`Wikipedia API error ${code} for ${params.slice(0, 60)}`);
      }
      return data;
    } catch (e) {
      if (!retryable || attempt === 1) throw e;
      await retryPause();
    }
  }
  throw new Error("unreachable");
}

export interface RevInfo {
  revid: number;
  /** Latest revision wikitext size in bytes when requested; undefined
   * when the API omits it. Lets callers skip content fetches for empty
   * day shells (a bare {{Current events}} template, a few dozen bytes)
   * and answer HEAD definitively for real (multi-KB) pages. */
  size?: number;
}

/** Latest revid (+ size) for one day title, or null if it does not exist. */
export async function revidAndSize(title: string): Promise<RevInfo | null> {
  const data = await apiJson(
    `action=query&prop=revisions&rvslots=main&rvprop=ids%7Csize&titles=${encodeURIComponent(title)}`,
  );
  const page = data.query?.pages?.[0];
  const rev = page?.revisions?.[0];
  if (!rev) return null;
  return { revid: rev.revid, size: rev.size };
}

/** Latest revid for one day title, or null if the page does not exist. */
export async function revidOnly(title: string): Promise<number | null> {
  return (await revidAndSize(title))?.revid ?? null;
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

interface PollUpstream {
  latest: Map<string, number | null>;
  events: RcEvent[];
  /** First (merged forced+RC) page succeeded — forced revids are usable. */
  firstPageOk: boolean;
  /** Upstream error text (first page or a later RC page), else null. */
  error: string | null;
}

/** One merged API request covers the forced today/yesterday revid check
 * (prop=revisions&titles=…) and the first RecentChanges page
 * (list=recentchanges): 1 call/min base instead of 2, i.e. 1,440/day.
 * RC paginates with rccontinue (newer-first, oldest in window first) up
 * to 5 pages total; a page-2+ failure keeps page-1 data and is reported
 * via `error` rather than discarding the whole poll. Likewise, hitting
 * the 5-page cap with rccontinue still pending is reported via `error`
 * (degraded) instead of silently masquerading as a fully scanned window. */
async function pollUpstream(now: Date): Promise<PollUpstream> {
  const latest = new Map<string, number | null>();
  const events: RcEvent[] = [];
  const forceTitles = [titleForDate(now), titleForDate(new Date(now.getTime() - 86_400_000))];
  const rcstart = new Date(now.getTime() - 10 * 60_000).toISOString().replace(/\.\d+Z$/, "Z");
  const rcParams =
    `list=recentchanges&rcnamespace=100&rcstart=${encodeURIComponent(rcstart)}` +
    `&rcdir=newer&rclimit=500&rcprop=title%7Ctimestamp%7Cids%7Cloginfo`;
  let firstPageOk = false;
  let error: string | null = null;
  let truncated = false;
  try {
    const first = await apiJson(
      `action=query&prop=revisions&rvslots=main&rvprop=ids&titles=${encodeURIComponent(forceTitles.join("|"))}&${rcParams}`,
    );
    firstPageOk = true;
    for (const page of first.query?.pages ?? []) {
      latest.set(page.title, page.revisions?.[0]?.revid ?? null);
    }
    events.push(...(first.query?.recentchanges ?? []));
    let rccontinue = first.continue?.rccontinue;
    for (let page = 1; page < 5 && rccontinue; page++) {
      const rc = await apiJson(`action=query&${rcParams}&rccontinue=${encodeURIComponent(rccontinue)}`);
      const batch = rc.query?.recentchanges ?? [];
      events.push(...batch);
      rccontinue = rc.continue?.rccontinue;
      if (page === 4 && rccontinue) truncated = true;
      if (batch.length === 0) break;
    }
  } catch (e) {
    error = String(e).slice(0, 200);
    console.error(JSON.stringify({ msg: "poll: upstream failed", error }));
  }
  if (truncated && error === null) {
    error = "recentchanges truncated after 5 pages (10-min window not fully scanned)";
    console.error(JSON.stringify({ msg: "poll: upstream failed", error }));
  }
  return { latest, events, firstPageOk, error };
}

/** Discard a response body by streaming it (no full-buffer decode). */
async function drainResponse(r: Response): Promise<void> {
  try {
    await r.body?.pipeTo(new WritableStream<Uint8Array>({ write() {} }));
  } catch { /* body discarded; status already captured */ }
}

function chunks<T>(items: T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

/** Returns true only when the purge actually ran. Callers must not advance
 * the revid registry on false (the poller retries on the next tick). */
export async function purgeTags(ctx: ExecutionContext, tags: string[]): Promise<boolean> {
  const cache = ctx.cache;
  if (!cache?.purge) {
    console.error(JSON.stringify({ msg: "cache purge unavailable (no ctx.cache.purge)", tags }));
    return false;
  }
  try {
    const result = await cache.purge({ tags });
    // purge() resolves (does not throw) with success:false when the purge
    // request is rejected, e.g. rate-limited at Free-tier purge limits.
    // Treating resolution as success would advance the registry past
    // entries that were never evicted, with no retry next poll.
    if (!result.success) {
      console.error(JSON.stringify({ msg: "cache purge rejected", tags, errors: JSON.stringify(result.errors).slice(0, 200) }));
      return false;
    }
    return true;
  } catch (e) {
    console.error(JSON.stringify({ msg: "cache purge failed", tags, error: String(e).slice(0, 200) }));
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

/** Registry revid for one day. Throws on KV failure: the caller records
 * it as degradation instead of mistaking an unreadable registry for
 * "no entry" (which would look like a fresh change every poll). */
async function getRegistryRev(env: Env, iso: string): Promise<number | null> {
  // cacheTtl floor (30s): see the conditional fast path in index.ts.
  const v = await env.KV.get(`rev:${iso}`, { cacheTtl: 30 });
  return v ? Number(v) : null;
}

export interface PollResult {
  kind: "poll";
  rcEvents: number;
  checked: number;
  changed: number;
  purgedTags: number;
  /** Warm fetches issued. The cron runs in one PoP, so this warms only
   * that PoP's cache; other PoPs fill on first visitor after the purge. */
  warmed: number;
  /** Merged first page (forced revids + RC page 1) succeeded. */
  forcedOk: boolean;
  /** Full RC pagination completed without error. */
  rcOk: boolean;
  rcError: string | null;
  /** UTC day rolled over since the last recorded poll day. */
  rollover: boolean;
  /** Any upstream/purge/KV degradation this poll. */
  degraded: boolean;
}

/** Every-minute poll: detect Wikipedia edits, invalidate affected cache tags. */
export async function pollInvalidator(env: Env, ctx: ExecutionContext): Promise<PollResult> {
  const now = new Date();
  const todayIso = isoForDate(now);
  const yesterdayIso = isoForDate(new Date(now.getTime() - 86_400_000));
  const { latest, events, firstPageOk, error: upstreamError } = await pollUpstream(now);
  const rcOk = upstreamError === null;
  const rcCount = events.length;
  for (const [title, e] of filterDayChanges(events)) {
    // Real delete/move rows arrive as type:"log" + logtype (see render.ts);
    // legacy synthetic type:"delete" is also accepted.
    if (isDeleteEvent(e)) latest.set(title, null);
    else if (!latest.has(title) || (e.revid ?? 0) > (latest.get(title) ?? 0)) latest.set(title, e.revid ?? null);
  }

  // Previous poll state: heartbeat due + UTC-day rollover detection.
  // Archive/sitemap bodies depend only on todayIso, so they must be
  // purged once at rollover — not on every today-page edit (previous
  // behaviour evicted all archive/sitemap entries per edit).
  let heartbeatDue = true;
  let rollover = true;
  let lastPollAtMs = Number.NaN;
  let lastPollReadFailed = false;
  try {
    const raw = await env.KV.get("meta:lastpoll");
    const parsed = raw ? (JSON.parse(raw) as { at?: unknown; day?: unknown }) : null;
    const atMs = typeof parsed?.at === "string" ? Date.parse(parsed.at) : Number.NaN;
    lastPollAtMs = atMs;
    heartbeatDue = !Number.isFinite(atMs) || Date.now() - atMs >= LASTPOLL_HEARTBEAT_MS;
    rollover = parsed?.day !== todayIso;
  } catch (e) {
    lastPollReadFailed = true;
    console.error(JSON.stringify({ msg: "lastpoll read failed", error: String(e).slice(0, 200) }));
  }

  const tags: string[] = [];
  if (rollover) tags.push("archive", "sitemap");
  const warmIsos: string[] = [];
  // Registry writes are deferred until the purge below succeeds: writing
  // first would make a failed purge unretryable (the next poll would see
  // reg === revid and skip). Purge-then-write may re-purge once if a KV
  // write fails after a successful purge — harmless.
  const pending: { iso: string; revid: number | null }[] = [];
  // Prefetch registry revids concurrently (one KV read per distinct day).
  const regs = new Map<string, number | null>();
  let registryReadFailed = false;
  await Promise.all(
    [...new Set([...latest.keys()].map((t) => isoFromTitle(t)).filter((v): v is string => v !== null))].map(
      async (iso) => {
        try {
          regs.set(iso, await getRegistryRev(env, iso));
        } catch (e) {
          registryReadFailed = true;
          console.error(JSON.stringify({ msg: "registry read failed", iso, error: String(e).slice(0, 200) }));
          regs.set(iso, null);
        }
      },
    ),
  );
  for (const [title, revid] of latest) {
    const iso = isoFromTitle(title);
    if (!iso) continue;
    const reg = regs.get(iso) ?? null;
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
    // Tags are chunked (50/call): the admin endpoint caps at 100, and a
    // silent truncation there must never let the registry advance past
    // tags that were never purged.
    let purgedViaEndpoint = false;
    const token = env.ADMIN_TOKEN ?? "";
    if (token) {
      purgedViaEndpoint = true;
      for (const chunkTags of chunks(uniqueTags, 50)) {
        try {
          const r = await selfFetch(env, `${SITE_ORIGIN}/__admin/purge`, {
            method: "POST",
            headers: { "content-type": "application/json", authorization: `Bearer ${token}`, "user-agent": UA },
            body: JSON.stringify({ tags: chunkTags }),
          });
          await drainResponse(r);
          if (!r.ok) {
            purgedViaEndpoint = false;
            console.error(JSON.stringify({ msg: "purge endpoint failed", status: r.status }));
            break;
          }
        } catch (e) {
          purgedViaEndpoint = false;
          console.error(JSON.stringify({ msg: "purge endpoint failed", error: String(e).slice(0, 200) }));
          break;
        }
      }
    }
    let fallbackOk = false;
    if (!purgedViaEndpoint) {
      fallbackOk = true;
      for (const chunkTags of chunks(uniqueTags, 50)) {
        if (!(await purgeTags(ctx, chunkTags))) {
          fallbackOk = false;
          break;
        }
      }
    }
    // Advance the registry only on a purge that actually evicts globally:
    // endpoint success, or the ctx.cache fallback when no token is set
    // (with a token set but the endpoint down, the local-PoP-only fallback
    // must not advance it — the next poll retries the endpoint purge).
    purgedOk = purgedViaEndpoint || (!token && fallbackOk);
  }
  if (!purgedOk) {
    console.error(JSON.stringify({ msg: "purge failed; revid registry not updated, will retry next poll", tags: uniqueTags }));
  }
  // Registry writes are individually guarded: a KV quota/transient failure
  // is recorded as degraded state, not a rejected poll after a successful
  // purge. Revid is also stored as KV metadata so /__admin/status can list
  // the registry without one read per key.
  let kvError: string | null = null;
  if (purgedOk) {
    for (const p of pending) {
      try {
        if (p.revid === null) await env.KV.delete(`rev:${p.iso}`);
        else await env.KV.put(`rev:${p.iso}`, String(p.revid), { metadata: { revid: p.revid } });
      } catch (e) {
        kvError = String(e).slice(0, 200);
        console.error(JSON.stringify({ msg: "registry write failed", iso: p.iso, error: kvError }));
      }
    }
  }
  // meta:lastpoll: record applied changes (throttled to
  // LASTPOLL_CHANGE_THROTTLE_MS so an edit storm cannot burn the KV
  // write quota); on quiet polls refresh it at most every
  // LASTPOLL_HEARTBEAT_MS so status shows cron liveness.
  // Carries `day` (rollover detection), rcOk/rcError/forcedOk and kvError
  // so degraded polls are visible instead of masquerading as healthy.
  let lastPollWriteFailed = false;
  const changeWriteDue = purgedOk && changed > 0 &&
    (!Number.isFinite(lastPollAtMs) || Date.now() - lastPollAtMs >= LASTPOLL_CHANGE_THROTTLE_MS);
  if (changeWriteDue || heartbeatDue || rollover) {
    try {
      await env.KV.put(
        "meta:lastpoll",
        JSON.stringify({
          at: new Date().toISOString(),
          day: todayIso,
          changed: purgedOk ? changed : 0,
          ...(!purgedOk ? { pendingChanged: changed } : {}),
          checked: latest.size,
          rcEvents: rcCount,
          purgedTags: purgedOk ? uniqueTags.length : 0,
          forcedOk: firstPageOk,
          rcOk,
          ...(upstreamError ? { rcError: upstreamError } : {}),
          ...(kvError ? { kvError } : {}),
          ...(rollover ? { rollover: true } : {}),
        }),
      );
    } catch (e) {
      lastPollWriteFailed = true;
      console.error(JSON.stringify({ msg: "lastpoll store failed", error: String(e).slice(0, 200) }));
    }
  }
  // Degraded covers every failure that must not masquerade as healthy:
  // upstream/RC errors, forced-check failure, registry/lastpoll KV
  // failures (read or write, above), and any failed purge of a non-empty
  // tag set (including a rollover-only archive/sitemap purge with no
  // day changes). Computed after the lastpoll write so write failures
  // are included.
  const degraded = upstreamError !== null || !firstPageOk || kvError !== null || registryReadFailed ||
    lastPollReadFailed || lastPollWriteFailed || (!purgedOk && uniqueTags.length > 0);
  // Warm the purged hot pages so the first visitor after an edit hits cache
  // instead of paying the upstream pull. Self-fetch invokes our own fetch
  // handler, whose response the platform stores. The body is streamed to
  // discard (no full HTML decode in the cron). Note the cron executes in
  // a single PoP, so this warms only that PoP; the tag purge is global,
  // other PoPs re-fill on their first post-edit visitor.
  for (const iso of purgedOk ? warmIsos.slice(0, 2) : []) {
    try {
      const r = await selfFetch(env, `${SITE_ORIGIN}/${slugForIso(iso)}`, { headers: { "user-agent": UA } });
      await drainResponse(r);
      // 404 is the handler's designed not-found for an empty-shell day
      // (page created, no news yet): the warm simply has nothing to cache
      // yet. Warning here turns every empty-shell edit into a Workers
      // Observability issue, so only warn on real warm failures.
      if (!r.ok && r.status !== 404) console.warn(JSON.stringify({ msg: "warm failed", iso, status: r.status }));
    } catch (e) {
      console.error(JSON.stringify({ msg: "warm failed", iso, error: String(e).slice(0, 200) }));
    }
  }
  return {
    kind: "poll",
    rcEvents: rcCount,
    checked: latest.size,
    changed: purgedOk ? changed : 0,
    purgedTags: purgedOk ? uniqueTags.length : 0,
    warmed: purgedOk ? Math.min(warmIsos.length, 2) : 0,
    forcedOk: firstPageOk,
    rcOk,
    rcError: upstreamError,
    rollover,
    degraded,
  };
}
