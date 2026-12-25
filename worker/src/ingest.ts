// Upstream access + cache invalidation.
//
// Serving is pull-based (see index.ts): Wikipedia is fetched only on cache
// miss/revalidation. This module's cron job exists solely to invalidate
// Workers Caching entries when Wikipedia edits land, detected via the
// RecentChanges feed. KV holds only a tiny revid registry (rev:<iso>),
// written by the poller when a revid actually changes.

import { filterDayChanges, type RcEvent } from "./render.js";
import { isoForDate, isoFromTitle, titleForDate } from "./dates.js";
import type { Env } from "./env.js";

const API = "https://en.wikipedia.org/w/api.php";
const UA = "wikinews-worker/2.0 (https://github.com/fordred/wikinews; ford.red@gmail.com)";

interface WikiPage {
  title: string;
  missing?: boolean;
  revisions?: { revid: number; timestamp?: string; slots?: { main: { content: string } } }[];
}
interface WikiResp {
  query?: { pages?: WikiPage[]; recentchanges?: RcEvent[] };
}

async function apiJson(params: string): Promise<WikiResp> {
  const resp = await fetch(`${API}?${params}&format=json&formatversion=2&maxlag=5`, {
    headers: { "User-Agent": UA, "Accept-Encoding": "gzip" },
  });
  if (!resp.ok) throw new Error(`Wikipedia API ${resp.status} for ${params.slice(0, 60)}`);
  return (await resp.json()) as WikiResp;
}

/** Latest revid for one day title, or null if the page does not exist. */
export async function revidOnly(title: string): Promise<number | null> {
  const data = await apiJson(
    `action=query&prop=revisions&rvslots=main&rvprop=ids&titles=${encodeURIComponent(title)}`,
  );
  const page = data.query?.pages?.[0];
  return page?.revisions?.[0]?.revid ?? null;
}

/** Full wikitext + revid for one day title, or null if it does not exist. */
export async function fetchContent(
  title: string,
): Promise<{ revid: number; wikitext: string } | null> {
  const data = await apiJson(
    `action=query&prop=revisions&rvslots=main&rvprop=content%7Cids%7Ctimestamp&titles=${encodeURIComponent(title)}`,
  );
  const rev = data.query?.pages?.[0]?.revisions?.[0];
  const wikitext = rev?.slots?.main?.content;
  if (!rev || wikitext === undefined) return null;
  return { revid: rev.revid, wikitext };
}

export function textLength(html: string): number {
  return html.replace(/<[^>]+>/g, "").replace(/&[a-z]+;/g, " ").trim().length;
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

export async function purgeTags(ctx: ExecutionContext, tags: string[]): Promise<void> {
  try {
    await (ctx as CacheCtx).cache?.purge({ tags });
  } catch (e) {
    console.error("cache purge failed", tags, String(e).slice(0, 200));
  }
}

async function getRegistryRev(env: Env, iso: string): Promise<number | null> {
  try {
    const v = await env.KV.get(`rev:${iso}`);
    return v ? Number(v) : null;
  } catch {
    return null;
  }
}

/** Every-minute poll: detect Wikipedia edits, invalidate affected cache tags. */
export async function pollInvalidator(env: Env, ctx: ExecutionContext): Promise<Record<string, unknown>> {
  const now = new Date();
  const yesterdayIso = isoForDate(new Date(now.getTime() - 86_400_000));
  const latest = new Map<string, number | null>();
  const force = [titleForDate(now), titleForDate(new Date(now.getTime() - 86_400_000))];
  for (const [t, r] of await latestRevids(force)) latest.set(t, r);

  let rcCount = 0;
  try {
    const rcstart = new Date(now.getTime() - 10 * 60_000).toISOString().replace(/\.\d+Z$/, "Z");
    const rc = await apiJson(
      `action=query&list=recentchanges&rcnamespace=100&rcstart=${encodeURIComponent(rcstart)}&rcdir=newer&rclimit=500&rcprop=title%7Ctimestamp%7Cids%7Ctype`,
    );
    const events = rc.query?.recentchanges ?? [];
    rcCount = events.length;
    for (const [title, e] of filterDayChanges(events)) {
      if (e.type === "delete") latest.set(title, null);
      else if (!latest.has(title) || (e.revid ?? 0) > (latest.get(title) ?? 0)) latest.set(title, e.revid ?? null);
    }
  } catch (e) {
    console.error("poll: recentchanges failed", String(e).slice(0, 200));
  }

  const tags: string[] = [];
  let changed = 0;
  for (const [title, revid] of latest) {
    const iso = isoFromTitle(title);
    if (!iso) continue;
    const reg = await getRegistryRev(env, iso);
    if (revid === null) {
      if (reg !== null) {
        await env.KV.delete(`rev:${iso}`);
        tags.push(`day-${iso}`);
        changed++;
      }
      continue;
    }
    if (reg !== revid) {
      await env.KV.put(`rev:${iso}`, String(revid));
      tags.push(`day-${iso}`);
      if (iso >= yesterdayIso) tags.push("current");
      if (iso === isoForDate(now)) tags.push("archive");
      changed++;
    }
  }
  const uniqueTags = [...new Set(tags)];
  if (uniqueTags.length) await purgeTags(ctx, uniqueTags);
  return { kind: "poll", rcEvents: rcCount, checked: latest.size, changed, purgedTags: uniqueTags.length };
}
