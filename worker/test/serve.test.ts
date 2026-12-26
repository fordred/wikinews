import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";

import worker, { cacheControlFor, cdnCacheControlFor } from "../src/index.js";
import { pollInvalidator, revidOnly, textLength } from "../src/ingest.js";
import {
  allDayIsos, dateFromIso, humanDate, isoForDate, slugForIso, titleForIso,
} from "../src/dates.js";

type PageSpec = { revid: number; content: string } | null;

const wt = (extra = "") =>
  `'''Armed conflicts and attacks'''\n* [[Example|Example link]] ${extra} some sufficiently long news text here.\n`;

class FakeKV {
  map = new Map<string, string>();
  meta = new Map<string, unknown>();
  puts = 0;
  async get(k: string) {
    return this.map.get(k) ?? null;
  }
  async put(k: string, v: string, opts?: { metadata?: unknown }) {
    this.puts++;
    this.map.set(k, v);
    if (opts?.metadata !== undefined) this.meta.set(k, opts.metadata);
  }
  async delete(k: string) {
    this.map.delete(k);
    this.meta.delete(k);
  }
  async list(opts: { prefix?: string; cursor?: string } = {}) {
    const prefix = opts.prefix ?? "";
    return {
      keys: [...this.map.keys()]
        .filter((k) => k.startsWith(prefix))
        .map((name) => ({ name, metadata: this.meta.get(name) ?? null })),
      list_complete: true,
      cursor: undefined as string | undefined,
    };
  }
}

function fakeCtx() {
  const purges: string[][] = [];
  const calls: unknown[] = [];
  const ctx = {
    waitUntil() {},
    cache: {
      purge: async (arg: { tags: string[] } | { pathPrefixes: string[] }) => {
        calls.push(arg);
        if ("tags" in arg) purges.push([...arg.tags]);
        return { success: true, errors: [] };
      },
    },
  };
  return { ctx: ctx as never, purges, calls };
}

const todayIso = isoForDate(new Date());
const yesterdayIso = isoForDate(new Date(Date.now() - 86_400_000));
const todayTitle = titleForIso(todayIso);
const yesterdayTitle = titleForIso(yesterdayIso);

let pages: Record<string, PageSpec> = {};
let rcEvents: unknown[] = [];
let rcPage2: unknown[] | null = null;
let rcAlwaysContinue = false;
let fetchUrls: string[] = [];
const realFetch = globalThis.fetch;

function installFetchStub() {
  globalThis.fetch = (async (input: unknown, init?: { method?: string }) => {
    const url = String(input);
    fetchUrls.push(`${init?.method ?? "GET"} ${url}`);
    if (url.includes("wikinews.ford-red.workers.dev")) return new Response("warm-ok");
    const u = new URL(url);
    const p = u.searchParams;
    const titles = (p.get("titles") ?? "").split("|").filter(Boolean);
    const rvprop = p.get("rvprop") ?? "";
    const isContent = rvprop.includes("content");
    const pageObjs = titles.map((t) => {
      const pg = pages[t];
      if (!pg) return { title: t, missing: true };
      if (isContent) {
        return { title: t, revisions: [{ revid: pg.revid, timestamp: "2026-01-01T00:00:00Z", slots: { main: { content: pg.content } } }] };
      }
      const rev: { revid: number; size?: number } = { revid: pg.revid };
      if (rvprop.includes("size")) rev.size = pg.content.length;
      return { title: t, revisions: [rev] };
    });
    if (p.get("list") === "recentchanges") {
      // Merged poll query carries titles + recentchanges in one response.
      const query: Record<string, unknown> = {
        recentchanges: p.has("rccontinue") && rcPage2 ? rcPage2 : rcEvents,
      };
      if (titles.length) query.pages = pageObjs;
      const body: Record<string, unknown> = { query };
      if ((rcPage2 && !p.has("rccontinue")) || rcAlwaysContinue) body.continue = { rccontinue: "TOKEN" };
      return Response.json(body);
    }
    return Response.json({ query: { pages: pageObjs } });
  }) as never;
}

function resetStub() {
  pages = {};
  rcEvents = [];
  rcPage2 = null;
  rcAlwaysContinue = false;
  fetchUrls = [];
}

const env = () => ({ KV: new FakeKV() }) as never;

test("textLength estimates text content length", () => {
  assert.equal(textLength("<p>hello</p>"), 5);
  assert.equal(textLength("a<b>c"), 2);
  assert.equal(textLength("<p></p>"), 0);
});

test("serve paths, pollinator, admin purge, service worker", async (t) => {
  installFetchStub();
  try {
    await t.test("miss performs a single content fetch (no revid-only call)", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("alpha") } };
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`),
        env(), ctx,
      );
      assert.equal(res.status, 200);
      assert.equal(fetchUrls.length, 1);
      assert.ok(new URL(fetchUrls[0].split(" ").slice(1).join(" ")).searchParams.get("rvprop")?.includes("content"));
      const body = await res.text();
      assert.match(body, /<main>/);
      assert.match(body, new RegExp(`<h1 class="dt"><time datetime="${yesterdayIso}">${humanDate(yesterdayIso)}</time></h1>`));
      assert.match(body, /<time datetime="\d{4}-\d{2}-\d{2}T00:00">Updated 00:00 UTC<\/time> · Source:/);
      assert.match(body, /Source: <a href="https:\/\/en\.wikipedia\.org\/wiki\/Portal:Current_events\//);
      assert.match(body, /navigator\.serviceWorker&&navigator\.serviceWorker\.register\(window\.trustedTypes\?trustedTypes\.createPolicy\("default",\{createScriptURL:/);
      assert.match(body, /\.createScriptURL\("\/sw\.js"\)/);
      assert.equal(res.headers.get("cache-tag"), `wikinews,day-${yesterdayIso}`);
      const csp = res.headers.get("content-security-policy") ?? "";
      assert.match(csp, /default-src 'none'/);
      assert.match(csp, /worker-src 'self'/);
      assert.match(csp, /script-src 'sha256-/);
      assert.doesNotMatch(csp, /script-src 'unsafe-inline'/);
      // The hash must be exactly sha256 of the inline registration body:
      // a stale hash silently blocks SW registration in real browsers.
      const scriptBody = body.match(/<script>([\s\S]*?)<\/script>/)?.[1] ?? "";
      const scriptHash = createHash("sha256").update(scriptBody).digest("base64");
      assert.ok(csp.includes(`script-src 'sha256-${scriptHash}'`), "CSP script hash must equal sha256 of the inline SW registration body");
      // The speculation-rules JSON varies per page; its sha256 must be
      // injected into this response's script-src or Chrome blocks the
      // rules (console error, no speculation). img-src data: lets the
      // data-URI favicon load under default-src 'none'.
      const specBody = body.match(/<script type="speculationrules">([\s\S]*?)<\/script>/)?.[1] ?? "";
      assert.ok(specBody, "day page carries speculation rules");
      const specHash = createHash("sha256").update(specBody).digest("base64");
      assert.ok(csp.includes(`'sha256-${specHash}'`), "CSP must carry sha256 of this page's speculation-rules JSON");
      assert.match(csp, /img-src data:/);
      // connect-src 'self' lets Lighthouse's in-page robots.txt fetch run
      // (otherwise the SEO robots-txt audit fails on a valid file).
      assert.match(csp, /connect-src 'self'/);
      assert.doesNotMatch(csp, /style-src 'unsafe-inline'/);
      // Style hashes must equal sha256 of each inline <style> body: day and
      // archive pages share CSS+NAV_CSS, NOT_FOUND has its own subset. A
      // stale hash silently drops all styling in real browsers.
      for (const styleMatch of body.matchAll(/<style>([\s\S]*?)<\/style>/g)) {
        const styleHash = createHash("sha256").update(styleMatch[1]).digest("base64");
        assert.ok(csp.includes(`'sha256-${styleHash}'`), "CSP style hash must equal sha256 of the day-page inline style body");
      }
      const nfRes = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/favicon.ico"), env(), ctx);
      assert.equal(nfRes.status, 404);
      const nfBody = await nfRes.text();
      const nfStyle = nfBody.match(/<style>([\s\S]*?)<\/style>/)?.[1] ?? "";
      const nfHash = createHash("sha256").update(nfStyle).digest("base64");
      assert.ok((nfRes.headers.get("content-security-policy") ?? "").includes(`'sha256-${nfHash}'`), "CSP must carry the NOT_FOUND style hash");
      assert.match(nfBody, /<link rel="icon" href="data:image\/svg\+xml,/);
      assert.match(res.headers.get("permissions-policy") ?? "", /camera=\(\)/);
      assert.match(res.headers.get("permissions-policy") ?? "", /browsing-topics=\(\)/);
      assert.match(res.headers.get("permissions-policy") ?? "", /usb=\(\)/);
      assert.match(csp, /require-trusted-types-for 'script'/);
      assert.match(res.headers.get("strict-transport-security") ?? "", /max-age=31536000/);
      assert.equal(res.headers.get("cross-origin-opener-policy"), "same-origin");
      assert.match(body, /<meta name="description" content="News for /);
      assert.match(body, /<link rel="canonical" href="https:\/\/wikinews\.ford-red\.workers\.dev\/\d{6}">/);
      assert.match(body, /<meta property="og:title" content="Wikipedia news — /);
      assert.match(body, /<meta property="og:url" content="https:\/\/wikinews\.ford-red\.workers\.dev\/\d{6}">/);
      assert.match(body, /<meta name="color-scheme" content="light dark">/);
      assert.match(body, /<meta name="theme-color" media="\(prefers-color-scheme:light\)" content="#ffffff">/);
      assert.match(body, /<meta name="theme-color" media="\(prefers-color-scheme:dark\)" content="#111111">/);
      assert.match(body, /@media\(prefers-reduced-motion:no-preference\)\{@view-transition\{navigation:auto\}\}/);
      // Disabled nav placeholder text: opacity .45 computed to 3.4:1/4.0:1
      // contrast (light/dark); .6 clears WCAG AA 4.5:1 in both schemes.
      assert.match(body, /\.dis\{opacity:\.6\}/);
      assert.match(body, /<a href="\/archive">Archive<\/a>/);
      assert.match(body, /<link rel="icon" href="data:image\/svg\+xml,/);
      assert.match(body, new RegExp(`<title>Wikipedia news — ${humanDate(yesterdayIso)}</title>`));
      assert.match(body, /:root\{color-scheme:light dark\}/);
      assert.match(body, /a:focus-visible\{outline:2px solid currentColor;outline-offset:2px\}/);
      assert.match(body, /font:1rem\/1\.45/);
      assert.match(body, /min-block-size:44px/);
      assert.ok(!body.includes("aria-disabled="));
      assert.match(body, /<meta property="og:description" content="News for /);
      assert.match(body, /<meta name="twitter:card" content="summary">/);
      assert.match(res.headers.get("etag") ?? "", /^"\d+-\d{4}-\d{2}-\d{2}-r[0-9a-f]+"$/);
      // Derived render version: the SW cache name and the day-page ETag
      // suffix are the same value, so both bust together on output changes.
      const swRes = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/sw.js"), env(), ctx);
      const version = (await swRes.text()).match(/wikinews-v([0-9a-f]+)/)?.[1];
      assert.ok(version);
      assert.equal(res.headers.get("etag"), `"200-${todayIso}-r${version}"`);
    });

    await t.test("speculation rules prefetch nav targets and prerender only pre-today targets", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("spec") } };
      const { ctx } = fakeCtx();
      const parseRules = (html: string) =>
        JSON.parse(html.match(/<script type="speculationrules">([\s\S]*?)<\/script>/)?.[1] ?? "{}");
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`), env(), ctx,
      );
      assert.equal(res.status, 200);
      const rules = parseRules(await res.text());
      const prevIso = isoForDate(new Date(dateFromIso(yesterdayIso).getTime() - 86_400_000));
      assert.deepEqual(rules.prefetch[0].urls, [`/${slugForIso(prevIso)}`, `/${slugForIso(todayIso)}`]);
      // Today's page is never prerendered (stale-snapshot freshness risk);
      // it is only prefetched.
      assert.deepEqual(rules.prerender[0].urls, [`/${slugForIso(prevIso)}`]);
      assert.equal(rules.prefetch[0].eagerness, "moderate");
      assert.equal(rules.prerender[0].eagerness, "moderate");
      assert.ok(!JSON.stringify(rules).includes("wikipedia.org"), "external story links are never speculated");

      pages = { [todayTitle]: { revid: 201, content: wt("spec2") } };
      const homeRes = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/"), env(), ctx);
      const homeRules = parseRules(await homeRes.text());
      assert.deepEqual(homeRules.prefetch[0].urls, [`/${slugForIso(yesterdayIso)}`]);
      assert.deepEqual(homeRules.prerender[0].urls, [`/${slugForIso(yesterdayIso)}`]);
    });

    await t.test("admin routes are rate-limited by client IP before auth", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const keys: string[] = [];
      const makeEnv = (success: boolean) => ({
        KV: new FakeKV(),
        ADMIN_TOKEN: "secret",
        ADMIN_LIMITER: {
          limit: async ({ key }: { key: string }) => {
            keys.push(key);
            return { success };
          },
        },
      }) as never;
      const req = () => new Request("https://wikinews.ford-red.workers.dev/__admin/status", {
        headers: { authorization: "Bearer secret", "cf-connecting-ip": "203.0.113.9" },
      });
      const limited = await worker.fetch(req(), makeEnv(false), ctx);
      assert.equal(limited.status, 429);
      assert.equal(limited.headers.get("retry-after"), "60");
      assert.deepEqual(keys, ["203.0.113.9"]);
      const allowed = await worker.fetch(req(), makeEnv(true), ctx);
      assert.equal(allowed.status, 200);
    });

    await t.test("query strings canonical-redirect without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}?x=1`), env(), ctx,
      );
      assert.equal(res.status, 301);
      assert.equal(res.headers.get("location"), `/${slugForIso(yesterdayIso)}`);
      assert.equal(fetchUrls.length, 0);

      // Scheme-relative open-redirect attempt: leading slashes collapse.
      const evil = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev//evil.example/?x=1"), env(), ctx,
      );
      assert.equal(evil.status, 301);
      assert.equal(evil.headers.get("location"), "/evil.example/");
    });

    await t.test("day URL aliases redirect to the canonical slug", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("alpha") } };
      const { ctx } = fakeCtx();
      for (const alias of [`/${yesterdayIso}`, `/${slugForIso(yesterdayIso)}.html`, `/${yesterdayIso}.html`]) {
        const res = await worker.fetch(new Request(`https://wikinews.ford-red.workers.dev${alias}`), env(), ctx);
        assert.equal(res.status, 301, alias);
        assert.equal(res.headers.get("location"), `/${slugForIso(yesterdayIso)}`, alias);
      }
      assert.equal(fetchUrls.length, 0);
      const canonicalRes = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`), env(), ctx,
      );
      assert.equal(canonicalRes.status, 200);
      const post = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${yesterdayIso}`, { method: "POST" }), env(), ctx,
      );
      assert.equal(post.status, 405);
    });

    await t.test("canonical origin is pinned regardless of request host", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("alpha") } };
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request(`http://127.0.0.1:8787/${slugForIso(yesterdayIso)}`), env(), ctx,
      );
      assert.equal(res.status, 200);
      const body = await res.text();
      assert.match(body, /<link rel="canonical" href="https:\/\/wikinews\.ford-red\.workers\.dev\/\d{6}">/);
      assert.doesNotMatch(body, /127\.0\.0\.1/);
    });

    await t.test("conditional request uses revid-only check and returns 304", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("alpha") } };
      const { ctx } = fakeCtx();
      const first = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`), env(), ctx,
      );
      const etag = first.headers.get("etag") ?? "";
      assert.match(etag, /^"200-\d{4}-\d{2}-\d{2}-r[0-9a-f]+"$/);
      fetchUrls = [];
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`, {
          headers: { "If-None-Match": etag },
        }),
        env(), ctx,
      );
      assert.equal(res.status, 304);
      assert.equal(fetchUrls.length, 1);
      const rvprop = new URL(fetchUrls[0].split(" ").slice(1).join(" ")).searchParams.get("rvprop") ?? "";
      assert.ok(!rvprop.includes("content"), `unexpected content fetch: ${rvprop}`);
    });

    await t.test("HEAD matches GET on empty-shell and real pages", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 300, content: "{{Current events|top=no}}" },
        [yesterdayTitle]: { revid: 200, content: wt("alpha") },
      };
      const { ctx } = fakeCtx();
      const day = (iso: string) => `https://wikinews.ford-red.workers.dev/${slugForIso(iso)}`;

      // Real page (yesterday): capture the issued ETag.
      const getReal = await worker.fetch(new Request(day(yesterdayIso)), env(), ctx);
      assert.equal(getReal.status, 200);
      const realEtag = getReal.headers.get("etag") ?? "";
      assert.match(realEtag, /^"200-\d{4}-\d{2}-\d{2}-r[0-9a-f]+"$/);
      const versionSuffix = realEtag.slice('"200-'.length);

      // HEAD on the real page: same ETag, no body. The small fixture is in
      // the ambiguous size band, so HEAD does ids|size then the content
      // path (emptiness guard needs content). Large pages skip content
      // entirely — covered by the dedicated subtest below.
      fetchUrls = [];
      const headReal = await worker.fetch(new Request(day(yesterdayIso), { method: "HEAD" }), env(), ctx);
      assert.equal(headReal.status, 200);
      assert.equal(headReal.headers.get("etag"), realEtag);
      assert.equal(await headReal.text(), "");
      const headRvprops = fetchUrls.map(
        (u) => new URL(u.split(" ").slice(1).join(" ")).searchParams.get("rvprop") ?? "",
      );
      assert.ok(headRvprops.some((r) => r.includes("size")), `HEAD skipped size check: ${headRvprops}`);
      assert.ok(headRvprops.some((r) => r.includes("content")), `ambiguous HEAD skipped content: ${headRvprops}`);

      // HEAD + matching If-None-Match on the real page: 304.
      const head304 = await worker.fetch(
        new Request(day(yesterdayIso), { method: "HEAD", headers: { "If-None-Match": realEtag } }), env(), ctx,
      );
      assert.equal(head304.status, 304);

      // Empty-shell today (page exists, no news yet): GET and HEAD both
      // 404 — HEAD must not answer 200/304 from the revid alone, even
      // when presented with the ETag the revid would have produced.
      const getEmpty = await worker.fetch(new Request(day(todayIso)), env(), ctx);
      assert.equal(getEmpty.status, 404);
      const headEmpty = await worker.fetch(new Request(day(todayIso), { method: "HEAD" }), env(), ctx);
      assert.equal(headEmpty.status, 404);
      assert.equal(await headEmpty.text(), "");
      const headEmptyInm = await worker.fetch(
        new Request(day(todayIso), { method: "HEAD", headers: { "If-None-Match": `"300-${versionSuffix}` } }),
        env(), ctx,
      );
      assert.equal(headEmptyInm.status, 404);

      // Homepage HEAD falls back to yesterday exactly like GET.
      const headHome = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/", { method: "HEAD" }), env(), ctx,
      );
      assert.equal(headHome.status, 200);
      assert.equal(headHome.headers.get("etag"), realEtag);
      assert.equal(await headHome.text(), "");
    });

    await t.test("pre-archive dates 404 bare without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/19990101"), env(), ctx);
      assert.equal(res.status, 404);
      const body = await res.text();
      assert.match(body, /<h1>Not found<\/h1>/);
      assert.match(body, /<p>No news for that date\.<\/p>/);
      assert.doesNotMatch(body, /<h1 class="dt">/);
      assert.match(body, /navigator\.serviceWorker&&navigator\.serviceWorker\.register\(/);
      assert.equal(fetchUrls.length, 0);
    });

    await t.test("future dates render no-news shell without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const afterTomorrowIso = isoForDate(new Date(dateFromIso(todayIso).getTime() + 2 * 86_400_000));
      for (const iso of [afterTomorrowIso, "2099-01-01"]) {
        const res = await worker.fetch(
          new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(iso)}`), env(), ctx,
        );
        assert.equal(res.status, 404, iso);
        assert.equal(res.headers.get("cache-tag"), `wikinews,day-${iso}`);
        const body = await res.text();
        const prevIso = isoForDate(new Date(dateFromIso(iso).getTime() - 86_400_000));
        assert.match(body, new RegExp(`<h1 class="dt"><time datetime="${iso}">${humanDate(iso)}</time></h1>`), iso);
        assert.match(body, new RegExp(`<a href="/${slugForIso(prevIso)}">← Yesterday</a>`), iso);
        assert.match(body, /<span class="dis">Tomorrow →<\/span>/);
        assert.match(body, /<p>No news for this date\.<\/p>/);
        assert.doesNotMatch(body, /<h1>Not found<\/h1>/);
      }

      // HEAD gets headers only.
      const head = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(afterTomorrowIso)}`, { method: "HEAD" }), env(), ctx,
      );
      assert.equal(head.status, 404);
      assert.equal(await head.text(), "");
      assert.equal(fetchUrls.length, 0);
    });

    await t.test("If-None-Match * does not 304 a missing day; its exact etag does", async () => {
      resetStub();
      pages = {};
      const { ctx } = fakeCtx();
      const dayUrl = `https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`;
      const star = await worker.fetch(
        new Request(dayUrl, { headers: { "if-none-match": "*" } }), env(), ctx,
      );
      assert.equal(star.status, 404);
      assert.match(await star.text(), /No news for this date/);
      const first = await worker.fetch(new Request(dayUrl), env(), ctx);
      assert.equal(first.status, 404);
      const etag = first.headers.get("etag") ?? "";
      assert.ok(etag);
      const cond = await worker.fetch(
        new Request(dayUrl, { headers: { "if-none-match": etag } }), env(), ctx,
      );
      assert.equal(cond.status, 304);
    });

    await t.test("homepage falls back to yesterday when today is missing", async () => {
      resetStub();
      pages = { [todayTitle]: null, [yesterdayTitle]: { revid: 200, content: wt("beta") } };
      const { ctx } = fakeCtx();
      const res = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/"), env(), ctx);
      assert.equal(res.status, 200);
      const body = await res.text();
      assert.match(body, new RegExp(`<h1 class="dt"><time datetime="${yesterdayIso}">${humanDate(yesterdayIso)}</time></h1>`));
      assert.match(body, /<span class="dis">Tomorrow →<\/span>/);
    });

    await t.test("missing dated today renders normal shell page with no-news message (404)", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(todayIso)}`), env(), ctx,
      );
      assert.equal(res.status, 404);
      assert.equal(res.headers.get("cache-tag"), `wikinews,day-${todayIso}`);
      const body = await res.text();
      assert.match(body, new RegExp(`<h1 class="dt"><time datetime="${todayIso}">${humanDate(todayIso)}</time></h1>`));
      assert.match(body, new RegExp(`<a href="/${slugForIso(yesterdayIso)}">← Yesterday</a>`));
      assert.match(body, /<span class="dis">Tomorrow →<\/span>/);
      assert.match(body, /<p>No news for this date\.<\/p>/);
      assert.doesNotMatch(body, /<h1>Not found<\/h1>/);
      assert.match(body, /<meta name="wikinews-revid" content="0">/);
      assert.match(body, /navigator\.serviceWorker&&navigator\.serviceWorker\.register\(/);

      // HEAD gets headers only.
      const head = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(todayIso)}`, { method: "HEAD" }), env(), ctx,
      );
      assert.equal(head.status, 404);
      assert.equal(await head.text(), "");

      // A past missing date keeps both nav links enabled.
      const olderIso = isoForDate(new Date(dateFromIso(todayIso).getTime() - 2 * 86_400_000));
      const older = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(olderIso)}`), env(), ctx,
      );
      assert.equal(older.status, 404);
      const olderBody = await older.text();
      assert.match(olderBody, new RegExp(`<h1 class="dt"><time datetime="${olderIso}">${humanDate(olderIso)}</time></h1>`));
      assert.match(olderBody, new RegExp(`<a href="/${slugForIso(yesterdayIso)}">Tomorrow →</a>`));
    });

    await t.test("homepage with today and yesterday missing shows today's no-news shell (404)", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/"), env(), ctx,
      );
      assert.equal(res.status, 404);
      const body = await res.text();
      assert.match(body, new RegExp(`<h1 class="dt"><time datetime="${todayIso}">${humanDate(todayIso)}</time></h1>`));
      assert.match(body, /<p>No news for this date\.<\/p>/);
      assert.doesNotMatch(body, /<h1>Not found<\/h1>/);
      assert.equal(res.headers.get("cache-tag"), `wikinews,day-${todayIso}`);
    });

    await t.test("oversized wikitext surfaces as 502, not missing-day 404", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: "x".repeat(100_001) } };
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`),
        env(), ctx,
      );
      assert.equal(res.status, 502);
    });

    await t.test("cacheControlFor hot vs historical", () => {
      // Browser header: max-age only (no s-maxage, which would disable
      // stale-while-revalidate/stale-if-error at shared caches).
      assert.equal(cacheControlFor(todayIso, todayIso), "public, max-age=30, stale-while-revalidate=120, stale-if-error=86400");
      assert.equal(cacheControlFor(yesterdayIso, todayIso), "public, max-age=300, stale-while-revalidate=3600, stale-if-error=86400");
      const older = isoForDate(new Date(dateFromIso(todayIso).getTime() - 2 * 86_400_000));
      assert.equal(cacheControlFor(older, todayIso), "public, max-age=300, stale-while-revalidate=86400, stale-if-error=604800");
      // Edge header (Cloudflare-CDN-Cache-Control): former s-maxage values
      // as max-age, same stale windows as the browser header.
      assert.equal(cdnCacheControlFor(todayIso, todayIso), "public, max-age=60, stale-while-revalidate=120, stale-if-error=86400");
      assert.equal(cdnCacheControlFor(yesterdayIso, todayIso), "public, max-age=300, stale-while-revalidate=3600, stale-if-error=86400");
      assert.equal(cdnCacheControlFor(older, todayIso), "public, max-age=3600, stale-while-revalidate=86400, stale-if-error=604800");
      // No s-maxage anywhere stale-serving is expected.
      for (const cc of [cacheControlFor(todayIso, todayIso), cdnCacheControlFor(todayIso, todayIso)]) {
        assert.doesNotMatch(cc, /s-maxage/);
      }
    });

    await t.test("robots and no-news responses carry no s-maxage", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const robots = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/robots.txt"), env(), ctx,
      );
      assert.doesNotMatch(robots.headers.get("cache-control") ?? "", /s-maxage/);
      assert.equal(robots.headers.get("cloudflare-cdn-cache-control"), "public, max-age=86400");
      const futureIso = isoForDate(new Date(dateFromIso(todayIso).getTime() + 2 * 86_400_000));
      const miss = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(futureIso)}`), env(), ctx,
      );
      assert.equal(miss.status, 404);
      assert.doesNotMatch(miss.headers.get("cache-control") ?? "", /s-maxage/);
      assert.equal(miss.headers.get("cloudflare-cdn-cache-control"), "public, max-age=60");
    });

    await t.test("admin purge requires the env token", async () => {
      resetStub();
      const authedEnv = { KV: new FakeKV(), ADMIN_TOKEN: "test-token" } as never;
      const { ctx, purges, calls } = fakeCtx();
      const wrong = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer wrong", "content-type": "application/json" },
          body: JSON.stringify({ days: [yesterdayIso] }),
        }),
        authedEnv, ctx,
      );
      assert.equal(wrong.status, 403);
      assert.equal(purges.length, 0);

      const ok = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: JSON.stringify({ days: [yesterdayIso] }),
        }),
        authedEnv, ctx,
      );
      assert.equal(ok.status, 200);
      assert.deepEqual(purges, [[`day-${yesterdayIso}`]]);

      const byUrl = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: JSON.stringify({ urls: [`/${slugForIso(yesterdayIso)}`] }),
        }),
        authedEnv, ctx,
      );
      assert.equal(byUrl.status, 200);
      assert.deepEqual(calls[calls.length - 1], { pathPrefixes: [`/${slugForIso(yesterdayIso)}`] });

      const noToken = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer test-token" },
        }),
        env(), ctx,
      );
      assert.equal(noToken.status, 404);

      const statusWrong = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status", {
          headers: { authorization: "Bearer wrong" },
        }),
        authedEnv, ctx,
      );
      assert.equal(statusWrong.status, 403);

      // Malformed bodies must not default to a full wikinews purge.
      const purgesBefore = purges.length;
      for (const badBody of ["not-json", JSON.stringify({ tags: "wikinews" }), JSON.stringify({ tags: [] }), JSON.stringify([1, 2])]) {
        const bad = await worker.fetch(
          new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
            method: "POST",
            headers: { authorization: "Bearer test-token", "content-type": "application/json" },
            body: badBody,
          }),
          authedEnv, ctx,
        );
        assert.equal(bad.status, 400, badBody);
      }
      assert.equal(purges.length, purgesBefore);

      // Explicit {} still purges all wikinews-tagged entries (deploy flush).
      const flush = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST",
          headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: "{}",
        }),
        authedEnv, ctx,
      );
      assert.equal(flush.status, 200);
      assert.deepEqual(purges[purges.length - 1], ["wikinews"]);
    });

    await t.test("admin purge reports 502 when cache purge fails", async () => {
      resetStub();
      const authedEnv = { KV: new FakeKV(), ADMIN_TOKEN: "test-token" } as never;
      const failCtx = {
        waitUntil() {},
        cache: { purge: async () => { throw new Error("purge boom"); } },
      } as never;
      const res = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST",
          headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: JSON.stringify({ tags: ["wikinews"] }),
        }),
        authedEnv, failCtx,
      );
      assert.equal(res.status, 502);
    });

    await t.test("admin purge reports 502 when cache purge resolves success:false", async () => {
      resetStub();
      const authedEnv = { KV: new FakeKV(), ADMIN_TOKEN: "test-token" } as never;
      // Workers Cache purge() resolves with success:false (does not throw)
      // when the purge is rejected, e.g. rate-limited. That must surface
      // as 502, for both tag and URL purges — never as a reported success.
      const rejectCtx = {
        waitUntil() {},
        cache: { purge: async () => ({ success: false, errors: [{ code: 10000, message: "rate limited" }] }) },
      } as never;
      for (const body of [{ tags: ["wikinews"] }, { urls: [`/${slugForIso(yesterdayIso)}`] }]) {
        const res = await worker.fetch(
          new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
            method: "POST", headers: { authorization: "Bearer test-token", "content-type": "application/json" },
            body: JSON.stringify(body),
          }),
          authedEnv, rejectCtx,
        );
        assert.equal(res.status, 502, JSON.stringify(body));
      }
    });

    await t.test("pollinator dedupes via registry and purges only changes", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      const kv = new FakeKV();
      const { ctx, purges } = fakeCtx();

      const r1 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r1.changed, 2);
      const tags1 = purges.flat();
      assert.ok(tags1.includes(`day-${todayIso}`));
      assert.ok(tags1.includes(`day-${yesterdayIso}`));
      assert.ok(tags1.includes("current"));
      assert.ok(tags1.includes("archive"));
      assert.equal(kv.map.get(`rev:${todayIso}`), "100");

      const warmCalls = fetchUrls.filter((u) => u.includes("wikinews.ford-red.workers.dev"));
      assert.equal(warmCalls.length, 2);

      const status = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status?full=1", {
          headers: { authorization: "Bearer test-token" },
        }),
        { KV: kv, ADMIN_TOKEN: "test-token" } as never, ctx,
      );
      assert.equal(status.status, 200);
      const statusBody = (await status.json()) as { registry: Record<string, number>; lastPoll: { changed: number } };
      assert.equal(statusBody.registry[todayIso], 100);
      assert.equal(statusBody.registry[yesterdayIso], 200);
      assert.equal(statusBody.lastPoll.changed, 2);
      // First poll is a UTC-day rollover: archive/sitemap purged once.
      assert.ok(tags1.includes("archive"));
      assert.ok(tags1.includes("sitemap"));
      // Poller no longer builds/stores the sitemap (streamed lazily).
      assert.equal(kv.map.has("meta:sitemap"), false);

      const purgesAfter1 = purges.length;
      const r2 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r2.changed, 0);
      assert.equal(purges.length, purgesAfter1);

      pages[yesterdayTitle] = { revid: 201, content: wt("y2") };
      rcEvents = [{ title: yesterdayTitle, type: "edit", revid: 201, timestamp: "2026-01-01T00:00:00Z" }];
      purges.length = 0;
      const r3 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r3.changed, 1);
      const tags3 = purges.flat();
      assert.ok(tags3.includes(`day-${yesterdayIso}`));
      assert.ok(tags3.includes("current"));
      assert.ok(!tags3.includes(`day-${todayIso}`));

      rcEvents = [{ title: todayTitle, type: "delete", revid: 300, timestamp: "2026-01-01T00:00:00Z" }];
      const r4 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r4.changed, 1);
      assert.equal(kv.map.has(`rev:${todayIso}`), false);

      // With ADMIN_TOKEN set, purge goes via the fetch-context endpoint
      // (self-fetch), not the direct ctx.cache.purge fallback.
      pages[todayTitle] = { revid: 301, content: wt("t2") };
      rcEvents = [{ title: todayTitle, type: "edit", revid: 301, timestamp: "2026-01-01T00:00:00Z" }];
      purges.length = 0;
      fetchUrls = [];
      const r5 = await pollInvalidator({ KV: kv, ADMIN_TOKEN: "test-token" } as never, ctx);
      assert.equal(r5.changed, 1);
      assert.equal(purges.length, 0);
      assert.ok(fetchUrls.some((u) => u.startsWith("POST https://wikinews.ford-red.workers.dev/__admin/purge")));

      // With a SELF service binding, purge + warm go through it, never via
      // same-zone global fetch() (which live never invokes the handler).
      pages[yesterdayTitle] = { revid: 202, content: wt("y3") };
      rcEvents = [{ title: yesterdayTitle, type: "edit", revid: 202, timestamp: "2026-01-01T00:00:00Z" }];
      purges.length = 0;
      fetchUrls = [];
      const selfCalls: { url: string; method: string; auth: string | null }[] = [];
      const SELF = {
        fetch: async (input: string, init?: RequestInit) => {
          selfCalls.push({
            url: String(input),
            method: init?.method ?? "GET",
            auth: new Headers(init?.headers).get("authorization"),
          });
          return new Response("{}", { status: 200 });
        },
      };
      const r6 = await pollInvalidator({ KV: kv, ADMIN_TOKEN: "test-token", SELF } as never, ctx);
      assert.equal(r6.changed, 1);
      assert.equal(purges.length, 0);
      assert.ok(selfCalls.some((c) => c.url === "https://wikinews.ford-red.workers.dev/__admin/purge" && c.method === "POST" && c.auth === "Bearer test-token"));
      assert.ok(selfCalls.some((c) => c.method === "GET" && c.url.includes(slugForIso(yesterdayIso))));
      assert.ok(!fetchUrls.some((u) => u.includes("__admin/purge")));

      // Warm 404 is the empty-shell designed not-found: no warn (it would
      // become a Workers Observability issue). Other statuses still warn.
      rcEvents = [];
      pages = {
        [todayTitle]: { revid: 700, content: wt("warm404") },
        [yesterdayTitle]: { revid: 201, content: wt("y3") },
      };
      const warmKv = new FakeKV();
      warmKv.map.set(`rev:${yesterdayIso}`, "201");
      let warmStatus = 404;
      const warmSELF = {
        fetch: async () => new Response("warm", { status: warmStatus }),
      };
      const warmWarns: string[] = [];
      const origWarn = console.warn;
      console.warn = (...args: unknown[]) => { warmWarns.push(args.map(String).join(" ")); };
      try {
        const w1 = await pollInvalidator({ KV: warmKv, SELF: warmSELF } as never, ctx);
        assert.equal(w1.changed, 1);
        assert.equal(w1.warmed, 1);
        assert.deepEqual(warmWarns, []);

        pages[todayTitle] = { revid: 701, content: wt("warm500") };
        warmStatus = 500;
        const w2 = await pollInvalidator({ KV: warmKv, SELF: warmSELF } as never, ctx);
        assert.equal(w2.changed, 1);
        assert.deepEqual(warmWarns, [JSON.stringify({ msg: "warm failed", iso: todayIso, status: 500 })]);
      } finally {
        console.warn = origWarn;
      }
      // Restore the shared stub state the following block expects.
      pages[yesterdayTitle] = { revid: 202, content: wt("y3") };
      rcEvents = [{ title: yesterdayTitle, type: "edit", revid: 202, timestamp: "2026-01-01T00:00:00Z" }];

      // A today-only change must not purge archive/sitemap (rollover only)
      // and must not write any sitemap KV copy. KV puts = rev only:
      // the lastpoll change-write is throttled to 5 min and the previous
      // poll in this test just wrote it.
      pages[todayTitle] = { revid: 1000, content: wt("t3") };
      rcEvents = [{ title: todayTitle, type: "edit", revid: 1000, timestamp: "2026-01-01T00:00:00Z" }];
      const putsBefore = kv.puts;
      purges.length = 0;
      const r7 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r7.changed, 1);
      assert.ok(!purges.flat().includes("sitemap"));
      assert.ok(!purges.flat().includes("archive"));
      assert.equal(kv.map.has("meta:sitemap"), false);
      assert.equal(kv.puts - putsBefore, 1);

      // Sitemap is generated lazily (streamed) by its route, not the poller.
      const smRes = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/sitemap.xml"), { KV: kv } as never, ctx,
      );
      assert.ok((await smRes.text()).includes(`/${slugForIso(todayIso)}`));
      assert.equal(kv.map.has("meta:sitemap"), false);
    });

    await t.test("pollinator retries purge when cache purge fails (registry not advanced)", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("retry") } };
      const kv = new FakeKV();
      kv.map.set(`rev:${yesterdayIso}`, "199");
      const failCtx = {
        waitUntil() {},
        cache: { purge: async () => { throw new Error("purge boom"); } },
      } as never;
      const r1 = await pollInvalidator({ KV: kv } as never, failCtx);
      // Detected but not applied: PollResult.changed reports applied only.
      assert.equal(r1.changed, 0);
      assert.equal(r1.purgedTags, 0);
      assert.equal(r1.warmed, 0);
      assert.equal(kv.map.get(`rev:${yesterdayIso}`), "199");

      const { ctx, purges } = fakeCtx();
      const r2 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r2.changed, 1);
      assert.equal(kv.map.get(`rev:${yesterdayIso}`), "200");
      assert.ok(purges.flat().includes(`day-${yesterdayIso}`));

      const r3 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r3.changed, 0);
    });

    await t.test("pollinator does not advance registry when purge resolves success:false", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("retry2") } };
      const kv = new FakeKV();
      kv.map.set(`rev:${yesterdayIso}`, "199");
      const rejectCtx = {
        waitUntil() {},
        cache: { purge: async () => ({ success: false, errors: [{ code: 10000, message: "rate limited" }] }) },
      } as never;
      const r1 = await pollInvalidator({ KV: kv } as never, rejectCtx);
      assert.equal(r1.changed, 0);
      assert.equal(r1.purgedTags, 0);
      assert.equal(kv.map.get(`rev:${yesterdayIso}`), "199");

      const { ctx } = fakeCtx();
      const r2 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r2.changed, 1);
      assert.equal(kv.map.get(`rev:${yesterdayIso}`), "200");
    });

    await t.test("failed purge does not advance the revid registry; next poll retries", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      const kv = new FakeKV();
      const { ctx, purges } = fakeCtx();
      let purgeStatus = 500;
      const purgeBodies: string[] = [];
      const SELF = {
        fetch: async (input: string, init?: RequestInit) => {
          if (String(input).includes("/__admin/purge")) {
            purgeBodies.push(String(init?.body ?? ""));
            return new Response("no", { status: purgeStatus });
          }
          return new Response("warm-ok");
        },
      };
      const pollEnv = { KV: kv, ADMIN_TOKEN: "test-token", SELF } as never;
      const r1 = await pollInvalidator(pollEnv, ctx);
      assert.equal(r1.changed, 0);
      assert.equal(r1.purgedTags, 0);
      assert.equal(kv.map.has(`rev:${todayIso}`), false);
      assert.equal(kv.map.has(`rev:${yesterdayIso}`), false);
      // ctx.cache fallback was attempted, but with a token set the
      // local-only fallback must not advance the registry.
      assert.equal(purges.length, 1);
      purgeStatus = 200;
      const r2 = await pollInvalidator(pollEnv, ctx);
      assert.equal(r2.changed, 2);
      assert.equal(kv.map.get(`rev:${todayIso}`), "100");
      assert.equal(kv.map.get(`rev:${yesterdayIso}`), "200");
      assert.equal(purges.length, 1);
      assert.ok(purgeBodies.some((b) => b.includes(`day-${todayIso}`)));
    });

    await t.test("recentchanges second page contributes historical day edits", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      rcEvents = [{ title: yesterdayTitle, type: "edit", revid: 201, timestamp: "2026-01-01T00:00:00Z" }];
      rcPage2 = [{ title: "Portal:Current events/2025 January 15", type: "edit", revid: 555, timestamp: "2026-01-01T00:00:00Z" }];
      const kv = new FakeKV();
      const { ctx, purges } = fakeCtx();
      const r = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r.rcEvents, 2);
      assert.equal(r.changed, 3);
      assert.equal(kv.map.get("rev:2025-01-15"), "555");
      assert.ok(purges.flat().includes("day-2025-01-15"));
    });

    await t.test("quiet poll refreshes a stale meta:lastpoll heartbeat, leaves a fresh one", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      const kv = new FakeKV();
      await kv.put(`rev:${todayIso}`, "100");
      await kv.put(`rev:${yesterdayIso}`, "200");
      await kv.put("meta:lastpoll", JSON.stringify({ at: new Date(Date.now() - 2 * 3_600_000).toISOString(), changed: 7, day: todayIso }));
      const { ctx, purges } = fakeCtx();
      const putsBefore = kv.puts;
      const r1 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r1.changed, 0);
      assert.equal(kv.puts, putsBefore + 1);
      const lp = JSON.parse(kv.map.get("meta:lastpoll") ?? "{}") as { changed: number; at: string };
      assert.equal(lp.changed, 0);
      assert.ok(Date.now() - Date.parse(lp.at) < 60_000);
      const r2 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r2.changed, 0);
      assert.equal(kv.puts, putsBefore + 1);
      assert.equal(purges.length, 0);
    });

    await t.test("recentchanges pagination cap is reported as degraded truncation", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      rcEvents = [{ title: yesterdayTitle, type: "edit", revid: 201, timestamp: "2026-01-01T00:00:00Z" }];
      rcAlwaysContinue = true;
      const kv = new FakeKV();
      const { ctx } = fakeCtx();
      const r = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r.rcEvents, 5);
      assert.equal(r.rcOk, false);
      assert.match(r.rcError ?? "", /truncated/);
      assert.equal(r.degraded, true);
      // Page-1/forced data still applies despite the truncated window.
      assert.equal(r.changed, 2);
      assert.equal(kv.map.get(`rev:${yesterdayIso}`), "201");
    });

    await t.test("poll degraded flags rollover-only purge failure and lastpoll KV failures", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      const seedRevs = (kv: FakeKV) => {
        kv.map.set(`rev:${todayIso}`, "100");
        kv.map.set(`rev:${yesterdayIso}`, "200");
      };
      // Rollover-only purge failure: no day changes, archive/sitemap tags fail.
      const kv1 = new FakeKV();
      seedRevs(kv1);
      await kv1.put("meta:lastpoll", JSON.stringify({ at: new Date().toISOString(), day: yesterdayIso }));
      const failCtx = {
        waitUntil() {},
        cache: { purge: async () => { throw new Error("purge boom"); } },
      } as never;
      const r1 = await pollInvalidator({ KV: kv1 } as never, failCtx);
      assert.equal(r1.rollover, true);
      assert.equal(r1.changed, 0);
      assert.equal(r1.degraded, true);

      // lastpoll read failure.
      const kv2 = new FakeKV();
      seedRevs(kv2);
      const origGet = kv2.get.bind(kv2);
      kv2.get = async (k: string) => {
        if (k === "meta:lastpoll") throw new Error("kv down");
        return origGet(k);
      };
      const { ctx: ctx2 } = fakeCtx();
      const r2 = await pollInvalidator({ KV: kv2 } as never, ctx2);
      assert.equal(r2.degraded, true);

      // lastpoll write failure (heartbeat due on a fresh registry).
      const kv3 = new FakeKV();
      seedRevs(kv3);
      const origPut = kv3.put.bind(kv3);
      kv3.put = async (k: string, v: string, opts?: { metadata?: unknown }) => {
        if (k === "meta:lastpoll") throw new Error("kv down");
        return origPut(k, v, opts);
      };
      const { ctx: ctx3 } = fakeCtx();
      const r3 = await pollInvalidator({ KV: kv3 } as never, ctx3);
      assert.equal(r3.degraded, true);
    });

    await t.test("changed-poll lastpoll writes are throttled to 5 minutes", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      const kv = new FakeKV();
      kv.map.set(`rev:${todayIso}`, "100");
      kv.map.set(`rev:${yesterdayIso}`, "200");
      const seededAt = new Date(Date.now() - 60_000).toISOString();
      await kv.put("meta:lastpoll", JSON.stringify({ at: seededAt, day: todayIso }));
      const { ctx } = fakeCtx();

      // Change 1 min after the last write: registry updates, lastpoll does not.
      pages[todayTitle] = { revid: 101, content: wt("t2") };
      let putsBefore = kv.puts;
      const r1 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r1.changed, 1);
      assert.equal(kv.map.get(`rev:${todayIso}`), "101");
      assert.equal(kv.puts - putsBefore, 1);
      const lp1: { at: string } = JSON.parse(kv.map.get("meta:lastpoll") ?? "{}");
      assert.equal(lp1.at, seededAt);

      // Change 6 min after the last write: lastpoll refreshes too.
      await kv.put("meta:lastpoll", JSON.stringify({ at: new Date(Date.now() - 6 * 60_000).toISOString(), day: todayIso }));
      pages[todayTitle] = { revid: 102, content: wt("t3") };
      putsBefore = kv.puts;
      const r2 = await pollInvalidator({ KV: kv } as never, ctx);
      assert.equal(r2.changed, 1);
      assert.equal(kv.puts - putsBefore, 2);
      const lp2: { at: string } = JSON.parse(kv.map.get("meta:lastpoll") ?? "{}");
      assert.ok(Date.now() - Date.parse(lp2.at) < 60_000);
    });

    await t.test("apiJson retries once after 503 and sends an abort signal", async () => {
      resetStub();
      let calls = 0;
      const signals: unknown[] = [];
      globalThis.fetch = (async (_input: unknown, init?: { signal?: unknown }) => {
        calls++;
        signals.push(init?.signal);
        if (calls === 1) return new Response("busy", { status: 503 });
        return Response.json({ query: { pages: [{ title: todayTitle, revisions: [{ revid: 42 }] }] } });
      }) as never;
      try {
        assert.equal(await revidOnly(todayTitle), 42);
      } finally {
        installFetchStub();
      }
      assert.equal(calls, 2);
      assert.ok(signals.every((s) => s instanceof AbortSignal));
    });

    await t.test("scheduled logs the poll result only when something changed", async () => {
      resetStub();
      pages = {
        [todayTitle]: { revid: 100, content: wt("t") },
        [yesterdayTitle]: { revid: 200, content: wt("y") },
      };
      const kv = new FakeKV();
      const logged: string[] = [];
      const origLog = console.log;
      console.log = (...args: unknown[]) => { logged.push(args.map(String).join(" ")); };
      let firstRun: string[];
      let secondRun: string[];
      try {
        const runScheduled = async () => {
          let pending: Promise<unknown> | undefined;
          const capCtx = {
            waitUntil(p: Promise<unknown>) { pending = p; },
            cache: { purge: async () => ({ success: true, errors: [] }) },
          } as never;
          await worker.scheduled({ cron: "* * * * *" } as never, { KV: kv } as never, capCtx);
          await pending;
        };
        await runScheduled();
        firstRun = [...logged];
        logged.length = 0;
        await runScheduled();
        secondRun = [...logged];
      } finally {
        console.log = origLog;
      }
      assert.equal(firstRun.length, 1);
      assert.equal(JSON.parse(firstRun[0]).kind, "poll");
      assert.equal(JSON.parse(firstRun[0]).changed, 2);
      assert.deepEqual(secondRun, []);
    });

    await t.test("service worker route serves the SW script without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/sw.js"), env(), ctx);
      assert.equal(res.status, 200);
      assert.match(res.headers.get("content-type") ?? "", /javascript/);
      assert.equal(res.headers.get("content-security-policy"), "default-src 'none'; connect-src 'self'");
      const body = await res.text();
      assert.match(body, /const CACHE = "wikinews-v[0-9a-f]+"/);
      assert.match(body, /Promise\.allSettled\(urls\.map\(\(u\) => c\.add\(u\)\)\)/);
      assert.match(body, /addEventListener\("fetch"/);
      assert.match(body, /cache\.delete/);
      assert.match(body, /"navigate"/);
      assert.equal(fetchUrls.length, 0);
      assert.match(res.headers.get("etag") ?? "", /^"sw-r[0-9a-f]+"$/);
      const swCond = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/sw.js", {
          headers: { "If-None-Match": res.headers.get("etag") ?? "" },
        }),
        env(), ctx,
      );
      assert.equal(swCond.status, 304);
    });

    await t.test("conditional KV fast path and large-page HEAD skip upstream content", async () => {
      resetStub();
      const big = wt("big") + " filler".repeat(300);
      pages = { [yesterdayTitle]: { revid: 700, content: big } };
      const kv = new FakeKV();
      await kv.put(`rev:${yesterdayIso}`, "700");
      const { ctx } = fakeCtx();
      const dayUrl = `https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`;
      const first = await worker.fetch(new Request(dayUrl), { KV: kv } as never, ctx);
      assert.equal(first.status, 200);
      const etag = first.headers.get("etag") ?? "";

      // Client revid == registry revid: 304 with zero upstream calls.
      fetchUrls = [];
      const cond = await worker.fetch(
        new Request(dayUrl, { headers: { "If-None-Match": etag } }), { KV: kv } as never, ctx,
      );
      assert.equal(cond.status, 304);
      assert.equal(fetchUrls.length, 0);

      // Large-page HEAD: ids|size only, no content fetch, same ETag.
      fetchUrls = [];
      const head = await worker.fetch(new Request(dayUrl, { method: "HEAD" }), { KV: kv } as never, ctx);
      assert.equal(head.status, 200);
      assert.equal(head.headers.get("etag"), etag);
      assert.equal(fetchUrls.length, 1);
      const rvprop = new URL(fetchUrls[0].split(" ").slice(1).join(" ")).searchParams.get("rvprop") ?? "";
      assert.ok(rvprop.includes("size") && !rvprop.includes("content"), rvprop);
    });

    await t.test("admin validation, no-store, and status KV failure", async () => {
      resetStub();
      const authedEnv = { KV: new FakeKV(), ADMIN_TOKEN: "test-token" } as never;
      const { ctx, purges } = fakeCtx();
      const post = (body: unknown) => worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: JSON.stringify(body),
        }),
        authedEnv, ctx,
      );
      // tags + days union.
      const union = await post({ tags: ["current"], days: [yesterdayIso] });
      assert.equal(union.status, 200);
      assert.equal(union.headers.get("cache-control"), "no-store");
      assert.deepEqual(purges[purges.length - 1], ["current", `day-${yesterdayIso}`]);
      // Invalid day / tag / foreign URL each 400, nothing purged.
      const purgesBefore = purges.length;
      for (const bad of [{ days: ["2026-02-30"] }, { tags: ["BAD TAG"] }, { urls: ["https://evil.example/x"] }, { urls: ["//evil.example/x"] }]) {
        const res = await post(bad);
        assert.equal(res.status, 400, JSON.stringify(bad));
      }
      assert.equal(purges.length, purgesBefore);

      // Oversized purge bodies are capped while streaming (413, nothing purged).
      const bigRes = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST",
          headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: JSON.stringify({ tags: ["current"], pad: "x".repeat(600 * 1024) }),
        }),
        authedEnv, ctx,
      );
      assert.equal(bigRes.status, 413);
      assert.equal(purges.length, purgesBefore);

      // Status full mode: KV list failure is 503, not healthy empty registry.
      const badKv = {
        list: async () => { throw new Error("kv down"); },
        get: async () => null,
        put: async () => {},
        delete: async () => {},
      };
      const st = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status?full=1", {
          headers: { authorization: "Bearer test-token" },
        }),
        { KV: badKv, ADMIN_TOKEN: "test-token" } as never, ctx,
      );
      assert.equal(st.status, 503);
      assert.equal(st.headers.get("cache-control"), "no-store");
      // HEAD status: headers only, empty body.
      const stHead = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status", {
          method: "HEAD", headers: { authorization: "Bearer test-token" },
        }),
        authedEnv, ctx,
      );
      assert.equal(stHead.status, 200);
      assert.equal(await stHead.text(), "");

      // Summary (default) skips the registry listing entirely: even with
      // KV list down it answers liveness (today + lastPoll) alone, and
      // carries no registry key.
      const summaryBad = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status", {
          headers: { authorization: "Bearer test-token" },
        }),
        { KV: badKv, ADMIN_TOKEN: "test-token" } as never, ctx,
      );
      assert.equal(summaryBad.status, 200);
      const summaryBadBody: { today: string; registry?: unknown; lastPoll: unknown } = await summaryBad.json();
      assert.equal(summaryBadBody.registry, undefined);
      assert.equal(summaryBadBody.lastPoll, null);

      const kvOk = new FakeKV();
      await kvOk.put(`rev:${yesterdayIso}`, "200");
      await kvOk.put("meta:lastpoll", JSON.stringify({ at: new Date().toISOString(), day: todayIso, changed: 1 }));
      const summaryOk = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status", {
          headers: { authorization: "Bearer test-token" },
        }),
        { KV: kvOk, ADMIN_TOKEN: "test-token" } as never, ctx,
      );
      const summaryOkBody: { registry?: unknown; lastPoll: { changed: number } } = await summaryOk.json();
      assert.equal(summaryOkBody.registry, undefined);
      assert.equal(summaryOkBody.lastPoll.changed, 1);
      const fullOk = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/status?full=1", {
          headers: { authorization: "Bearer test-token" },
        }),
        { KV: kvOk, ADMIN_TOKEN: "test-token" } as never, ctx,
      );
      const fullOkBody: { registry: Record<string, number> } = await fullOk.json();
      assert.equal(fullOkBody.registry[yesterdayIso], 200);
    });

    await t.test("unknown paths 404 bare without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/googleAbC123xYz9TokenValue.html"), env(), ctx,
      );
      assert.equal(res.status, 404);
      assert.match(await res.text(), /<h1>Not found<\/h1>/);
      assert.equal(fetchUrls.length, 0);
    });

    await t.test("robots and sitemap routes", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const robots = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/robots.txt"), env(), ctx,
      );
      assert.equal(robots.status, 200);
      assert.match(await robots.text(), /Sitemap: https:\/\/wikinews\.ford-red\.workers\.dev\/sitemap\.xml/);

      const sm = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/sitemap.xml"), env(), ctx,
      );
      assert.equal(sm.status, 200);
      const body = await sm.text();
      assert.match(body, /<loc>https:\/\/wikinews\.ford-red\.workers\.dev\/020101<\/loc>/);
      assert.ok(body.includes(`<loc>https://wikinews.ford-red.workers.dev/${slugForIso(todayIso)}</loc>`));
      assert.equal((body.match(/<url>/g) || []).length, [...allDayIsos(new Date())].length);

      const cond = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/sitemap.xml", {
          headers: { "If-None-Match": sm.headers.get("etag") ?? "" },
        }),
        env(), ctx,
      );
      assert.equal(cond.status, 304);
      assert.equal(fetchUrls.length, 0);

      // Streamed generation: no KV copy is read or written.
      const kv2 = new FakeKV();
      await kv2.put("meta:sitemap", "CUSTOMXML");
      const sm2 = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/sitemap.xml"), { KV: kv2 } as never, ctx,
      );
      const body2 = await sm2.text();
      assert.notEqual(body2, "CUSTOMXML");
      assert.match(body2, /<loc>https:\/\/wikinews\.ford-red\.workers\.dev\/020101<\/loc>/);
    });
  } finally {
    globalThis.fetch = realFetch;
  }
});
