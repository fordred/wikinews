import { test } from "node:test";
import assert from "node:assert/strict";

import worker, { cacheControlFor } from "../src/index.js";
import { pollInvalidator } from "../src/ingest.js";
import {
  dateFromIso, humanDate, isoForDate, slugForIso, titleForDate, titleForIso,
} from "../src/dates.js";

type PageSpec = { revid: number; content: string } | null;

const wt = (extra = "") =>
  `'''Armed conflicts and attacks'''\n* [[Example|Example link]] ${extra} some sufficiently long news text here.\n`;

class FakeKV {
  map = new Map<string, string>();
  puts = 0;
  async get(k: string) {
    return this.map.get(k) ?? null;
  }
  async put(k: string, v: string) {
    this.puts++;
    this.map.set(k, v);
  }
  async delete(k: string) {
    this.map.delete(k);
  }
}

function fakeCtx() {
  const purges: string[][] = [];
  const ctx = {
    waitUntil() {},
    cache: {
      purge: async ({ tags }: { tags: string[] }) => {
        purges.push([...tags]);
      },
    },
  };
  return { ctx: ctx as never, purges };
}

const todayIso = isoForDate(new Date());
const yesterdayIso = isoForDate(new Date(Date.now() - 86_400_000));
const todayTitle = titleForIso(todayIso);
const yesterdayTitle = titleForIso(yesterdayIso);

let pages: Record<string, PageSpec> = {};
let rcEvents: unknown[] = [];
let fetchUrls: string[] = [];
const realFetch = globalThis.fetch;

function installFetchStub() {
  globalThis.fetch = (async (input: unknown) => {
    const url = String(input);
    fetchUrls.push(url);
    const u = new URL(url);
    const p = u.searchParams;
    if (p.get("list") === "recentchanges") {
      return Response.json({ query: { recentchanges: rcEvents } });
    }
    const titles = (p.get("titles") ?? "").split("|").filter(Boolean);
    const isContent = (p.get("rvprop") ?? "").includes("content");
    const pageObjs = titles.map((t) => {
      const pg = pages[t];
      if (!pg) return { title: t, missing: true };
      return isContent
        ? { title: t, revisions: [{ revid: pg.revid, timestamp: "2026-01-01T00:00:00Z", slots: { main: { content: pg.content } } }] }
        : { title: t, revisions: [{ revid: pg.revid }] };
    });
    return Response.json({ query: { pages: pageObjs } });
  }) as never;
}

function resetStub() {
  pages = {};
  rcEvents = [];
  fetchUrls = [];
}

const env = () => ({ KV: new FakeKV() }) as never;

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
      assert.ok(new URL(fetchUrls[0]).searchParams.get("rvprop")?.includes("content"));
      const body = await res.text();
      assert.match(body, /<main>/);
      assert.match(body, new RegExp(`<h1 class="dt">${humanDate(yesterdayIso)}</h1>`));
      assert.match(body, /<footer>Source: <a href="https:\/\/en\.wikipedia\.org\/wiki\/Portal:Current_events\//);
      assert.match(body, /navigator\.serviceWorker\.register\("\/sw\.js"\)/);
      assert.equal(res.headers.get("cache-tag"), `wikinews,day-${yesterdayIso}`);
      assert.match(res.headers.get("content-security-policy") ?? "", /default-src 'none'/);
    });

    await t.test("conditional request uses revid-only check and returns 304", async () => {
      resetStub();
      pages = { [yesterdayTitle]: { revid: 200, content: wt("alpha") } };
      const { ctx } = fakeCtx();
      const res = await worker.fetch(
        new Request(`https://wikinews.ford-red.workers.dev/${slugForIso(yesterdayIso)}`, {
          headers: { "If-None-Match": '"200"' },
        }),
        env(), ctx,
      );
      assert.equal(res.status, 304);
      assert.equal(fetchUrls.length, 1);
      const rvprop = new URL(fetchUrls[0]).searchParams.get("rvprop") ?? "";
      assert.ok(!rvprop.includes("content"), `unexpected content fetch: ${rvprop}`);
    });

    await t.test("out-of-range dates 404 without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      for (const path of ["/19990101", "/20990101"]) {
        const res = await worker.fetch(new Request(`https://wikinews.ford-red.workers.dev${path}`), env(), ctx);
        assert.equal(res.status, 404, path);
      }
      assert.equal(fetchUrls.length, 0);
    });

    await t.test("homepage falls back to yesterday when today is missing", async () => {
      resetStub();
      pages = { [todayTitle]: null, [yesterdayTitle]: { revid: 200, content: wt("beta") } };
      const { ctx } = fakeCtx();
      const res = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/"), env(), ctx);
      assert.equal(res.status, 200);
      const body = await res.text();
      assert.match(body, new RegExp(`<h1 class="dt">${humanDate(yesterdayIso)}</h1>`));
      assert.match(body, /<span aria-disabled="true">Tomorrow →<\/span>/);
    });

    await t.test("cacheControlFor hot vs historical", () => {
      assert.match(cacheControlFor(todayIso, todayIso), /max-age=30, s-maxage=60/);
      assert.match(cacheControlFor(yesterdayIso, todayIso), /max-age=30, s-maxage=60/);
      const older = isoForDate(new Date(dateFromIso(todayIso).getTime() - 2 * 86_400_000));
      assert.match(cacheControlFor(older, todayIso), /max-age=300, s-maxage=3600/);
    });

    await t.test("admin purge requires the KV token", async () => {
      resetStub();
      const kv = new FakeKV();
      await kv.put("admin:token", "test-token");
      const { ctx, purges } = fakeCtx();
      const wrong = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer wrong", "content-type": "application/json" },
          body: JSON.stringify({ days: [yesterdayIso] }),
        }),
        { KV: kv } as never, ctx,
      );
      assert.equal(wrong.status, 403);
      assert.equal(purges.length, 0);

      const ok = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer test-token", "content-type": "application/json" },
          body: JSON.stringify({ days: [yesterdayIso] }),
        }),
        { KV: kv } as never, ctx,
      );
      assert.equal(ok.status, 200);
      assert.deepEqual(purges, [[`day-${yesterdayIso}`]]);

      const noToken = await worker.fetch(
        new Request("https://wikinews.ford-red.workers.dev/__admin/purge", {
          method: "POST", headers: { authorization: "Bearer test-token" },
        }),
        env(), ctx,
      );
      assert.equal(noToken.status, 404);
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
    });

    await t.test("service worker route serves the SW script without upstream calls", async () => {
      resetStub();
      const { ctx } = fakeCtx();
      const res = await worker.fetch(new Request("https://wikinews.ford-red.workers.dev/sw.js"), env(), ctx);
      assert.equal(res.status, 200);
      assert.match(res.headers.get("content-type") ?? "", /javascript/);
      const body = await res.text();
      assert.match(body, /wikinews-v1/);
      assert.match(body, /addEventListener\("fetch"/);
      assert.equal(fetchUrls.length, 0);
    });
  } finally {
    globalThis.fetch = realFetch;
  }
});
