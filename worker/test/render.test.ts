import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { renderWikitext, filterDayChanges, stripTemplates } from "../src/render.js";
import {
  allDayIsos, isoFromTitle, parseRoute, slugForIso, titleForDate,
} from "../src/dates.js";

const here = dirname(fileURLToPath(import.meta.url));
const days = JSON.parse(readFileSync(join(here, "fixtures/days.json"), "utf8"));
const rcLarge = JSON.parse(readFileSync(join(here, "fixtures/rc-large.json"), "utf8"));
const contentOf = (suffix: string): string =>
  days.query.pages.find((p: { title: string }) => p.title.endsWith(suffix)).revisions[0].slots.main.content;

test("modern format renders headings, nested lists and links", () => {
  const html = renderWikitext(contentOf("2026 December 24"));
  assert.match(html, /<h2>Armed conflicts and attacks<\/h2>/);
  assert.match(html, /<a href="https:\/\/en\.wikipedia\.org\/wiki\/Middle_Eastern_crisis_/);
  assert.match(html, /<a href="https:\/\/english\.aawsat\.com\/[^"]+"(?: aria-label="\(Asharq al-Awsat\) — [^"]+")?>\(Asharq al-Awsat\)<\/a>/);
  assert.ok((html.match(/<a href=/g) || []).length >= 70);
  assert.ok(!html.includes("{{"));
  assert.ok(!html.includes("<!--"));
  assert.ok(!html.includes("[watch]"));
});

test("repeated source links get story-context aria-labels", () => {
  const html = renderWikitext(
    "'''News'''\n" +
    "* Drone strikes hit vehicles in Iraq overnight. [https://www.aljazeera.com/news/1 (Al Jazeera)]\n" +
    "* A bomb kills ten people at a funeral in Pakistan. [https://www.aljazeera.com/news/2 (Al Jazeera)]\n",
  );
  assert.match(html, /<h2>News<\/h2>/);
  const labels = [...html.matchAll(/aria-label="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(labels.length, 2);
  assert.notEqual(labels[0], labels[1]);
  assert.match(labels[0] ?? "", /^\(Al Jazeera\) — Drone strikes hit vehicles in Iraq overnight\.$/);
  assert.match(labels[1] ?? "", /^\(Al Jazeera\) — A bomb kills ten people at a funeral in Pakistan\.$/);
});

test("source-link context does not split after abbreviations", () => {
  const html = renderWikitext(
    "'''News'''\n" +
    "* The U.S. Navy says a tanker was attacked in the Strait of Hormuz today. [https://example.com/a (Reuters)]\n" +
    "* Markets rose after the announcement on Tuesday afternoon. [https://example.com/b (Reuters)]\n",
  );
  const label = html.match(/aria-label="([^"]+)"/)?.[1] ?? "";
  assert.match(label, /^\(Reuters\) — The U\.S\. Navy says a tanker was attacked/);
});

test("unique source labels get no aria-label context (packet saving)", () => {
  const html = renderWikitext(
    "'''News'''\n" +
    "* The U.S. Navy says a tanker was attacked in the Strait of Hormuz today. [https://example.com/a (Reuters)]\n",
  );
  assert.ok(!html.includes("aria-label"));
});

test("filterDayChanges: real log delete beats earlier edit; log move accepted", () => {
  const map = filterDayChanges([
    { title: "Portal:Current events/2026 December 24", type: "edit", revid: 50, timestamp: "2026-12-26T00:00:00Z" },
    { title: "Portal:Current events/2026 December 24", type: "log", logtype: "delete", logaction: "delete", revid: 0, timestamp: "2026-12-26T00:05:00Z" },
    { title: "Portal:Current events/2026 December 25", type: "log", logtype: "move", revid: 0, timestamp: "2026-12-26T00:06:00Z" },
  ]);
  assert.equal(map.get("Portal:Current events/2026 December 24")?.logtype, "delete");
  assert.equal(map.get("Portal:Current events/2026 December 25")?.logtype, "move");
});

test("filterDayChanges: recreate after delete wins over the delete (both orders)", () => {
  const title = "Portal:Current events/2026 December 24";
  const del = { title, type: "log", logtype: "delete", logaction: "delete", revid: 0, timestamp: "2026-12-26T00:05:00Z" };
  const recreate = { title, type: "new", revid: 60, timestamp: "2026-12-26T00:06:00Z" };
  for (const events of [[del, recreate], [recreate, del]]) {
    const map = filterDayChanges(events);
    assert.equal(map.get(title)?.type, "new");
    assert.equal(map.get(title)?.revid, 60);
  }
  // rcid breaks same-second ties chronologically.
  const sameSec = (rcid: number, extra: { type: string; revid: number; logtype?: string; logaction?: string }) =>
    ({ title, timestamp: "2026-12-26T00:05:00Z", rcid, ...extra });
  const map2 = filterDayChanges([
    sameSec(200, { type: "new", revid: 60 }),
    sameSec(100, { type: "log", logtype: "delete", logaction: "delete", revid: 0 }),
  ]);
  assert.equal(map2.get(title)?.type, "new");
});

test("legacy |content= wrapper (Jan 2025) renders non-empty", () => {
  const html = renderWikitext(contentOf("2025 January 15"));
  assert.match(html, /<h2>Armed conflicts and attacks<\/h2>/);
  assert.ok(html.length > 5000);
  assert.ok((html.match(/<a href=/g) || []).length >= 100);
});

test("2015 semicolon headings render", () => {
  const html = renderWikitext(contentOf("2015 September 19"));
  assert.match(html, /<h2>Armed conflicts and attacks<\/h2>/);
  assert.ok(html.length > 5000);
});

test("2004 legacy wrapper with <ref> citations renders clean", () => {
  const html = renderWikitext(contentOf("2004 January 15"));
  assert.match(html, /<a href="https:\/\/en\.wikipedia\.org\/wiki\/United_Nations">United Nations<\/a>/);
  assert.ok(html.length > 3000);
  const hrefs = [...html.matchAll(/href="([^"]+)"/g)].map((m) => m[1]);
  assert.ok(hrefs.every((h) => !new URL(h).hostname.includes("washtimes"))); // citation templates stripped
  assert.ok(!html.includes("<ref"));
  assert.ok(!html.includes("{{"));
});

test("filterDayChanges keeps only day pages, latest revid wins", () => {
  const events = [
    { title: "Portal:Current events/2026 December 24", type: "edit", revid: 10 },
    { title: "Portal:Current events/2026 December 24", type: "edit", revid: 12 },
    { title: "Portal:Current events/2026 December 24", type: "edit", revid: 11 },
    { title: "Portal:Anarchism", type: "edit", revid: 99 },
    { title: "Portal:Current events/Sidebar", type: "edit", revid: 98 },
    { title: "Portal:Current events/2026 December 25", type: "new", revid: 5 },
    { title: "Portal:Current events/2026 December 20", type: "delete", revid: 7 },
  ];
  const map = filterDayChanges(events);
  assert.equal(map.size, 3);
  assert.equal(map.get("Portal:Current events/2026 December 24")?.revid, 12);
  assert.equal(map.get("Portal:Current events/2026 December 20")?.type, "delete");
});

test("filterDayChanges on real RC payload finds day edits", () => {
  const map = filterDayChanges(rcLarge.query.recentchanges);
  assert.ok(map.size > 0);
  for (const title of map.keys()) assert.match(title, /^Portal:Current events\/\d{4} /);
});

test("title <-> iso roundtrip and slugs", () => {
  const d = new Date(Date.UTC(2025, 0, 15));
  assert.equal(titleForDate(d), "Portal:Current events/2025 January 15");
  assert.equal(isoFromTitle("Portal:Current events/2025 January 15"), "2025-01-15");
  assert.equal(isoFromTitle("Portal:Current events/Sidebar"), null);
  assert.equal(slugForIso("2026-12-25"), "261225");
});

test("parseRoute accepts home, short and long dates, rejects junk", () => {
  assert.deepEqual(parseRoute("/"), { home: true });
  assert.deepEqual(parseRoute("/261225"), { iso: "2026-12-25" });
  assert.deepEqual(parseRoute("/261225.html"), { iso: "2026-12-25" });
  assert.deepEqual(parseRoute("/2025-01-15"), { iso: "2025-01-15" });
  assert.equal(parseRoute("/261332"), null); // month 13
  assert.equal(parseRoute("/2025-02-30"), null);
  assert.equal(parseRoute("/feed.xml"), null);
});

test("File links render caption only, no wikimedia file link", () => {
  const html = renderWikitext("* see [[File:Map.jpg|thumb|A map]] for context and more words here\n");
  assert.ok(!html.includes("File%3A"), html);
  assert.ok(!html.includes("thumb|"), html);
  assert.match(html, /A map/);
  const noCaption = renderWikitext("* see [[File:Map.jpg]] for context and more words here now\n");
  assert.ok(!noCaption.includes("Map.jpg"), noCaption);
});

test("Category links render nothing", () => {
  const html = renderWikitext("* some sufficiently long news text [[Category:Stuff]] here\n");
  assert.ok(!html.includes("Category"), html);
  assert.ok(!html.includes("Stuff"), html);
});

test("fragment links keep the # separator unencoded", () => {
  const html = renderWikitext("* see [[Foo#Bar|Foo section]] for context and more words here\n");
  assert.match(html, /href="https:\/\/en\.wikipedia\.org\/wiki\/Foo#Bar"/);
  assert.ok(!html.includes("Foo%23Bar"), html);
});

test("deep first list item clamps to depth 1 (no bare nested <ul>)", () => {
  const html = renderWikitext("** deep item with sufficiently long text here\n");
  assert.match(html, /^<ul><li>deep item/);
  assert.ok(!html.includes("<ul><ul>"), html);
  const jump = renderWikitext("* outer item with long text here\n*** inner item with long text\n");
  assert.ok(!jump.includes("<ul><ul>"), jump);
  assert.match(jump, /<li>outer item with long text here<ul><li>inner item/);
});

test("wikitext tables are dropped without leaking markup", () => {
  const html = renderWikitext("before text here\n{| class=\"wikitable\"\n| cell text\n|}\nafter text here\n");
  assert.ok(!html.includes("{|"), html);
  assert.ok(!html.includes("|}"), html);
  assert.ok(!html.includes("cell text"), html);
  assert.match(html, /before text here/);
  assert.match(html, /after text here/);
  const inlineTable = renderWikitext("before {| x |} after with sufficiently long text\n");
  assert.ok(!inlineTable.includes("{|"), inlineTable);
  assert.match(inlineTable, /before\s+after/);
});

test("bare URLs linkify without swallowing trailing punctuation", () => {
  const html = renderWikitext("* see https://example.com/story. More text follows here now\n");
  assert.match(html, /<a href="https:\/\/example\.com\/story">https:\/\/example\.com\/story<\/a>\./);
  assert.ok(!html.includes("story.\""), html);
  const paren = renderWikitext("* see (https://example.com/a_(b)) for more details and text\n");
  assert.match(paren, /<a href="https:\/\/example\.com\/a_\(b\)">/);
  assert.match(paren, /<\/a>\) for more/);
});

test("isoFromTitle rejects impossible calendar dates", () => {
  assert.equal(isoFromTitle("Portal:Current events/2026 February 30"), null);
  assert.equal(isoFromTitle("Portal:Current events/2025 February 29"), null);
  assert.equal(isoFromTitle("Portal:Current events/2024 February 29"), "2024-02-29");
  assert.equal(isoFromTitle("Portal:Current events/2026 December 0"), null);
  assert.equal(isoFromTitle("Portal:Current events/2026 December 32"), null);
});

test("comment stripping loops to a fixpoint (recombination)", () => {
  assert.equal(stripTemplates("<!-<!--x-->-evil-->hello"), "hello");
});

test("stripTemplates caps iterations on deep template nesting", () => {
  const deep = "{{".repeat(50) + "x" + "}}".repeat(50);
  const out = stripTemplates(deep);
  assert.ok(out.length < deep.length);
  assert.ok(out.includes("{{")); // capped: residual nesting remains rather than looping unboundedly
});

test("stripRefs removes ref tags and content linearly", () => {
  assert.equal(stripTemplates('a<ref name="x">inner</ref>b<ref>c<ref open>d'), "abcd");
});

test("equals headings render via manual parser", () => {
  const html = renderWikitext("== December 25, 2026 ==\n* item one is here now\n");
  assert.match(html, /<h2>December 25, 2026<\/h2>/);
});

test("2010 format renders", () => {
  const html = renderWikitext(contentOf("2010 June 15"));
  assert.ok(html.length > 3000);
  assert.ok((html.match(/<a href=/g) || []).length > 20);
  assert.ok(!html.includes("{{"));
});

test("allDayIsos spans the archive start (2002)", () => {
  const all = [...allDayIsos(new Date(Date.UTC(2002, 0, 3)))];
  assert.deepEqual(all, ["2002-01-01", "2002-01-02", "2002-01-03"]);
});
