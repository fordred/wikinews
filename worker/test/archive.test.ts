import { test } from "node:test";
import assert from "node:assert/strict";

import {
  archiveIndexBody, archiveMonthBody, archiveYearBody, parseArchiveRoute, sitemapStream,
} from "../src/archive.js";
import { allDayIsos, slugForIso } from "../src/dates.js";

/** Unstreamed oracle: the streamed sitemap must stay byte-identical. */
function buildSitemap(origin: string, todayIso: string): string {
  const urls: string[] = [];
  for (const iso of allDayIsos(new Date(`${todayIso}T00:00:00Z`))) {
    urls.push(`<url><loc>${origin}/${slugForIso(iso)}</loc></url>`);
  }
  return `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.join("\n")}\n</urlset>\n`;
}

const TODAY = "2026-12-25";

test("parseArchiveRoute accepts index/year/month in range", () => {
  assert.deepEqual(parseArchiveRoute("/archive", TODAY), { kind: "index" });
  assert.deepEqual(parseArchiveRoute("/archive/2002", TODAY), { kind: "year", year: 2002 });
  assert.deepEqual(parseArchiveRoute("/archive/2026-12", TODAY), { kind: "month", year: 2026, month: 12 });
});

test("parseArchiveRoute rejects out-of-range routes", () => {
  assert.equal(parseArchiveRoute("/archive/1999", TODAY), null);
  assert.equal(parseArchiveRoute("/archive/2099", TODAY), null);
  assert.equal(parseArchiveRoute("/archive/2001-12", TODAY), null);
  assert.equal(parseArchiveRoute("/archive/2027-01", TODAY), null);
  assert.equal(parseArchiveRoute("/archive/2026-13", TODAY), null);
  assert.equal(parseArchiveRoute("/archive/junk", TODAY), null);
  assert.equal(parseArchiveRoute("/261224", TODAY), null);
});

test("archive index lists years from archive start to current", () => {
  const body = archiveIndexBody(TODAY);
  assert.match(body, /href="\/archive\/2002"/);
  assert.match(body, /href="\/archive\/2026"/);
  assert.ok(!body.includes("/archive/2027"));
});

test("year page trims future months for the current year", () => {
  const body = archiveYearBody(2026, "2026-03-15");
  assert.match(body, /href="\/archive\/2026-03"/);
  assert.ok(!body.includes("/archive/2026-04"));
  const full = archiveYearBody(2025, "2026-03-15");
  assert.match(full, /href="\/archive\/2025-12"/);
});

test("streamed sitemap is byte-identical to buildSitemap", async () => {
  const streamed = await new Response(sitemapStream("https://example.test", TODAY)).text();
  assert.equal(streamed, buildSitemap("https://example.test", TODAY));
});

test("month page lists days up to today for the current month, full month otherwise", () => {
  const current = archiveMonthBody(2026, 12, TODAY);
  assert.match(current, /href="\/261225"/);
  assert.ok(!current.includes("/261226"));
  const past = archiveMonthBody(2025, 1, TODAY);
  assert.match(past, /href="\/250131"/);
});
