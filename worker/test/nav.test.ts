import { test } from "node:test";
import assert from "node:assert/strict";

import { navHtml } from "../src/nav.js";

test("historical page: both links enabled, date in middle", () => {
  const nav = navHtml("2026-12-24", "2026-12-25");
  assert.match(nav, /<a href="\/261223">← Yesterday<\/a>/);
  assert.match(nav, /<h1 class="dt"><time datetime="2026-12-24">24 December 2026<\/time><\/h1>/);
  assert.match(nav, /<a href="\/261225">Tomorrow →<\/a>/);
});

test("current page: tomorrow disabled (no such page yet)", () => {
  const nav = navHtml("2026-12-25", "2026-12-25");
  assert.match(nav, /<a href="\/261224">← Yesterday<\/a>/);
  assert.match(nav, /<h1 class="dt"><time datetime="2026-12-25">25 December 2026<\/time><\/h1>/);
  assert.ok(!nav.includes('href="/261226"'));
  assert.match(nav, /<span class="dis">Tomorrow →<\/span>/);
});

test("first archive day: yesterday disabled", () => {
  const nav = navHtml("2002-01-01", "2026-12-25");
  assert.ok(!nav.includes('href="/011231"'));
  assert.match(nav, /<span class="dis">← Yesterday<\/span>/);
  assert.match(nav, /<a href="\/020102">Tomorrow →<\/a>/);
});
