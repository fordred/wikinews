// Top navigation: Yesterday link, centered page date, Tomorrow link.

import { START_ISO, dateFromIso, humanDate, isoForDate, slugForIso } from "./dates.js";

export const NAV_CSS =
  "nav{display:grid;grid-template-columns:1fr auto 1fr;align-items:center;gap:8px;margin:0 0 14px}" +
  "nav .dt{font-weight:600;text-align:center}nav .next{text-align:right}nav .dis{opacity:.45}" +
  "nav a{display:inline-flex;align-items:center;min-block-size:44px}" +
  "nav h1{font-size:1em;margin:0}";

/** Tomorrow is disabled while its page does not exist yet (next > current);
 * Yesterday is disabled before the archive start. */
export function navHtml(iso: string, currentIso: string): string {
  const d = dateFromIso(iso).getTime();
  const prev = isoForDate(new Date(d - 86_400_000));
  const next = isoForDate(new Date(d + 86_400_000));
  const prevHtml =
    prev >= START_ISO
      ? `<a href="/${slugForIso(prev)}">← Yesterday</a>`
      : `<span class="dis">← Yesterday</span>`;
  const nextHtml =
    next <= currentIso
      ? `<a href="/${slugForIso(next)}">Tomorrow →</a>`
      : `<span class="dis">Tomorrow →</span>`;
  return `<nav><span>${prevHtml}</span><h1 class="dt"><time datetime="${iso}">${humanDate(iso)}</time></h1><span class="next">${nextHtml}</span></nav>`;
}
