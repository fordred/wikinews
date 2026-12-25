// Archive index routes: /archive -> /archive/YYYY -> /archive/YYYY-MM.
// Pure date math — no upstream calls. Day links may 404 for sporadic
// pre-2003 dates that were never created; that is acceptable.

import { MONTHS, START_ISO, allDayIsos, humanDate, slugForIso } from "./dates.js";

export function buildSitemap(origin: string, todayIso: string): string {
  const urls: string[] = [];
  for (const iso of allDayIsos(new Date(`${todayIso}T00:00:00Z`))) {
    urls.push(`<url><loc>${origin}/${slugForIso(iso)}</loc></url>`);
  }
  return `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.join("\n")}\n</urlset>\n`;
}

export type ArchiveRoute =
  | { kind: "index" }
  | { kind: "year"; year: number }
  | { kind: "month"; year: number; month: number };

const START_YEAR = Number(START_ISO.slice(0, 4));
const START_YM = START_ISO.slice(0, 7);

export function parseArchiveRoute(pathname: string, todayIso: string): ArchiveRoute | null {
  if (pathname === "/archive") return { kind: "index" };
  let m = pathname.match(/^\/archive\/(\d{4})$/);
  if (m) {
    const year = Number(m[1]);
    const todayYear = Number(todayIso.slice(0, 4));
    return year >= START_YEAR && year <= todayYear ? { kind: "year", year } : null;
  }
  m = pathname.match(/^\/archive\/(\d{4})-(\d{2})$/);
  if (m) {
    const year = Number(m[1]);
    const month = Number(m[2]);
    if (month < 1 || month > 12) return null;
    const ym = `${m[1]}-${m[2]}`;
    return ym >= START_YM && ym <= todayIso.slice(0, 7) ? { kind: "month", year, month } : null;
  }
  return null;
}

export function archiveIndexBody(todayIso: string): string {
  const todayYear = Number(todayIso.slice(0, 4));
  const items: string[] = [];
  for (let y = START_YEAR; y <= todayYear; y++) {
    items.push(`<li><a href="/archive/${y}">${y}</a></li>`);
  }
  return `<ul>${items.join("")}</ul>`;
}

export function archiveYearBody(year: number, todayIso: string): string {
  const lastMonth = year === Number(todayIso.slice(0, 4)) ? Number(todayIso.slice(5, 7)) : 12;
  const items: string[] = [];
  for (let mo = 1; mo <= lastMonth; mo++) {
    const ym = `${year}-${String(mo).padStart(2, "0")}`;
    items.push(`<li><a href="/archive/${ym}">${MONTHS[mo - 1]} ${year}</a></li>`);
  }
  return `<ul>${items.join("")}</ul>`;
}

export function archiveMonthBody(year: number, month: number, todayIso: string): string {
  const ym = `${year}-${String(month).padStart(2, "0")}`;
  const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate();
  const maxDay = ym === todayIso.slice(0, 7) ? Number(todayIso.slice(8, 10)) : daysInMonth;
  const items: string[] = [];
  for (let d = 1; d <= maxDay; d++) {
    const iso = `${ym}-${String(d).padStart(2, "0")}`;
    items.push(`<li><a href="/${slugForIso(iso)}">${humanDate(iso)}</a></li>`);
  }
  return `<ul>${items.join("")}</ul>`;
}
