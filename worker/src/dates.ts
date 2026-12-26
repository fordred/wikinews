// Pure date/title helpers for Portal:Current events day pages. No I/O.

export const MONTHS = [
  "January", "February", "March", "April", "May", "June",
  "July", "August", "September", "October", "November", "December",
];

export const START_ISO = "2002-01-01";
const DAY_TITLE_RE = /^Portal:Current events\/(\d{4}) ([A-Za-z]+) (\d{1,2})$/;

export function isoForDate(d: Date): string {
  return d.toISOString().slice(0, 10);
}

export function dateFromIso(iso: string): Date {
  const [y, m, d] = iso.split("-").map(Number);
  return new Date(Date.UTC(y, m - 1, d));
}

export function titleForDate(d: Date): string {
  return `Portal:Current events/${d.getUTCFullYear()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCDate()}`;
}

export function titleForIso(iso: string): string {
  return titleForDate(dateFromIso(iso));
}

export function isoFromTitle(title: string): string | null {
  const m = title.match(DAY_TITLE_RE);
  if (!m) return null;
  const month = MONTHS.indexOf(m[2]) + 1;
  if (!month) return null;
  const iso = `${m[1]}-${String(month).padStart(2, "0")}-${String(Number(m[3])).padStart(2, "0")}`;
  return validIso(iso) ? iso : null;
}

export function slugForIso(iso: string): string {
  const [y, m, d] = iso.split("-");
  return `${y.slice(2)}${m}${d}`;
}

export function humanDate(iso: string): string {
  const d = dateFromIso(iso);
  return `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
}

/** Every ISO day from START_ISO through `upto` (inclusive). */
export function* allDayIsos(upto: Date = new Date()): Generator<string> {
  const end = Date.UTC(upto.getUTCFullYear(), upto.getUTCMonth(), upto.getUTCDate());
  for (let t = Date.parse(`${START_ISO}T00:00:00Z`); t <= end; t += 86_400_000) {
    yield isoForDate(new Date(t));
  }
}

/**
 * Parse a request pathname to an ISO day.
 * "/" -> { home: true }; "/YYMMDD" / "/YYYY-MM-DD" (optional .html) -> { iso };
 * anything else -> null.
 */
export function parseRoute(pathname: string): { home: true } | { iso: string } | null {
  if (pathname === "/") return { home: true };
  const p = pathname.endsWith(".html") ? pathname.slice(0, -5) : pathname;
  let m = p.match(/^\/(\d{2})(\d{2})(\d{2})$/);
  if (m) {
    const iso = `20${m[1]}-${m[2]}-${m[3]}`;
    return validIso(iso) ? { iso } : null;
  }
  m = p.match(/^\/(\d{4})-(\d{2})-(\d{2})$/);
  if (m) {
    const iso = `${m[1]}-${m[2]}-${m[3]}`;
    return validIso(iso) ? { iso } : null;
  }
  return null;
}

function validIso(iso: string): boolean {
  const d = dateFromIso(iso);
  return isoForDate(d) === iso;
}
