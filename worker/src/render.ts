// Minimal MediaWiki wikitext -> HTML renderer for Portal:Current events day pages.
// Pure function, no I/O. Designed for the Workers 10ms CPU budget: single pass over lines.

const TEMPLATE_RE = /\{\{[^{}]*\}\}/g;
function stripRefs(wt: string): string {
  // Linear scan (no regex backtracking): drop <ref...> tags and their
  // content up to the matching close; a lone opening tag is dropped alone.
  let out = "";
  let i = 0;
  while (true) {
    const start = wt.indexOf("<ref", i);
    if (start === -1) {
      out += wt.slice(i);
      break;
    }
    const after = wt[start + 4];
    if (after === undefined || !/[\s>/]/.test(after)) {
      out += wt.slice(i, start + 4);
      i = start + 4;
      continue;
    }
    const openEnd = wt.indexOf(">", start + 4);
    if (openEnd === -1) {
      out += wt.slice(i);
      break;
    }
    out += wt.slice(i, start);
    if (wt[openEnd - 1] === "/") {
      i = openEnd + 1;
      continue;
    }
    const close = wt.indexOf("</ref>", openEnd + 1);
    i = close === -1 ? openEnd + 1 : close + 6;
  }
  return out;
}
const LINK_RE = /\[\[([^\]|]{1,300})(?:\|([^\]]{0,1000}))?\]\]|\[(https?:\/\/[^\s\]]{1,2000})(?:[ \t]+([^\]]{0,1000}))?\]|(https?:\/\/[^\s\]]{1,2000})/g;
const HEADING_BOLD_RE = /^'''(.+)'''$/;
function eqHeading(line: string): string | null {
  if (!line.startsWith("==")) return null;
  let lead = 0;
  while (lead < line.length && line[lead] === "=") lead++;
  if (lead < 2 || lead > 6) return null;
  let end = line.length;
  while (end > lead && line[end - 1] === " ") end--;
  let trail = 0;
  while (end > lead && line[end - 1 - trail] === "=") trail++;
  if (trail < 2 || trail > 6) return null;
  const text = line.slice(lead, end - trail).trim();
  return text ? text : null;
}
const LIST_RE = /^(\*+)\s?(.*)$/;

function esc(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function emphasis(escaped: string): string {
  return escaped
    .replace(/'''(.+?)'''/g, "<strong>$1</strong>")
    .replace(/''(.+?)''/g, "<em>$1</em>");
}

function encodeWikiTarget(target: string): string {
  const clean = target.trim().replace(/ /g, "_");
  const hash = clean.indexOf("#");
  if (hash === -1) return encodeURIComponent(clean);
  return `${encodeURIComponent(clean.slice(0, hash))}#${encodeURIComponent(clean.slice(hash + 1))}`;
}

/** Non-article namespaces rendered without a link. Returns the caption
 * text to show (a File link's last pipe segment: [[File:X|thumb|Caption]]
 * -> "Caption"), "" for a bare namespace link, or null if the target is a
 * normal article link. */
const DROPPED_NS_RE = /^(?:File|Image|Category|Template|Media|Module)\s*:/i;
function droppedLinkText(target: string, display: string | undefined): string | null {
  const page = target.split("#")[0].trim().replace(/_/g, " ");
  if (!DROPPED_NS_RE.test(page)) return null;
  if (display === undefined) return "";
  const segments = display.split("|");
  return segments[segments.length - 1] ?? "";
}

/** Accessible-name context for source links whose visible text is just the
 * publisher ("(Al Jazeera)"): the last sentence before the link, so repeated
 * source names point at distinguishable stories (Lighthouse identical-links). */
function linkContext(plainBefore: string): string {
  const flat = plainBefore.replace(/\s+/g, " ").trim();
  if (!flat) return "";
  // Merge fragments split after abbreviations/initials ("U.S. Navy …",
  // "Dr. …", "J. R. …") back into the sentence they belong to.
  const sentences: string[] = [];
  for (const seg of flat.split(/(?<=[.!?])\s+/)) {
    const prev = sentences[sentences.length - 1];
    const continuesAbbrev = prev !== undefined && (
      /\b(?:Mr|Mrs|Ms|Dr|Prof|Sr|Jr|St|vs|etc|Fig|No|approx)\.$/.test(prev) ||
      /\b(?:e\.g|i\.e|U\.S|U\.K|U\.N|a\.m|p\.m)\.$/i.test(prev) ||
      /(?:^|\s)(?:[A-Z]\.)+$/.test(prev)
    );
    if (continuesAbbrev) sentences[sentences.length - 1] = `${prev} ${seg}`;
    else sentences.push(seg);
  }
  let ctx = sentences[sentences.length - 1] ?? flat;
  // Cap 80 (was 180): the aria-label is packet budget on every full-day
  // page, and the first ~80 chars already identify the story sentence.
  if (ctx.length > 80) {
    ctx = ctx.slice(0, 80).replace(/\s+\S*$/, "");
  } else if (ctx.length < 40 && flat.length > ctx.length) {
    ctx = flat.length > 80 ? flat.slice(-80).replace(/^\S*\s/, "") : flat;
  }
  return ctx;
}

/** Labels of external source links that occur more than once in `text`.
 * Only repeated labels need story-context aria-labels (identical-link
 * audits); a unique "(Reuters)" is already distinguishable, so emitting
 * the (packet-expensive) context for it too is waste. */
function externalLabelCounts(text: string): Set<string> {
  const counts = new Map<string, number>();
  for (const m of text.matchAll(/\[https?:\/\/[^\s\]]{1,2000}(?:[ \t]+([^\]]{0,1000}))?\]/g)) {
    const label = (m[1] ?? "").replace(/'''|''/g, "").trim();
    if (label && label.length <= 40) counts.set(label, (counts.get(label) ?? 0) + 1);
  }
  const dup = new Set<string>();
  for (const [label, n] of counts) if (n >= 2) dup.add(label);
  return dup;
}

function inline(text: string, dupLabels?: ReadonlySet<string>): string {
  let out = "";
  let last = 0;
  let plainBefore = "";
  for (const m of text.matchAll(LINK_RE)) {
    const chunk = text.slice(last, m.index);
    out += emphasis(esc(chunk));
    plainBefore += chunk.replace(/'''|''/g, "") + " ";
    let matchEnd = m.index + m[0].length;
    if (m[1] !== undefined) {
      const dropped = droppedLinkText(m[1], m[2]);
      if (dropped !== null) {
        const caption = dropped.replace(/'''|''/g, "");
        out += esc(caption);
        plainBefore += caption;
      } else {
        const display = (m[2] ?? m[1].replace(/_/g, " ")).replace(/'''|''/g, "");
        out += `<a href="https://en.wikipedia.org/wiki/${encodeWikiTarget(m[1])}">${esc(display)}</a>`;
        plainBefore += display;
      }
    } else if (m[5] !== undefined) {
      // Bare URL: trailing sentence punctuation belongs to the prose, so
      // give it back by ending this match before it (the next chunk picks
      // it up). A ")" only counts as punctuation when unbalanced.
      let url = m[5];
      let trailing = "";
      while (url.length > 0) {
        const c = url[url.length - 1];
        if (/[.,;:!?]/.test(c)) {
          trailing = c + trailing;
          url = url.slice(0, -1);
        } else if (c === ")" && url.split(")").length - 1 > url.split("(").length - 1) {
          trailing = c + trailing;
          url = url.slice(0, -1);
        } else break;
      }
      out += `<a href="${esc(url)}">${esc(url)}</a>`;
      plainBefore += url;
      matchEnd -= trailing.length;
    } else {
      const label = (m[4] ?? m[3]).replace(/'''|''/g, "").trim();
      let aria = "";
      if (m[4] !== undefined && label.length <= 40 && (dupLabels === undefined || dupLabels.has(label))) {
        const ctx = linkContext(plainBefore);
        if (ctx) aria = ` aria-label="${esc(`${label} — ${ctx}`)}"`;
      }
      out += `<a href="${esc(m[3])}"${aria}>${esc(label)}</a>`;
      plainBefore += label;
    }
    // Bound context rescans: linkContext only needs the tail (~last
    // sentence), so drop the head once plainBefore grows past 2k chars.
    if (plainBefore.length > 2000) plainBefore = plainBefore.slice(-500);
    last = matchEnd;
  }
  out += emphasis(esc(text.slice(last)));
  return out;
}

function stripComments(wt: string): string {
  // Linear passes (no regex backtracking), repeated because removal can
  // recombine surrounding fragments into a brand-new comment
  // (e.g. "<!-<!--x-->-evil-->"). Capped passes bound CPU on
  // adversarial nesting (real pages need 1-2).
  for (let pass = 0; pass < 20; pass++) {
    let out = "";
    let i = 0;
    let removed = false;
    while (true) {
      const start = wt.indexOf("<!--", i);
      if (start === -1) {
        out += wt.slice(i);
        break;
      }
      const end = wt.indexOf("-->", start + 4);
      if (end === -1) {
        out += wt.slice(i);
        break;
      }
      out += wt.slice(i, start);
      i = end + 3;
      removed = true;
    }
    wt = out;
    if (!removed) break;
  }
  return wt;
}

/** Drop wikitext table blocks ({| ... |}) entirely: this renderer has no
 * table output, and leaking the {| / |} markup as prose is strictly worse.
 * Prefix text before "{|" and suffix text after "|}" on the same line
 * is preserved; a table-only line drops without leaving a blank line. */
function stripTables(wt: string): string {
  if (!wt.includes("{|")) return wt;
  const out: string[] = [];
  let inTable = false;
  for (const line of wt.split("\n")) {
    if (!inTable) {
      const start = line.indexOf("{|");
      if (start === -1) {
        out.push(line);
        continue;
      }
      const end = line.indexOf("|}", start + 2);
      if (end !== -1) {
        const joined = line.slice(0, start) + line.slice(end + 2);
        if (joined.trim()) out.push(joined);
        continue;
      }
      const before = line.slice(0, start);
      if (before.trim()) out.push(before);
      inTable = true;
      continue;
    }
    const end = line.indexOf("|}");
    if (end !== -1) {
      inTable = false;
      const rest = line.slice(end + 2);
      if (rest.trim()) out.push(rest);
    }
  }
  return out.join("\n");
}

export function stripTemplates(wt: string): string {
  // Cap iterations: adversarial deep nesting must not loop unboundedly.
  for (let i = 0; i < 20; i++) {
    const next = wt.replace(TEMPLATE_RE, "");
    if (next === wt) break;
    wt = next;
  }
  return stripTables(stripComments(stripRefs(wt)));
}

/** Render one day-page wikitext body to an HTML fragment. */
export function renderWikitext(wt: string): string {
  // Legacy format (e.g. most of 2025): {{Current events|...|content= <body> }}
  // Modern format: {{Current events|...|top=no}} <body>
  // Older pages (2004) put an HTML comment before the template, so strip
  // comments before looking for the wrapper.
  const uncommented = stripComments(wt);
  const legacy = uncommented.match(/^\s*\{\{Current events\b[\s\S]*?\|\s*content\s*=/);
  let body = uncommented;
    if (legacy) {
    body = uncommented.slice(legacy[0].length);
    const trimmed = body.trimEnd();
    if (trimmed.endsWith("}}")) body = trimmed.slice(0, -2);
  }
  const clean = stripTemplates(body);
  const dupLabels = externalLabelCounts(clean);
  const out = [];
  let depth = 0; // current <ul> nesting depth
  let liOpen = false;

  const closeLi = () => {
    if (liOpen) {
      out.push("</li>");
      liOpen = false;
    }
  };
  const setDepth = (target: number) => {
    while (depth < target) {
      out.push("<ul>");
      depth++;
    }
    while (depth > target) {
      closeLi();
      out.push("</ul>");
      depth--;
    }
  };

  for (const rawLine of clean.split("\n")) {
    const line = rawLine.trimEnd();
    if (!line.trim()) {
      setDepth(0);
      closeLi();
      continue;
    }
    const bold = line.match(HEADING_BOLD_RE);
    if (bold) {
      setDepth(0);
      closeLi();
      out.push(`<h2>${inline(bold[1], dupLabels)}</h2>`);
      continue;
    }
    const eqText = eqHeading(line);
    if (eqText !== null) {
      setDepth(0);
      closeLi();
      out.push(`<h2>${inline(eqText, dupLabels)}</h2>`);
      continue;
    }
    const semi = line.match(/^;([^:]+)$/);
    if (semi) {
      setDepth(0);
      closeLi();
      out.push(`<h2>${inline(semi[1].trim(), dupLabels)}</h2>`);
      continue;
    }
    const item = line.match(LIST_RE);
    if (item) {
      // Clamp jumps: opening more than one <ul> at once would emit a
      // nested <ul> with no parent <li> (invalid). "** x" as a first
      // item therefore renders at depth 1.
      const target = Math.min(item[1].length, depth + 1);
      if (target < depth) setDepth(target);
      else if (target > depth) setDepth(target);
      else closeLi();
      out.push(`<li>${inline(item[2], dupLabels)}`);
      liOpen = true;
      continue;
    }
    setDepth(0);
    closeLi();
    out.push(`<p>${inline(line, dupLabels)}</p>`);
  }
  setDepth(0);
  closeLi();
  return out.join("");
}

/** Fingerprint of everything in this module that determines rendered output:
 * helper function bodies plus the module-level regex patterns (referenced by
 * name inside the functions, so their sources aren't in the bodies).
 * index.ts folds this into the derived render version. When adding a helper,
 * list it here; wiring a new helper into renderWikitext also changes
 * renderWikitext's own source, so an omission still busts the version. */
export const RENDER_SOURCE = [
  TEMPLATE_RE.source, LINK_RE.source, HEADING_BOLD_RE.source, LIST_RE.source, DROPPED_NS_RE.source,
  stripRefs, eqHeading, esc, emphasis, encodeWikiTarget, droppedLinkText, linkContext,
  externalLabelCounts, inline, stripComments, stripTables, stripTemplates, renderWikitext,
].map((f) => f.toString()).join("\n");

export const DAY_TITLE_RE = /^Portal:Current events\/\d{4} (January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}$/;

export interface RcEvent {
  title: string;
  type: string;
  revid?: number;
  rcid?: number;
  timestamp?: string;
  /** Log rows (deletes/moves) arrive as type:"log" — the discriminator is
   * logtype/logaction, not type. Verified against the live API. */
  logtype?: string;
  logaction?: string;
}

export function isDeleteEvent(e: RcEvent): boolean {
  return e.type === "delete" || (e.type === "log" && (e.logtype === "delete" || e.logaction === "delete"));
}

function isMoveEvent(e: RcEvent): boolean {
  return e.type === "move" || (e.type === "log" && (e.logtype === "move" || e.logaction === "move"));
}

/** Priority for "which event wins per title" when timestamps tie: a delete
 * must beat an earlier edit in the same second even though delete rows
 * carry revid 0, so rank (delete > move > edit/new) is the last tiebreak. */
function eventRank(e: RcEvent): number {
  return isDeleteEvent(e) ? 2 : isMoveEvent(e) ? 1 : 0;
}

/** True when `a` happened after `b`. Chronology wins over rank: a page
 * deleted and then recreated in the same window must resolve to the
 * recreation, not the delete (and vice versa). Order: timestamp, then
 * rcid (global monotonic sequence, breaks same-second ties), then revid,
 * then rank. Missing fields fall through to the next key, so legacy
 * payloads without timestamps/rcid still resolve by revid. */
function isLaterEvent(a: RcEvent, b: RcEvent): boolean {
  if (a.timestamp && b.timestamp && a.timestamp !== b.timestamp) {
    return a.timestamp > b.timestamp;
  }
  if ((a.rcid ?? 0) !== (b.rcid ?? 0)) return (a.rcid ?? 0) > (b.rcid ?? 0);
  if ((a.revid ?? 0) !== (b.revid ?? 0)) return (a.revid ?? 0) > (b.revid ?? 0);
  return eventRank(a) > eventRank(b);
}

/** Filter a RecentChanges array to current-events day pages; the
 * chronologically latest event per title wins (see isLaterEvent). */
export function filterDayChanges(events: RcEvent[]): Map<string, RcEvent> {
  const byTitle = new Map<string, RcEvent>();
  for (const e of events) {
    if (!DAY_TITLE_RE.test(e.title)) continue;
    const accepted =
      e.type === "edit" || e.type === "new" || e.type === "move" || e.type === "delete" ||
      (e.type === "log" && (isDeleteEvent(e) || isMoveEvent(e)));
    if (!accepted) continue;
    const prev = byTitle.get(e.title);
    if (!prev || isLaterEvent(e, prev)) byTitle.set(e.title, e);
  }
  return byTitle;
}
