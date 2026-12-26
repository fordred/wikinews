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
const LINK_RE = /\[\[([^\]|]{1,300})(?:\|([^\]]{0,1000}))?\]\]|\[(https?:\/\/[^\s\]]{1,2000})(?:[ \t]+([^\]]{0,1000}))?\]/g;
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
  return encodeURIComponent(target.trim().replace(/ /g, "_"));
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
  if (ctx.length > 180) {
    ctx = ctx.slice(0, 180).replace(/\s+\S*$/, "");
  } else if (ctx.length < 40 && flat.length > ctx.length) {
    ctx = flat.length > 180 ? flat.slice(-180).replace(/^\S*\s/, "") : flat;
  }
  return ctx;
}

function inline(text: string): string {
  let out = "";
  let last = 0;
  let plainBefore = "";
  for (const m of text.matchAll(LINK_RE)) {
    const chunk = text.slice(last, m.index);
    out += emphasis(esc(chunk));
    plainBefore += chunk.replace(/'''|''/g, "") + " ";
    if (m[1] !== undefined) {
      const display = (m[2] ?? m[1].replace(/_/g, " ")).replace(/'''|''/g, "");
      out += `<a href="https://en.wikipedia.org/wiki/${encodeWikiTarget(m[1])}">${esc(display)}</a>`;
      plainBefore += display;
    } else {
      const label = (m[4] ?? m[3]).replace(/'''|''/g, "").trim();
      let aria = "";
      if (m[4] !== undefined && label.length <= 40) {
        const ctx = linkContext(plainBefore);
        if (ctx) aria = ` aria-label="${esc(`${label} — ${ctx}`)}"`;
      }
      out += `<a href="${esc(m[3])}"${aria}>${esc(label)}</a>`;
      plainBefore += label;
    }
    last = m.index + m[0].length;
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

export function stripTemplates(wt: string): string {
  // Cap iterations: adversarial deep nesting must not loop unboundedly.
  for (let i = 0; i < 20; i++) {
    const next = wt.replace(TEMPLATE_RE, "");
    if (next === wt) break;
    wt = next;
  }
  return stripComments(stripRefs(wt));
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
      out.push(`<h2>${inline(bold[1])}</h2>`);
      continue;
    }
    const eqText = eqHeading(line);
    if (eqText !== null) {
      setDepth(0);
      closeLi();
      out.push(`<h2>${inline(eqText)}</h2>`);
      continue;
    }
    const semi = line.match(/^;([^:]+)$/);
    if (semi) {
      setDepth(0);
      closeLi();
      out.push(`<h2>${inline(semi[1].trim())}</h2>`);
      continue;
    }
    const item = line.match(LIST_RE);
    if (item) {
      const target = item[1].length;
      if (target < depth) setDepth(target);
      else if (target > depth) setDepth(target);
      else closeLi();
      out.push(`<li>${inline(item[2])}`);
      liOpen = true;
      continue;
    }
    setDepth(0);
    closeLi();
    out.push(`<p>${inline(line)}</p>`);
  }
  setDepth(0);
  closeLi();
  return out.join("");
}

export const DAY_TITLE_RE = /^Portal:Current events\/\d{4} (January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}$/;

export interface RcEvent {
  title: string;
  type: string;
  revid?: number;
  timestamp?: string;
}

/** Filter a RecentChanges array to current-events day pages; latest revid per title. */
export function filterDayChanges(events: RcEvent[]): Map<string, RcEvent> {
  const byTitle = new Map();
  for (const e of events) {
    if (!DAY_TITLE_RE.test(e.title)) continue;
    if (e.type !== "edit" && e.type !== "new" && e.type !== "move" && e.type !== "delete") continue;
    const prev = byTitle.get(e.title);
    if (!prev || (e.revid ?? 0) > (prev.revid ?? 0)) byTitle.set(e.title, e);
  }
  return byTitle;
}
