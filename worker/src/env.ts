/** Canonical public origin. Pinned (not request-derived) so canonical
 * URLs, sitemap, and robots stay identical on every host this Worker is
 * ever bound to; request origin still wins only for cache-purge-by-URL,
 * which must target the host actually being purged. */
export const SITE_ORIGIN = "https://wikinews.ford-red.workers.dev";

/** Binding types live in the generated global `Env` (worker-configuration.d.ts,
 * from `wrangler types --include-runtime=false`): regenerate after changing
 * wrangler.jsonc — CI fails on drift via `--check`. ADMIN_TOKEN is declared
 * required there (secrets.required); adminAuth still treats a missing or
 * empty token as disabled (404) at runtime. SELF is the service binding to
 * this script, the only way for a Worker to invoke itself on its workers.dev
 * subdomain (same-zone fetch() never arrives). */
