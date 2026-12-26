/** Canonical public origin. Pinned (not request-derived) so canonical
 * URLs, sitemap, and robots stay identical on every host this Worker is
 * ever bound to; request origin still wins only for cache-purge-by-URL,
 * which must target the host actually being purged. */
export const SITE_ORIGIN = "https://wikinews.ford-red.workers.dev";

export interface Env {
  KV: KVNamespace;
  ADMIN_TOKEN?: string;
  /** Service binding to this script; the only way for a Worker to invoke
   * itself on its workers.dev subdomain (same-zone fetch() never arrives). */
  SELF?: Fetcher;
}
