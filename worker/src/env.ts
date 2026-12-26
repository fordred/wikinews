export interface Env {
  KV: KVNamespace;
  ADMIN_TOKEN?: string;
  /** Service binding to this script; the only way for a Worker to invoke
   * itself on its workers.dev subdomain (same-zone fetch() never arrives). */
  SELF?: Fetcher;
}
