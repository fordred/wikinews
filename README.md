# wikinews

Mobile-minimal mirror of Wikipedia's [Portal:Current events](https://en.wikipedia.org/wiki/Portal:Current_events),
served from Cloudflare Workers as single-file pages (~3 segments of data
for a full day, vs dozens for the original).

Live: https://wikinews.ford-red.workers.dev/

See [PLAN.md](PLAN.md) for the architecture: pull-through proxy on
Workers Caching with per-day cache tags, a 1-minute cron invalidator
driven by Wikipedia's RecentChanges feed, and a tiny KV revid registry.
No page storage, no seeding — any day page since 2002 renders on demand.

## Development

```sh
cd worker
npm install
npm test          # renderer/nav/dates tests (node:test via tsx)
npm run typecheck
npx wrangler dev  # local dev with --test-scheduled for the cron handler
```

Deploy with `npx wrangler deploy` (config in `worker/wrangler.jsonc`),
or via the Cloudflare API — see Deploy notes in PLAN.md.
