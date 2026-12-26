# wikinews

Mobile-minimal mirror of Wikipedia's [Portal:Current events](https://en.wikipedia.org/wiki/Portal:Current_events),
served from Cloudflare Workers as single-file pages (~1–4 segments of data
per day, vs dozens for the original).

Live: https://wikinews.ford-red.workers.dev/

See [PLAN.md](PLAN.md) for the architecture: pull-through proxy on
Workers Caching with per-day cache tags, a 1-minute cron invalidator
driven by Wikipedia's RecentChanges feed, and a tiny KV revid registry.
No page storage, no seeding — any day page since 2002 renders on demand.

## Development

```sh
cd worker
npm ci
npm test          # renderer/nav/dates/serve/poll/admin tests (node:test via tsx)
npm run typecheck # src + tests
npm run lint
npx wrangler dev  # local dev with --test-scheduled for the cron handler

python3 -m unittest discover -s scripts -p 'test_*.py'  # watchdog tests
node scripts/check-sw.mjs                               # optional SW browser e2e
```

Deploy (preferred): `node scripts/deploy.mjs` from the repo root
(git-annotated upload, render-version-gated cache purge, previous-version
rollback via `--rollback <id>`) — see Deploy notes in PLAN.md.
`npm run deploy` (wrangler) works but skips annotations/purge handling.
