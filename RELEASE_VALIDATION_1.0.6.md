# CajeerBots 1.0.6 — Production Operations

## Scope

Real changes: long-lived authenticated Prometheus export, HTTP request counters,
latency histograms and readiness gauge; alert freshness/duration handling;
private verified offline instance-backup rotation and restart; bounded HTTP
load verification, regression tests, CI checks and direct 1.0.5 upgrade rehearsal.
No GA claim is made by this source patch alone.

## Commands

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test:production-operations
pnpm test:stable
pnpm test:release-automation
pnpm test:e2e
```

Before operations on an existing instance, create an independent snapshot and
retain the encryption keys. Apply the 20261218000100 migration with
`pnpm prisma:deploy` using a controlled staging upgrade. Test the actual
`1.0.5 → 1.0.6` rehearsal with a source-identical 1.0.5 Docker image.

## Runtime acceptance

1. `GET /api/system/metrics` without credentials must reject access; with a
   read-only system-scoped API key it must return `text/plain` Prometheus data.
2. Compare repeated scrapes: `cajeer_http_requests_total` must increase and
   default process counters must not be re-registered. Validate no raw paths or
   tokens appear as metric label values.
3. Run a real loopback load with `pnpm ops:load <url> 1000 8 1500 10` on
   isolated staging and check measured RPS, p95 and error rate.
4. Exercise persistent/single-spike/stale alert samples and incident
   resolution; `pnpm test:production-operations` covers these cases.
5. Run `pnpm instance:backup:rotate PROJECT ENV IMAGE DEST_ROOT 7` and verify
   backup manifest, dump and extracted data by restoring to a **fresh** project.
   Inject a dump failure and validate that the script attempts restart and
   never prunes retained snapshots. Monitor exit codes and notify operators.
6. Run Docker production rehearsal including direct 1.0.5 upgrade, data
   preservation, maintenance jobs and successful restore to a fresh project.
7. Complete security audit, release signature verification and signed artifact
   promotion before exposing the limited production deployment.

## Limitations

Offline snapshots incur downtime and are not PITR. RPO/RTO, long-running pilot,
real provider availability and exact production capacity must be measured and
approved independently. The 1.0.6 label is not proof of those checks.
