# CajeerBots 1.0.7 — Production GA acceptance

This version adds executable GA deployment/cutover logic. **Do not call an installation
General Availability merely because its source version is 1.0.7.** Approval needs
real-world evidence from the intended environment.

## Required acceptance before public release

1. Install from a clean clone using Node 22.23.5 and pnpm 9.15.9 with the
   unchanged, committed `pnpm-lock.yaml`. Run build, typecheck, lint, test,
   Prisma migration and seed idempotency, security tests and real provider E2E.
2. Require the complete GitHub Actions release-hardening workflow. It builds an
   immutable runtime image, scans vulnerabilities, performs the full RC6 and
   1.0.0 upgrade, checks exact 1.0.6 → 1.0.7 upgrade and backup/restore,
   measures HTTP load, tests the GA capacity cutover against real PostgreSQL,
   signs the bundle with Ed25519 and verifies the source SHA and image digest.
   Failed or missing phases **must block signing/publication**.
3. Independently validate the Ed25519 public key, signed release manifest,
   container digest and provenance before deployment. Do not fetch a signing
   public key from the same untrusted download and consider it independent trust.
4. Observe production pilot operation for 14–30 days: uptime, API p95, pending
   and dead-letter queues, provider heartbeat/reconnect, alerts, storage and
   database capacity. Record measurements and sign off the SLOs for real traffic.
5. Perform an independent restore drill in an isolated environment, with actual
   application and dataset validation, and measure RTO/RPO. The provided
   offline backup is **not PITR**; RPO of 15 minutes is **not established**.
6. Confirm operators, on-call alerting, immutable off-host backups, retention,
   secret rotation, rollback/cutover plan and legitimate production service credentials.

## Applying only the changed files

Unzip the patch into the existing **1.0.6** repository root, replacing modified
files. Then commit the changes and run:

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test
pnpm test:production-ga
pnpm test:production-operations
pnpm test:stable
pnpm test:release-automation
pnpm test:e2e
```

Apply the new `20261218000200_production_ga` migration in an isolated staging
upgrade first. It updates stock maintenance job payloads when unchanged; it does
not override custom schedules. Existing databases and encryption keys must not
be replaced or reseeded as part of an upgrade.

## Deployment using the independently verified signed bundle

Keep the original `ENV` private (mode 0600) and **retain all encryption keys**.
Use a separate, durable, private backup directory *outside* the repository and
Docker build context. These commands require real Docker/Compose and the
signed release bundle with its six release evidence artifacts.

```bash
# New GA installation from the signed bundle
pnpm ga:deploy PROJECT /path/env.production /path/bundle /path/release-public.pem

# Upgrade a running 1.0.6 installation. Creates a full OFFLINE backup and
# stops the prior writers before migration. This operation incurs downtime.
pnpm ga:upgrade PROJECT /path/env.production OLD_IMAGE /path/backup-106 /path/bundle /path/release-public.pem

# GA health, queue, dead-letter and heartbeat checks
pnpm ga:status PROJECT /path/env.production GA_IMAGE

# Gracefully pause application writers, then resume only the exact signed image
pnpm ga:pause PROJECT /path/env.production GA_IMAGE
pnpm ga:resume PROJECT /path/env.production /path/bundle /path/release-public.pem
```

`GA_IMAGE` is the immutable `cajeerbots:ga-<sha256>` tag printed by successful
GA deployment. `ga:upgrade` accepts a running **1.0.6** as its source; it does
not silently perform unsupported upgrades from arbitrary versions. It does not
remove the capacity row until migrations have succeeded and writers are stopped.
`ga:resume` refuses an incomplete GA cutover. The release tag, exact tested
image, source commit, configuration drift, health, dead letters and bot status
are checked before reporting success. On failed readiness application writers
are stopped; volumes are not deleted.

## Failed upgrade / rollback

**Never automatically restart the older application against a newly migrated
schema.** Preserve the backup, do not delete any volumes, and inspect failed
containers and migration logs. To recover the previous version, restore the
pre-upgrade backup into a **fresh separate Compose project** using
`pnpm instance:restore`, validate the restored data and start it with the
original signed image using `pnpm instance:start` only after preventing
simultaneous provider delivery. Switch traffic after an operator confirms
integrity; do not run two sets of providers using the same credentials.

## Measured versus unverified

This source patch contains real deployment and database acceptance code and
local regression tests. It does **not** contain successful real-world CI,
Docker rehearsal, 14–30-day production pilot, SLO records, actual provider E2E,
or independent RPO/RTO measurements. Public GA approval remains outstanding
until those checks are completed.
