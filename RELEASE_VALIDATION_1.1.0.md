# CajeerBots 1.1.0 — Production GA & Management Console

## Scope

Production update from 1.0.14 (or supported GA versions 1.0.6–1.0.14) to 1.1.0 with the existing PostgreSQL/Redis/runtime/services and browser Console. All implementation is within existing working API, console, release tooling and Compose; no second auth system or mock endpoints.

## Required preflight

1. Commit the complete 1.1.0 source and the *unchanged* committed `pnpm-lock.yaml` to the release branch. Use Node 22.23.5 and pnpm 9.15.9.
2. Provide the exact immutable **1.0.14 commit SHA** as `previous_114_sha` (or repository variable `CAJEER_PREVIOUS_114_SHA` in the protected release environment). Never substitute a moving branch or a different release version.
3. Set up PostgreSQL 17 and Redis 7, application secrets and encrypted credential keys. Keep the original secret encryption key available during migration.
4. Provide a real HTTPS public origin via `APP_PUBLIC_URL` and an HTTPS-terminating reverse proxy routing `/console/` to loopback port 4173. The included `docker/nginx/cajeerbots.conf` is an HTTP upstream example only, not a certificate issuer or TLS terminator.
5. Back up the entire current instance using the supplied backup/verify tooling, including PostgreSQL, Redis volumes, storage, extensions and private environment. Confirm the backup can be restored to an isolated project.

## Build and verification

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test
pnpm test:management-ga
pnpm test:management-console-acceptance
pnpm test:release-hardening
pnpm test:stable
pnpm test:security-hardening
pnpm test:runtime-reliability
pnpm test:release-automation
pnpm test:e2e
```

The protected release workflow additionally executes dependency audit, exact-image container scan, CycloneDX SBOM, Chromium tests, Docker rehearsal, 1.0.14 -> 1.1.0 migration and recovery, secure authenticated Console writes against PostgreSQL, HTTP and queue load, and real health probes.

The release manifest must bind the same immutable source commit SHA, Docker image ID, successful rehearsal and audits. The release signature is Ed25519; unsigned or incomplete evidence fails verification. **A passing source test is not a substitute for real provider tokens, multi-day operations and CI evidence.**

## Production deployment (signed release bundle only)

```bash
# New installation from a verified 1.1.0 bundle:
pnpm ga:deploy PROJECT /absolute/private/env.production /absolute/release-bundle /absolute/release-public.pem

# Upgrade 1.0.14, writing the backup outside the repo:
pnpm ga:upgrade PROJECT /absolute/private/env.production OLD_IMAGE /absolute/backup-directory /absolute/release-bundle /absolute/release-public.pem

# Current operational status and readiness:
pnpm ga:status PROJECT /absolute/private/env.production GA_IMAGE
```

`ga:deploy`, `ga:upgrade`, `ga:resume` manage the Console container automatically. The generic `instance:start` also includes Console when starting 1.1.0. For a manual Compose invocation, the `console` profile must be selected explicitly:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml --profile console up -d --wait
curl -fsS http://127.0.0.1:4173/console/health
```

Health checks must fail if the frontend bundle is missing or the API is unavailable. The Console container uses the same immutable Docker image as the API but does not receive database secrets, signing keys, application encryption keys or the bootstrap token. Cookies must be HttpOnly, SameSite=Strict, Secure in production; CSRF and Origin checks remain mandatory.

## Rollback and recovery

Failed readiness checks stop application writers and Console. **There is no automatic destructive rollback.** Do not run old binaries against an already upgraded database. Validate the original verified backup and restore into a **fresh separate Compose project** using the original 1.0.14 image. Verify data, users, roles, secret metadata, audit history, worker queues and provider states before switching traffic.

## GA release decision

Public GA is approved only after all branch checks pass, the release signing key and evidence are verified, full database and restore rehearsals succeed, browser E2E is green, Telegram/VK/Discord integrations are exercised with real test credentials in a controlled environment, and production SLOs/backups are accepted by the operator. This source patch has not itself completed that operational approval.
