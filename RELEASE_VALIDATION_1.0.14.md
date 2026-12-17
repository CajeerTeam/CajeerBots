# CajeerBots 1.0.14 — Management Console Acceptance

## Scope

Production acceptance of the **existing working** Management Console; no mock endpoints or replacement auth subsystem. Target upgrade: **1.0.13 → 1.0.14**.

## Executable tests

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test
pnpm test:console-core
pnpm test:bot-management
pnpm test:community-management
pnpm test:users-permissions
pnpm test:settings-operations
pnpm test:console-experience
pnpm test:management-console-acceptance
pnpm test:e2e
```

`test:management-console-acceptance` includes two independent tests:

1. A real Chromium browser loads CSP-protected Console assets, signs in, navigates, views authorized communities/bots, checks DOM escaping, rejects CSRF-less writes and logs out. Requires a Chrome/Chromium executable on PATH or `CAJEER_CHROME_BIN`. A failing or blocked browser **fails** the gate; it is not reported as success.
2. The real Console Node HTTP server with a controlled upstream API checks session cookies, CSRF, Origin, audit and logout flows.

The **production rehearsal** adds an additional, stronger test against **actual PostgreSQL + API + Console**: `scripts/console-live-acceptance.mjs` runs in the isolated API container, creates a disposable admin via bootstrap, signs in through Console, creates a real community, verifies persistence and audit, tests CSRF and Origin denial, logs out and verifies revocation. This is executed on both a clean 1.0.14 installation and a freshly upgraded 1.0.13 installation. The script refuses to run outside `CAJEER_REHEARSAL_ISOLATED=1`. All containers and volumes belong to temporary Compose projects and are removed after the rehearsal.

## Production release gates

- Exact immutable commit SHA of 1.0.13 must be supplied as `previous_113_sha` (or repository variable `CAJEER_PREVIOUS_113_SHA` for the release workflow).
- Rehearsal must cover original RC6, independently verified 1.0.0, direct 1.0.13 upgrade, backup and restore, outbox durability and load thresholds.
- Both real Console acceptance results (`console-clean-install-acceptance` and `previous-patch-upgrade-restore.result.consoleAcceptance`) must be present in signed rehearsal evidence. Missing or failed results block publication.
- Signed artifacts must match the exact tested OCI image, source commit, release version, SBOM, dependency audit and container scan.
- No production GA claim is possible without green CI, full Docker/PostgreSQL rehearsal and the actual signed release publication.

## Deployment

Start the Console only with its explicit Compose profile:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml --profile console up -d --wait
```

Console must receive **no** JWT signing key, database password, admin bootstrap token or secrets encryption key. Configure HTTPS at the reverse proxy; existing HttpOnly Secure SameSite=Strict cookie, CSRF/Origin and backend RBAC mechanisms remain mandatory. Never use rehearsal bootstrap credentials in production.

## Limitations

The browser suite uses isolated API responses to test real browser behavior, while the Docker rehearsal tests real API/database operations via HTTP. Full multi-provider Telegram/VK/Discord integration, prolonged production availability and external HTTPS termination require separate operational validation. Changing the version does not prove a public GA release.
