# CajeerBots 1.0.4 — Runtime Reliability

Release track: **Stable / Limited Production**. This patch is source-level code, not a GA release. It must not be promoted until the required CI and real-provider checks pass.

## Working changes

- Reconcile active Telegram, VK and Discord accounts, including secret rotation, enabled/disabled transitions and credential replacement; restart only the affected adapter.
- Keep Telegram polling alive across middleware errors and supervise stopped pollers; track actual VK polling health, and contain malformed VK callback JSON.
- Consolidate the actual Telegram/VK/Discord HTTP message transport between bot runtime and outbound worker. Use a durable, stable VK `random_id` for replayable deliveries. Telegram/Discord have no general server-side send idempotency: a timeout/5xx/expired send lease must not cause blind replay, and is marked `dead` for manual reconciliation. A confirmed 429 response may be safely retried.
- Reclaim expired `sending` leases with claim fencing; distinguish permanent webhook 4xx from transient 429/5xx/408/network errors and respect `Retry-After`.
- SQL migration advances only unmodified built-in maintenance-job payload versions `1.0.3` → `1.0.4`, preserving customized jobs.

## Local verification

With Node 22.23.5 and pnpm 9.15.9, install using the committed lockfile and run:

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test
pnpm test:runtime-reliability
pnpm test:stabilization
pnpm test:product-completion
pnpm test:security-hardening
pnpm test:stable
pnpm test:e2e
```

All TypeScript packages must compile and all CI tests must pass before publishing. Use a disposable PostgreSQL instance for E2E. Do not execute migrations against an unbacked-up production database.

## Real provider acceptance

1. Telegram: polling update, callback reply, unexpected polling stop, reconnect and token rotation; force timeout after sending and verify message is not blindly resent.
2. VK: Long Poll disconnect/reconnect, malformed callback payload, messages.send 429 and server timeout; verify stable `random_id` and no duplicate on replay.
3. Discord: Gateway reconnect/resume, shard errors, rate limits and outgoing interaction responses.
4. Disable, enable, remove and rotate one account while another continues handling updates; verify runtime heartbeat follows actual status.
5. Crash worker after marking outbound `sending`, allow lease to expire, restart worker and assert VK is replayable but Telegram/Discord and workspace messages require reconciliation.
6. Webhook: simulate 400, 429 (Retry-After), 503, timeout and worker crash. Verify 400 becomes terminal and 429/503 retry within configured attempt limits.

## Production rehearsal and release

Rehearsal requires disposable Docker Compose projects, previous 1.0.3 source SHA, independently tested 1.0.0 baseline, RC6 image, and a production-like PostgreSQL/Redis setup.

```bash
CAJEER_REHEARSAL_ISOLATED=1 CAJEER_PREVIOUS_SOURCE_COMMIT=<exact-40-hex-1.0.3-sha> \
  pnpm rehearsal:production RC6_IMAGE TARGET_104_IMAGE rehearsal-report.json 1000 16 PATCH_100_IMAGE PREVIOUS_103_IMAGE
```

Check clean install, upgrade from RC6/1.0.0/1.0.3, full backup/restore and post-upgrade writes. Sign artifacts only after release gates pass. Do not use a generated source ZIP as evidence of a published or working production image.

## Operational guidance

Keep prior `DATABASE_URL`, `SECRETS_ENCRYPTION_KEY`, JWT keys and bot credentials when upgrading. Back up PostgreSQL and state volumes first. Limit pilot capacity to the established tenant/bot quotas. A `dead` outbound message with an unknown provider outcome is not proof of failure; reconcile against the provider before manually retrying. Monitor runtime heartbeat freshness, outbound `dead` counts and webhook retry queues.

**Validation status of this generated patch:** source-level local tests can run without services; full pnpm build, PostgreSQL E2E, real provider tests and Docker rehearsal require an appropriate deployment/CI environment. Release is not certified GA.
