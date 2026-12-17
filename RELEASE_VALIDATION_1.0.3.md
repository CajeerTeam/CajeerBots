# CajeerBots 1.0.3 — Security Hardening

This **source patch is not a signed GA release**. Production acceptance requires a successful frozen dependency build, database migration, PostgreSQL E2E, full signed release rehearsal and live-provider verification. The existing Limited Production quotas remain **5 communities / 10 bot accounts**.

## Security changes in executable code

- Community-scoped principals can list **only** their granted communities. Principals with neither an explicit tenant grant nor platform-global access cannot enumerate communities. Read/write endpoints for individual communities retain their existing server-side tenant checks.
- Community role creation, permission replacement, user role assignment and removal now reject privilege escalation. Existing platform-scoped community-role grants are removed by an audited migration; new seeds and backup/import paths enforce the same rule. Wildcard, `platform:global`, `community:*` and known platform-only administrative scopes are not assignable to community roles. Permission changes are transactional with audit events.
- API key issue is bounded by the issuing principal's scopes and community grants; a scoped wildcard cannot issue global or cross-tenant keys. API keys with an expiry in the past are rejected. Revocation and creation are audited in the same transaction. Session enumeration/revocation from tenant-scoped tokens cannot act on other users' sessions.
- Credentials: production must have a dedicated `SECRETS_ENCRYPTION_KEY`; implicit JWT-key fallback is disabled in production. Secret encryption uses authenticated AES-256-GCM; rotation archives the previous ciphertext and audit record in one serializable transaction. Logs no longer reveal masked credential prefixes/suffixes. A failed audit prevents the reveal operation from returning the value.
- Setting updates serialize old-value capture, history and audit in one transaction. Retry only Prisma serialization conflicts (`P2034`). User and bot-account create/update operations also persist together with their audit entries.
- `AdminTokenGuard` no longer admits unauthenticated development requests, and uses constant-time secret comparison. Audit listing clamps invalid or negative pagination values.

## Key migration warning

**Never regenerate existing production secrets during an upgrade.** Keep all existing JWT/password/token keys and the existing `SECRETS_ENCRYPTION_KEY` unchanged. The production environment example already declares the dedicated encryption key. For legacy data originally encrypted with the JWT fallback, set `SECRETS_ENCRYPTION_KEY` to a **new independently generated key** and temporarily set `LEGACY_SECRETS_ENCRYPTION_KEY` to the **old encryption key material**. Existing data remain decryptable using the explicitly configured legacy key; secret rotation writes new ciphertext under the dedicated key. After each old credential has been rotated, remove `LEGACY_SECRETS_ENCRYPTION_KEY`. Back up data before any operation and keep encryption keys out of logs, source and archives distributed publicly.

When active bot credentials use `secret:*` references, verify that they can still be resolved after migration. Rolling the instance encryption key without re-encrypting stored secrets will make old values unreadable.

## Acceptance commands (disposable infrastructure only)

```sh
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm prisma:deploy
pnpm test
pnpm test:security-hardening
pnpm test:stable
pnpm test:core-acceptance
pnpm test:e2e
```

The `security-hardening.e2e-spec.ts` suite writes real PostgreSQL rows and verifies scoped community reads, permission checks, credential rotation and audit persistence. CI also runs production Compose startup and release hardening checks. Inspect the results, not just the presence of the tests.

## Required historical upgrade rehearsal

Source baseline: CajeerBots 1.0.2 commit `e2cc8d9ed9cb0b75cb1de181aff06b5797c88f46` (ZIP snapshot metadata). It is **not** represented here as an independently signed release. The release workflow must independently check out and build that exact commit and bind its image label. If that commit is inaccessible in the canonical repository, acceptance must fail; do not silently substitute a different baseline.

```sh
CAJEER_REHEARSAL_ISOLATED=1 REHEARSAL_MIN_RPS=10 \
  pnpm rehearsal:production RC6_IMAGE TARGET_103_IMAGE report.json 1000 16 \
  VERIFIED_100_IMAGE BASELINE_102_IMAGE
```

Rehearsal must prove upgrade 1.0.2 → 1.0.3, pre-upgrade backup, restored old 1.0.2 data, updated stock maintenance jobs, and new writes/events on 1.0.3. Historical RC6/1.0.0 upgrade and restored-data gates stay required. The migration modifies only four uncustomized stock maintenance jobs with `version = 1.0.2`; custom configurations are untouched.

For pilot upgrade use the verified signed bundle and current private env file:

```sh
pnpm pilot:upgrade PROJECT ENV OLD_IMAGE BACKUP BUNDLE PUBLIC_KEY 5 10
pnpm pilot:status PROJECT ENV IMAGE
```

A successful source code patch does not by itself satisfy production acceptance. Maintain current backups, a recovery plan, real Telegram/VK/Discord connectivity tests and the release sign-off evidence.
