# CajeerBots 1.0.11 — Users & Permissions release validation

This version adds **working** Console operations for community users, community roles, administrative accounts and session revocation.

## Install and test

1. Apply this patch over the exact 1.0.10 source tree.
2. Install frozen dependencies: `pnpm install --frozen-lockfile`.
3. Run `pnpm prisma:validate && pnpm build && pnpm typecheck && pnpm lint`.
4. Run `pnpm test:users-permissions`, `pnpm test:community-management`, `pnpm test:security-hardening`, and `pnpm test:e2e` with isolated PostgreSQL 17/Redis.
5. Run the signed release workflow and production rehearsal, including the **1.0.10 → 1.0.11** upgrade and restore scenario.
6. Verify real login and scope-limited admin/user/role operations via `/console/` over HTTPS.

## Security acceptance

- Unauthenticated Console API data and mutations must return HTTP 401.
- Cross-site requests without matching Origin and CSRF must return HTTP 403.
- Platform admins cannot create or edit an account above their own scopes; a tenant-bound wildcard may not delegate global or cross-tenant privileges.
- After administrative scopes change or an account is disabled, existing sessions are revoked.
- Self-deactivation and removal of the final active wildcard administrator are prohibited.
- The backend verifies community membership, RBAC and role scope delegation for every operation; the Console server is not a generic API proxy.
- Audit rows persist atomically with all admin-account changes; passwords and session tokens are never returned by list/update calls.

## Limitations

This patch contains source code, not a signed deployment artifact. Successful isolated tests alone do not prove General Availability. Full TypeScript build, Prisma E2E, signed release pipeline, Docker rehearsal and operator acceptance must complete before promoting an installation.
