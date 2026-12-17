# CajeerBots 1.0.8 — Console Core

## Реальные изменения

- `apps/console`: standalone JavaScript browser application and Node HTTP session broker, no new browser dependencies or lockfile downloads.
- Login uses `POST /api/auth/login` with email/password and optional TOTP or recovery code; refresh uses `/api/auth/refresh`; logout calls `/api/auth/logout`.
- JWT access and opaque refresh tokens are stored in HttpOnly, SameSite=Strict, Secure (HTTPS) cookies only. Neither token is returned to the browser. Refresh rotation updates both cookies.
- Mutating browser requests require an exact trusted Origin; logout additionally requires refresh-token-bound HMAC CSRF token. Browser proxy only exposes explicit read-only API paths, enforced by existing RBAC.
- Interactive navigation: overview (real health and system report), communities and linked bot accounts, sessions, account profile and scopes.
- Console runs in its own unprivileged, read-only container **without production `.env`**, secrets, volumes or database credentials. It shares the signed verified OCI image containing the API, worker, runtime and Console Core code.
- Console reverse proxy is served on same HTTPS origin at `/console/`. The public `APP_PUBLIC_URL` must exactly equal the scheme/host used by the browser.

## Production deployment

1. Apply patch to the exact 1.0.7 source and back up the database and application volumes.
2. Provide `APP_PUBLIC_URL=https://your-domain.example` and a trusted TLS-terminating reverse proxy routing `/console/` to `127.0.0.1:4173` and `/api/` to `127.0.0.1:3000`. Do not expose port 4173 publicly; Docker binds it to loopback.
3. Run `pnpm install --frozen-lockfile`, `pnpm build`, `pnpm typecheck`, `pnpm test:console-core`, `pnpm test:e2e`. The migration `20261218000300_console_core` updates stock maintenance payload versions from 1.0.7 to 1.0.8 only when operator payloads are unchanged.
4. Run `docker compose --env-file .env.production -f docker-compose.prod.yml build` followed by the normal signed GA upgrade and release rehearsal. Do not deploy unsigned images. Ensure the `console` service shares the verified image digest; `docker compose config` must show **no `env_file` and no volumes for `console`**.
5. After successful migrations, run `docker compose --env-file .env.production -f docker-compose.prod.yml --profile console up -d --wait` to enable the Console Core profile. Historical upgrade rehearsals deliberately run without that profile, since old images do not contain the new server. Check `/console/` returns the real HTML and `/console/api/data/communities` returns 401 without a session. Visit `/console/` from a trusted browser, log in with a real administrator and verify community-scoped visibility, TOTP/recovery code, logout and rotation after token expiry.
6. Confirm `Set-Cookie` has `HttpOnly`, `SameSite=Strict`, `Secure`, and `Path=/console/` behind HTTPS. Check Origin and CSRF rejection. Test a genuine multi-tenant account, and ensure the console container has no `DATABASE_URL`, `JWT_SECRET` or `CAJEER_ADMIN_TOKEN` environment variables.

For **development only**, `CONSOLE_ALLOW_INSECURE_COOKIES=true` with `CONSOLE_PUBLIC_ORIGIN=http://127.0.0.1:4173` is allowed. HTTP is rejected for non-loopback hosts.

## Acceptance limits

Local HTTP end-to-end session tests use a mock implementation of the existing backend contract, not a live PostgreSQL or Redis database. Source build, Prisma E2E, signed release, real-provider sessions, real browser and HTTPS proxy tests still need CI/infrastructure execution. Version 1.0.8 must not be announced as production-accepted without those results. Console Core deliberately includes read-only operational screens; bot and community write operations belong to subsequent releases.
