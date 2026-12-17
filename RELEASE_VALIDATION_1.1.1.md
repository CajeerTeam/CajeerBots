# CajeerBots 1.1.1 — OpenAI Integration

## Scope
- OpenAI Responses API via a server-side HTTPS transport with bounded response and request sizes.
- Encrypted credential in existing Secrets: `openai.api_key` (recommended), alternatively `OPENAI_API_KEY` on the API container only.
- Per-actor distributed rate guard: `OPENAI_REQUESTS_PER_MINUTE` (default 5), enforced by PostgreSQL advisory lock + request reservation.
- Model allowlist: `OPENAI_ALLOWED_MODELS` (comma-separated, default `gpt-6-luna`), optional startup default `OPENAI_MODEL`.
- Persisted model selection and audited configuration updates; PostgreSQL `ai_configurations` and `ai_requests` record non-sensitive operational data only.
- `ai:use` for one-shot response requests and own usage, `ai:manage` for model changes and paid connection test.
- Console `/console/ai` uses existing HttpOnly session and CSRF mechanism.

## Install and configure
1. Apply patch to *exactly* 1.1.0; back up database.
2. Install frozen dependencies, generate Prisma Client, build and run `pnpm prisma:deploy`.
3. Set `OPENAI_ALLOWED_MODELS` and optionally `OPENAI_MODEL` on the API service.
4. From Console > Secrets, add secret key `openai.api_key` with the OpenAI project key (requires `secrets:write`). This value is encrypted and never returned to Console. Rotate using the existing Secrets route.
5. Assign `ai:use` / `ai:manage` explicitly to intended operators; verify they cannot access other scopes.
6. Visit `/console/ai`, choose an allowed model, run the **billable** test request, then send a test one-shot input. Confirm usage has been recorded.

## Verify
```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test:openai-integration
pnpm test:security-hardening
pnpm test:e2e
```
In CI, test migrations on actual PostgreSQL and a real OpenAI key in a restricted environment; do not put real keys in GitHub Actions logs.

### Expected behavior
- `GET /api/ai/config`: allowed model list, connection flag; never API key.
- `PUT /api/ai/config`: allowed model only, `ai:manage`, transactional audit.
- `POST /api/ai/responses`: one-shot prompt, allowlisted model, 16–2048 max output tokens, `ai:use`.
- `POST /api/ai/test`: real billable API call, `ai:manage`.
- `GET /api/ai/usage`: 30-day usage and outcomes, no prompts/responses.
- Provider 401/403, 429, 5xx, timeout or malformed JSON fail with sanitized errors. No automatic replay of ambiguous POST outcomes.
- `store:false` is sent to OpenAI; platform still applies its own API data retention and monitoring policies.

## Acceptance limitations
One-shot requests are implemented here. Persisted multi-turn AI chats, RAG, tools, per-tenant budgets and distributed quotas are separate 1.1.2–1.1.7 stages. GA requires a full CI build, PostgreSQL and Docker rehearsal, authorization tests and a live request with a controlled test API key.
