## [1.1.1] — OpenAI Integration (2026-12-18)

- Working server-side OpenAI Responses API integration using built-in fetch (no new dependency or lockfile changes), strict HTTPS endpoint, bounded output/input, timeout and sanitized provider errors.
- Encrypted credential resolver through existing Secret `openai.api_key` and optional API-only environment fallback. OpenAI key is never returned by AI routes or Console.
- New `ai:use`/`ai:manage` permissions, model allowlist and audited PostgreSQL-backed model selection.
- Real response generation, paid connection check, PostgreSQL-serialized per-actor quota and 30-day usage totals. Token usage and failures stored without prompts or response text.
- Authenticated, CSRF-protected Console OpenAI page for model selection, live connection checks and one-shot requests.
- Expanded CI tests for provider HTTP, Console authorization and release safety; PostgreSQL migration and exact 1.1.0 upgrade rehearsal.
- Source patch requires full CI, PostgreSQL/Docker rehearsal and a live OpenAI test before production certification.

## [1.1.0] — Production GA & Management Console (release candidate source)

- Production GA managed deployments now bring up and verify the actual Console process alongside API, Bot Runtime and Worker, and stop it during maintenance, backup, pause, or failed updates.
- Console exposes `GET /console/health`: 200 only with all compiled web assets and a healthy backend, otherwise 503. Docker health probes and `ga:status` use the new check.
- GA upgrades accept the previous 1.0.14 installation, preserve its database through backup, and verify post-migration Console readiness and image identity.
- Mandatory signed release rehearsal now tests the exact immutable 1.0.14 baseline and binds the live GA Console to the tested image SHA, release version, and PostgreSQL/authorization acceptance evidence.
- Maintenance migration updates only untouched built-in jobs; user schedules are never reset.
- Full browser, PostgreSQL, Docker, provider and public release evidence remains an external deployment requirement; source-only patch is not a certified public GA release.

## [1.0.14] — Management Console Acceptance

- Real Chromium end-to-end Console login, navigation, XSS-safe rendering, CSRF and logout acceptance test.
- Isolated production Compose acceptance of real API and PostgreSQL community writes through Console, audit, secure cookies and session revocation.
- Acceptance gates enforce clean-install and 1.0.13 → 1.0.14 Console checks before signed publication; CI runs the browser tests.
- Updated release rehearsal, immutable 1.0.13 baseline and maintenance migration without overwriting operator schedules.

## [1.0.13] — Console Experience (2026-12-18)

- Management Console Dashboard displays live API health, installed version, observability incidents and selected community bot status, with real runtime heartbeat indicators and explicit missing-permission states.
- Added dependency-free reusable search, Unicode-aware multi-term matching, provider/state/severity facets, sorting, accessible pagination and manual refresh for loaded API collections.
- Applied data exploration to bots, communities, users, roles, administrators, sessions, settings, secrets, and observability records; removed UI-only truncation of community participant and setting listings.
- Responsive navigation, keyboard skip link, focus styles, status announcements and mobile layouts; no raw HTML rendering of untrusted API fields.
- Added Node regression tests for search, pagination, BFF authentication and static module serving. Existing backend permissions and credentials handling remain unchanged.
- Release versioning and upgrade rehearsal advanced from 1.0.12 to 1.0.13; production acceptance remains pending full CI, PostgreSQL and Docker tests.

## [1.0.12] — Settings & Operations (2026-12-18)

- В Console добавлены рабочие JSON-редакторы community settings с историей и reason, применение через `PUT /api/communities/:id/settings/:key` и существующий транзакционный аудит.
- Добавлена ротация и создание зашифрованных secrets без получения существующих значений (без маршрута `/value`), доступна история версий без ciphertext.
- Добавлены фактические health/diagnostics, observability summary, incidents, probes с запуском, сбор метрик и обезличенный audit log.
- Все операции проходят через CSRF, Origin, закрытый route allowlist и backend RBAC; настройки не выводятся в сводном списке.
- Добавлены HTTP regression tests и target upgrade rehearsal 1.0.11 → 1.0.12.
- Доступные локальные тесты не заменяют реальный production approval.

## [1.0.11] — Users & Permissions (2026-12-18)

- Console: working management of community users (create, edit, assign/revoke roles), community roles (create and change permissions), admin accounts (create, edit, activate/deactivate), and administrative session revocation.
- Auth API: transaction-backed admin account creation and editing; scope-delegation checks, audit logs, revocation of sessions on privilege changes, and protection of the last active wildcard administrator.
- Console gateway: strict allowlist for user/role/admin/session mutations, CSRF/Origin enforcement and authenticated backend RBAC.
- Acceptance: console HTTP security tests and PostgreSQL administrative-account integration tests; upgrade rehearsal from the exact 1.0.10 commit.

## [1.0.10] — Community Management (2026-12-18)

- Management Console: создание и изменение сообществ через существующий RBAC-защищённый API; ввод проверяется до отправки, ошибки сервера выводятся без скрытого успеха.
- Детали сообществ, выбор tenant, связанные боты и участники, наличие настроек (без отображения их значений); ограниченный CSRF-защищённый BFF route table.
- Транзакционное сохранение и audit log в API, проверки отказа в доступе, конфликтов slug и отрицательных сценариев через HTTP и PostgreSQL E2E.
- Прямой upgrade rehearsal 1.0.9 → 1.0.10, version sync и миграция штатных maintenance-заданий без изменения пользовательских payload.

## [1.0.9] — Bot Management (2026-12-18)

- Working Management Console bot management: provider-verified connection, enable/disable, update mode/name, credential rotation and runtime heartbeat/webhook diagnostics.
- Telegram `getMe`, Discord `/users/@me` and VK group Long Poll/Callback API are called server-side to verify bot identity and required transport permission before persisting a credential.
- Create a disabled bot, encrypted AES-256-GCM secret and audit entry in **one PostgreSQL transaction**; credential rotation verifies the same provider identity, changes the live token reference atomically and retires unused managed secrets.
- Strict same-origin and refresh-bound CSRF checks protect a closed allowlist of mutating console routes; credentials never appear in JSON responses, browser storage or audit metadata.
- Add real HTTP integration tests for the console, provider verification tests, PostgreSQL bot-management E2E and direct 1.0.8 → 1.0.9 release rehearsal with backup/restore.
- **Release promotion still requires complete CI, real provider credentials, PostgreSQL E2E, Docker rehearsal and an independently verified signed bundle.**

## [1.0.8] — Console Core

- Реальная Management Console: защищённая авторизация с TOTP/recovery code, автоматическая refresh rotation, выход и CSRF, ограничения same-origin.
- Веб-интерфейс с настоящими данными API: обзор, здоровье системы, сообщества, подключённые боты, активные сессии, профиль и scopes.
- Production Compose и Nginx reverse-proxy, regression tests для BFF и обновление 1.0.7 → 1.0.8.
- В production допускается только HTTPS; ограниченный HTTP-разработческий режим — только на loopback.

## [1.0.7] - 2026-12-18 — Production GA candidate

- Implement verified signed-bundle deployment, upgrade from 1.0.6, status, pause and safe resume for the GA profile without limited-pilot quotas.
- Retain the active pilot quota while taking the pre-migration backup; remove the singleton quota in a locked PostgreSQL transaction only after successful migrations and before starting application writers.
- Add strict live production readiness verification of API/runtime/worker, dead letters, queue age and provider heartbeats; stale or missing data fails closed.
- Add disposable PostgreSQL GA capacity acceptance that performs real writes above the old 5-community/10-bot pilot ceiling.
- Bind the release gate and production rehearsal to an exact 1.0.6 source baseline, backup/restore, post-upgrade writes and tested Docker image; preserve historical RC6/1.0.0 upgrade evidence.
- Add GA regression tests, CI release checks, a maintenance-job migration and operational validation instructions.
- Public GA requires independent CI, multi-day pilot, SLO and real-provider acceptance; the source patch alone cannot certify completion.

## [1.0.6] - 2026-12-18

- Stable process-wide Prometheus counters, histograms, health gauge, and authenticated Prometheus text-format endpoint.
- Alert evaluation now requires fresh metric samples and sustained threshold windows; resolved events are emitted only after a fresh recovery reading.
- Offline verified instance backup rotation with always-attempted restart, retention validation and private backup directories.
- Bounded real HTTP load probe for staging and regression tests for failure scenarios.
- Direct 1.0.5 → 1.0.6 upgrade rehearsal and preservation of operator-maintained scheduled jobs.

## 1.0.5 — CI/CD & Release Automation

- Release artifacts are built, rehearsed and signed from one immutable commit and exact Docker image ID.
- GitHub publication verifies the Ed25519 signature, image, evidence and remote asset bytes before making a draft public; interrupted drafts are safely resumable.
- Runtime image publication reuses the tested tarball, validates the registry tag and verifies the pulled image after push.
- Production upgrade rehearsal now covers 1.0.5 to 1.0.6 with backup, restore, maintenance job migration and post-upgrade writes.
- Release workflows and publish paths are version-consistent, with explicit immutable previous-source references.

## 1.0.4 — Runtime Reliability

- Bot Runtime reconciles enabled accounts and credential rotations without restarting unrelated adapters; failed polling clients reconnect with bounded exponential delay, and webhook routes use the live account set.
- Telegram middleware exceptions no longer tear down polling; VK health reports actual transport state and malformed callback payloads are contained.
- Bot outbound worker and runtime share a real provider sender, with persisted idempotency keys for VK, explicit handling for Telegram/Discord unknown outcomes, bounded retries and respect for provider Retry-After.
- Recover expired sending leases: VK replays use their original random_id; Telegram/Discord and workspace unknown outcomes are dead-lettered for operator reconciliation, not blindly duplicated.
- Webhook outbox and Event API deliveries distinguish permanent 4xx rejections from transient 429/5xx/network errors; retries back off and honor Retry-After.
- Add transport and retry regression coverage; upgrade exact 1.0.3 baseline to 1.0.4 with backup/restore and post-upgrade writes in signed release rehearsal.
- Preserve Limited Production quotas and prior release gates; full CI, provider E2E and Docker rehearsal are required before promotion.

## 1.0.3 — Security Hardening

- Enforce tenant-limited community listing and prohibit platform/tenant privilege injection into community roles, including seed, backup/import and migration of legacy role grants.
- Enforce API-key delegation boundaries and prevent tenant-scoped session administration.
- Make secret rotation/version history, settings history, user roles and bot-account changes atomic with audit events; keep credentials out of audit metadata.
- Require a dedicated encryption key in production, with explicit opt-in legacy decryption only for controlled key migrations.
- Remove unauthenticated development bypass from AdminTokenGuard; reject bad audit page sizes.
- Add PostgreSQL security acceptance tests, 1.0.2 → 1.0.3 migration/rehearsal and versioned CI/release gates. GA is not claimed before complete rehearsal and signing.

## 1.0.2 — Stable Core Acceptance

- Synchronize workspace, API/CLI, runtime and deployment versions; retain the existing dependency lockfile and database schema; migrate stock maintenance-job release targets without reseeding.
- Exercise upgrade from exact 1.0.1 source, backup/restore, queued events and post-upgrade writes in the mandatory release rehearsal; retain RC6 and signed 1.0.0 baseline gates.
- Permit a verified pilot upgrade from 1.0.1; preserve limits and fail-closed startup.
- Make community creation/update atomic with audit logging; map missing records and duplicate slugs to 404/409.
- Reject unhealthy HTTP 200 readiness responses and detect process startup failures; enforce acceptance regressions in CI.
- Limited Production remains conditional on successful CI, rehearsal and signed bundle verification; no GA claim.

## 1.0.1 — Stable / Limited Production

- Resume a paused pilot from the same verified signed bundle without reseeding or changing capacity limits; reject image/configuration drift and failed readiness checks.
- Apply capacity limits atomically to existing pilots during upgrade; reject invalid metrics, stale runtime rows and disconnected polling clients.
- Require the committed target lockfile in CI and rehearsal, and run release gates on application, package, migration and operational script changes.

- Align application, workspace, deployment and release metadata to 1.0.1; retain extension API and backup schema compatibility.
- Require signed evidence for stable versions, including actual upgrade and restore from the previously verified 1.0.0 image.
- Publish only after frozen build, full rehearsal, exact-image audits and Ed25519 verification succeed. The new tag does not reuse the unavailable immutable v1.0.0 tag.

## 1.0.0 — Stable / Limited Production

- Require full RC6→Stable rehearsal, exact image identity and commit, signed source/runtime bundle, npm and container audits.
- Deploy or upgrade a limited pilot from a verified bundle; transactionally enforce capacity limits across database writes.
- Add operational health/backlog/dead-letter/heartbeat probes and non-destructive pause.
- Redact public health details and return unavailable for degraded dependencies.
- See `RELEASE_VALIDATION_1.0.0.md` for actual verification status and pilot runbook.

## 1.0.0-rc.6 — Release Hardening

- Restrict bot token references to provider/community namespaces; quarantine incompatible stored references.
- Require full AES-GCM authentication tags, use asynchronous password hashing and reject malformed costs.
- Restrict integration HTTP targets, prevent fake dry-run success and reject metadata-only upgrades.
- Generate working Nginx webhook proxy and reject unsafe config input.
- Signed committed-source release ZIP, exact tested runtime image, CycloneDX inventory, audit and rehearsal evidence; strict verification and gated CI.
- Rehearse RC5 → RC6. See `RELEASE_VALIDATION_1.0.0-rc.6.md` for verification limits.

## 1.0.0-rc.5 — Production Rehearsal

- Host-side offline instance backup with PostgreSQL custom dump, Redis AOF volume, storage/extensions archives, private env file, SHA-256 manifest and atomic publication.
- Restore into an empty Compose project, transactionally restore PostgreSQL, verify original image, explicit start and upgrade with pre-update backup and health/version gates.
- Executable clean install/upgrade/recovery rehearsal, HTTP load metrics and gates, real worker backlog/drain, signed Discord form webhook, corrupted community backup and CLI failure checks.
- Serialize concurrent duplicate event IDs; repair community restore integrity, JSON nulls and nullable compound key merge; atomic local storage writes and path checks.
- CI rehearsal evidence and regression tests; see `RELEASE_VALIDATION_1.0.0-rc.5.md` for actual verification limits.

## 1.0.0-rc.4 — Product Completion

- Stateful commands, menus, callbacks, conversations and forms in provider runtime.
- Verified Ed25519 extension bundles, executable registry install, transactional update/rollback, CLI SDK parity.
- Core artifacts are staged, not marked deployed. Full workspace/E2E validation remains required.

# Changelog

## [1.0.0-rc.3] - 2026-11-12

### Security & Reliability
- Tenant-scoped API authorization, session revocation, scoped bot commands and signed provider webhooks.
- Atomic delivery claims, retries with fencing, dead-letter handling, deterministic event fan-out and outbound deduplication.
- Public-only DNS-pinned HTTP transport, Redis rate limiting, community-scoped webhook delivery and migration.
- Regression tests and upgrade/validation instructions in `RELEASE_VALIDATION_1.0.0-rc.3.md`. Full deployment remains unverified until dependencies and staging checks pass.

## [1.0.0-rc.2] - 2026-11-12

### Исправлено
- Build: workspace-зависимости разрешаются через собранные пакеты; согласованы Prisma Client, ESM, TypeScript и CLI.
- Runtime: health в polling/webhook mode, корректная готовность Telegram polling, обработка остановки worker без наложения tick, PostgreSQL readiness и Redis PING.
- Deployment: единый non-root образ, порты 3000/3101/3102, обязательные миграции до старта, безопасная генерация конфигурации, повторяемый seed.

### Добавлено
- Обязательные frozen install, CI-проверки сборки, миграций, тестов и запуска Compose; сквозной smoke всех runtime-процессов.
- Регрессионные тесты стабилизации и документация фактических ограничений в RELEASE_VALIDATION_1.0.0-rc.2.md.

### Изменено
- Версия `1.0.0-rc.2`; публичные bot webhook routes в production nginx закрыты до RC3.
- Прямые версии закреплены; настоящий pnpm-lock.yaml должен быть создан на машине с доступом к registry. Полный build и production запуск не подтверждены в среде подготовки.

## [1.0.0-rc.1] - 2026-06-17

### Добавлено
- Рабочий слой Security Beta Audit: policies, runs, findings и risk snapshots.
- API `/api/security/audit/*` и `/api/security/risk-snapshots` для beta security checks.
- CLI `cajeer security` для запуска audit, управления policies/findings и отзыва stale sessions.
- Package `@cajeerbots/security-audit` с проверками 2FA, API keys, secrets rotation, webhook secretRef, rate-limit violations и open security blockers.
- Scheduled job `maintenance.security_audit` для регулярного security audit перед RC.

### Изменено
- Версия проекта обновлена до `1.0.0-rc.1`.
- `security/hardening` теперь учитывает открытые critical/error security findings.


## [0.18.0-beta.2] - 2026-06-17

### Добавлено
- Рабочий слой Integration Testing / Beta Regression: suites, cases, queued/manual runs, step results и coverage snapshots.
- Package `@cajeerbots/integration-tests` с runner для `api_health`, `http_request`, `database_count`, `event_publish`, `outbox_probe`, `bot_scenario`, `release_gate_summary`.
- API `/api/integration-tests/*`, CLI `cajeer integration-tests` и SDK methods для regression/smoke проверок.
- Worker `IntegrationTestsWorker` для queued integration runs.
- Scheduled job `maintenance.integration_smoke` и seed default MVP smoke suites.

### Изменено
- Версия проекта обновлена до `0.18.0-beta.2`.
- Scheduler получил built-in handler `maintenance.integration_smoke`.
- Release beta-процесс дополнен coverage snapshot для MVP областей: API, security, bots, events, extensions, ops.

## [0.18.0-beta.1] - 2026-06-19

### Added
- Рабочий слой GitFlic Wiki Docs Operations / Knowledge Base Runtime.
- Prisma migration `20260617171700_product_0170`.
- DB-модели `documentation_collections`, `documentation_pages`, `documentation_snapshots`, `documentation_checks`, `documentation_exports`.
- Package `@cajeerbots/docs`:
  - markdown/frontmatter parser;
  - scanner локальной wiki-директории;
  - проверка внутренних ссылок и anchors;
  - простой полнотекстовый поиск по документации;
  - export bundle `cajeerbots.docs.bundle.v1`.
- API `/api/docs/*` для collections, sync, pages, search, checks, snapshots и exports.
- CLI `cajeer docs ...` для синхронизации, проверки, поиска и экспорта wiki.
- Scheduler handlers `maintenance.docs_sync` и `maintenance.docs_check`.
- SDK methods для documentation operations.
- Seed добавляет collection `gitflic-wiki`, permissions `docs:*` и maintenance jobs.
- Wiki `18-docs-gitflic-wiki-operations.md`.

### Changed
- Workspace packages обновлены до `0.18.0-beta.1`.
- OpenAPI version обновлён до `0.18.0-beta.1` и дополнен `Docs` operations.



## [0.16.0] - 2026-06-17

### Added
- Рабочий слой Deployment & Release Operations без внешней веб-панели.
- Prisma migration `20260617151500_product_0150`.
- DB-модели `deployment_targets`, `deployment_checks`, `deployment_runs`, `release_artifacts`.
- Package `@cajeerbots/deployment`:
  - генерация `.env.production`;
  - validation production env;
  - генерация Nginx reverse proxy config;
  - генерация systemd units;
  - Docker Compose production readiness checks;
  - release manifest builder/validator.
- API `/api/deployment/*` для targets/checks/runs/env/nginx/systemd/release-artifacts.
- CLI `cajeer deployment`:
  - `targets:list`, `targets:set`;
  - `checks:run`, `checks:list`;
  - `env:generate`, `env:validate`;
  - `nginx:config`, `systemd:units`;
  - `release:manifest`.
- `docker-compose.prod.yml` с PostgreSQL, Redis, migration job, API, bot-runtime и worker.
- `.env.production.example`.
- `docker/nginx/cajeerbots.conf`.
- systemd unit templates для API, bot-runtime и worker.
- Scheduler handler `maintenance.deployment_readiness`.
- SDK methods для Deployment & Release Operations.
- Wiki `16-deployment-release-operations.md`.

### Changed
- Workspace packages обновлены до `0.16.0`.
- Runtime Dockerfiles переведены на non-root user `10001:10001`.
- Seed добавляет default deployment target `docker.production` и permissions `deployment:*`.

## [0.14.0] - 2026-06-17

### Добавлено

- Рабочий слой Backup/Restore & Storage Catalog.
- Таблицы `storage_objects`, `backup_artifacts`, `backup_restore_runs`.
- Package `@cajeerbots/backup` с backup bundle v1, checksum verification, local/S3 storage factory и community snapshot helpers.
- API `/api/storage/*`, `/api/backups/*`, `/api/communities/:communityId/backups`.
- CLI `cajeer storage` и `cajeer backup`.
- Worker `BackupRetentionWorker` для purge удалённых storage objects после retention window.
- SDK методы для storage objects, backup artifacts, verify и restore runs.
- Maintenance job `maintenance.backup_retention`.

### Изменено

- Версия проекта и workspace packages обновлена до `0.14.0`.
- `import-export` теперь отдаёт payload версии `0.14.0`.

## [0.12.0] - 2026-06-18

### Добавлено
- Рабочий DX DevTools слой: debug sessions, debug events, bot scenarios и scenario runs.
- Provider-update simulator для Telegram/VK/Discord без внешней веб-панели.
- Bot scenario runner с шагами `message`, `command`, `callback`, `form`, `wait`, `assert_outbound`.
- API `/api/devtools/*`, CLI `cajeer dev`, `cajeer devtools ...` и SDK-методы DevTools.
- Prisma migration `20260617121200_product_0120`.
- Seed-сценарий `system.help-smoke` и debug-команда `cajeer_debug`.

### Изменено
- Версия workspace packages обновлена до `0.12.0`.
- Import/export community теперь переносит bot scenarios.

## [0.11.0] - 2026-06-17

### Добавлено

- Рабочий DB-backed Job Scheduler & Maintenance layer.
- Таблицы `scheduled_jobs`, `scheduled_job_runs`, `maintenance_snapshots`.
- API `/api/jobs/*` для расписаний, ручного запуска, run history, queue summary и maintenance snapshots.
- Worker `SchedulerWorker` с lock, nextRunAt, run history и audit log.
- Built-in maintenance handlers для idempotency cleanup, Event API retention, stale processing retry, diagnostics snapshots и очистки render logs.
- CLI `cajeer jobs` для управления scheduled jobs.
- SDK методы для jobs/scheduler.
- Seed default maintenance jobs.

### Изменено

- Версия workspace packages обновлена до `0.11.0`.
- Worker теперь запускает scheduler worker вместе с outbox, extension runtime, bot outbound и Event API delivery workers.

Формат основан на [Keep a Changelog](https://keepachangelog.com/ru/1.1.0/), версия проекта следует SemVer.


## [0.10.0] - 2026-06-17

### Добавлено
- Рабочий Registry/Updates product-layer: registry sources, packages, versions, update plans и update history.
- Новый package `@cajeerbots/registry` с parser registry manifest, SemVer/range planner, integrity helpers и update candidate selection.
- Prisma migration `20260617101000_product_0100` с таблицами `registry_sources`, `registry_packages`, `registry_package_versions`, `update_plans`, `update_history`.
- API `/api/registry/*` для source management, sync, catalog browsing и установки modules/plugins из registry.
- API `/api/updates/*` для создания core/extension update plans, dry-run/apply и просмотра history.
- CLI `cajeer registry ...` и расширенный `cajeer update ...`.
- SDK methods для registry sources/packages/install и update plans/history.
- Registry JSON Schema 1.0 для GitFlic Registry/Releases manifest.
- Permissions: `registry:read`, `registry:write`, `registry:sync`, `updates:read`, `updates:plan`, `updates:apply`.

### Изменено
- Версия workspace packages обновлена до `0.10.0`.
- Extension install из registry теперь сохраняет `registrySourceId`, `registryPackageName`, `registryVersionId`.
- Seed добавляет permissions Registry/Updates и source `cajeer-official`.

## [0.9.0] - 2026-06-17

### Добавлено
- Рабочий Event API: durable event journal, topics, subscriptions, deliveries, replay и dead-letter queue.
- API `/api/events/*` для публикации событий, управления topics/subscriptions, просмотра journal и повторной доставки.
- Worker `EventApiDeliveryWorker` для доставки event subscriptions в `outbox`, `webhook_endpoint`, `extension_hook` или `log`.
- Prisma migration `20260617090900_product_090` с таблицами `event_topics`, `event_records`, `event_subscriptions`, `event_subscription_deliveries`, `event_dead_letters`.
- CLI-команда `cajeer events` для publish/replay/subscriptions/deliveries/dead-letter.
- SDK methods для Event API.
- Event API permissions: `event_api:read`, `event_api:write`, `event_api:publish`, `event_api:replay`.

### Изменено
- Incoming signed webhooks теперь дополнительно пишутся в durable event journal и создают deliveries для Event API subscriptions.
- Import/export community переносит Event API topics и subscriptions.
- Worker запускает outbox, extension runtime, bot outbound и event-api delivery loop.

## [0.8.0] - 2026-06-17

### Добавлено
- Рабочий Message Core product-layer: locale catalogs, provider-aware button layouts, form definitions/submissions и render logs.
- Prisma migration `20260617080800_product_080` с таблицами `locale_catalogs`, `message_button_layouts`, `message_form_definitions`, `message_form_submissions`, `message_render_logs`.
- API `/api/communities/:communityId/message-core/*` для локализации, кнопок, форм, form submissions, preview/render и журнала рендеров.
- Provider-aware renderer в `@cajeerbots/message-core`: Telegram inline keyboard, VK callback keyboard, Discord components.
- Валидация форм без внешней панели: `text`, `number`, `boolean`, `select`, `multiselect`, required/min/max/pattern/options.
- CLI `cajeer message-core ...`: `catalog:list/set`, `buttons:list/set`, `forms:list/set/submit`, `render`.
- SDK методы для Message Core: locale catalogs, button layouts, forms, submissions, render и render logs.
- Import/export community теперь переносит locale catalogs, button layouts и message forms.
- Seed добавляет системный catalog, layout `system.main` и форму `support.request`.

### Изменено
- Версия workspace packages обновлена до `0.8.0`.
- Bot runtime теперь сохраняет render logs и передаёт buttons в outbound delivery.
- Provider senders теперь отправляют кнопки нативно: Telegram `reply_markup`, VK `keyboard`, Discord `components`.
- Runtime responses больше не добавляют кнопки текстом, если provider поддерживает native buttons.
- Добавлены scopes `message_core:read` и `message_core:write`.

### Исправлено
- Убран дублированный `@@map("admin_accounts")` в Prisma schema.

## [0.7.0] - 2026-06-17

### Добавлено
- Рабочий Bot Runtime MVP: heartbeat/status в БД, journal входящих provider updates и journal исходящих bot messages.
- Prisma migration `20260617070700_product_070` с таблицами `bot_runtime_statuses`, `bot_inbound_updates`, `bot_outbound_messages`.
- Webhook-mode HTTP server в `bot-runtime`: `/runtime/health`, `/runtime/webhooks/:accountId`, `/runtime/webhooks/:provider/:accountId`.
- Нормализация Telegram/VK/Discord webhook payloads в общий Interaction Core pipeline.
- Provider senders для Telegram `sendMessage`, VK `messages.send`, Discord channel messages.
- API `/api/communities/:communityId/bot-runtime/*` для status, inbound updates, outbound messages, retry и webhook URL.
- CLI `cajeer runtime status`, `inbound:list`, `outbound:list`, `outbound:retry`, `webhook-url`.
- SDK методы `botRuntimeStatus`, `botInboundUpdates`, `botOutboundMessages`, `retryBotOutboundMessage`, `botWebhookUrl`.

### Изменено
- Версия workspace packages обновлена до `0.7.0`.
- Bot adapters теперь записывают входящие события и статусы исходящих ответов в БД.
- Runtime config дополнен `BOT_WEBHOOK_*`, `BOT_RUNTIME_HEARTBEAT_MS`, `BOT_RUNTIME_STALE_MS`, `VK_CALLBACK_CONFIRMATION`.
- Добавлены scopes `bot_runtime:read` и `bot_runtime:write`.

### Исправлено
- Webhook mode больше не является декларативной настройкой: bot-runtime поднимает HTTP endpoint для provider callbacks.

## [0.6.0] - 2026-06-17

### Добавлено
- Рабочий security hardening слой для административного доступа: admin accounts, password login, refresh sessions, TOTP 2FA и recovery codes.
- Prisma migration `20260617060600_product_060` с таблицами `admin_accounts`, `admin_sessions`, `two_factor_secrets`, `recovery_codes`, `rate_limit_violations`.
- API endpoints `POST /api/auth/admin/bootstrap`, `/login`, `/refresh`, `/logout`, `/password/change`, `/2fa/*`, `/sessions/*`, `/security/*`.
- Password hashing на PBKDF2-SHA256 с pepper, refresh-token rotation и audit log для login/logout/session/2FA/password событий.
- TOTP реализация без внешних зависимостей: secret generation, otpauth URI, verification window и recovery-code fallback.
- Rate-limit telemetry в БД и `/api/security/rate-limit-violations`.
- CLI `cajeer auth admin:create/list`, `sessions:list/revoke`.
- SDK методы для admin login, refresh/logout, sessions, 2FA и security hardening.

### Изменено
- Версия workspace packages обновлена до `0.6.0`.
- Runtime config дополнен `PASSWORD_PEPPER`, `REFRESH_TOKEN_PEPPER`, `RECOVERY_CODE_PEPPER`, `TOTP_ISSUER`, `API_RATE_LIMIT_*`.
- `GET /api/auth/me` теперь возвращает данные admin account для JWT actor type `user`.
- Исправлена ошибка Prisma schema с дублированным объявлением `ExtensionRuntimeLog`.

### Безопасность
- В production обязательны отдельные peppers для password, refresh token и recovery codes.
- Refresh tokens хранятся только в HMAC-hash виде и ротируются при каждом refresh.
- Recovery codes показываются только один раз при включении/ротации 2FA и хранятся только как hash.

## [0.5.0] - 2026-06-17

### Добавлено
- Рабочий Extension Runtime MVP: permission grants, runtime events, worker execution, extension storage, config history и runtime logs.
- Prisma migration `20260617050500_product_050` с таблицами `extension_permission_grants`, `extension_runtime_events`, `extension_storage_items`, `extension_runtime_logs`.
- Новый package `@cajeerbots/extension-runtime` с DB-backed queue, local entrypoint loader и execution context.
- Extension SDK расширен: `handleEvent`, typed event envelope, logger, events publish/enqueueHook и key/value storage.
- API endpoints для grants/revoke, config, events, retry, storage и logs расширений.
- Worker теперь запускает outbox worker и extension runtime worker.
- Hooks автоматически ставятся в очередь для `webhook.received`, `interaction.handled`, `interaction.failed`, `interaction.event`.
- CLI `cajeer extension install/list/enable/disable/permissions:*/event:*/storage:*`.
- Example extension теперь реально обрабатывает hooks, пишет storage и публикует outbound event.

### Изменено
- Версия workspace packages обновлена до `0.5.0`.
- Enable расширения проверяет, что permissions из manifest выданы через grants.
- Runtime config дополнен `EXTENSIONS_ROOT` и `EXTENSION_RUNTIME_ENABLED`.
- OpenAPI и SDK дополнены endpoints extension runtime.

### Безопасность
- Permissions расширения не считаются выданными автоматически: включение блокируется до grant/revoke workflow, если не использован `autoGrant`.
- Runtime logs и config history не хранят plain-text секреты сами по себе; секреты должны передаваться через encrypted secrets store.

## [0.4.0] - 2026-06-17

### Добавлено
- Рабочий Interaction Core product-layer: команды, меню, callback actions, conversation flows и журнал interaction events.
- API `/api/communities/:communityId/interactions/*` для управления bot-интерфейсами без внешней панели.
- Runtime-диспетчер bot interactions: Telegram/VK/Discord теперь читают команды из БД, рендерят message templates и пишут interaction events.
- Prisma migration `20260617040400_product_040` с таблицами `interaction_commands`, `interaction_menus`, `interaction_callback_actions`, `conversation_flows`, `interaction_events`.
- CLI `cajeer interactions ...` для создания/list команд, меню, conversations и просмотра событий.
- SDK-методы для команд, меню, callbacks, conversations и interaction events.

### Изменено
- Seed создаёт базовые команды `start`, `status`, `help`, главное меню и новые scopes `interactions:read/write`.
- Import/export community теперь включает commands, menus, callback actions и conversation flows.
- Bot-runtime больше не держит команды только в коде: базовый runtime поведение настраивается через БД.

## [0.3.0] - 2026-06-17

### Добавлено
- Encrypted secrets store на AES-256-GCM: API `GET|POST /api/secrets`, `PUT/DELETE /api/secrets/:key`, `POST /api/secrets/:key/rotate`, `GET /api/secrets/:key/value` с отдельным scope `secrets:reveal`.
- Prisma migration `20260617030300_product_030` с таблицами `secrets` и `secret_history`.
- Runtime config API: `GET /api/config/validate`, `GET /api/config/summary`, `GET /api/config/env` с redaction секретов.
- Import/export API для community: экспорт users/settings/roles/bot accounts/message templates и импорт с `dry-run`/`apply`.
- CLI-команды `cajeer config validate`, `cajeer config summary`, `cajeer secrets list/set/get/delete`, `cajeer community export/import`.
- `cajeer bot add --token`: токен сохраняется в encrypted secrets store, в bot account пишется `secret:<key>`.
- Bot runtime теперь загружает активные bot accounts из БД и резолвит `secret:<key>` / `env:<NAME>` tokenRef.
- SDK-методы для config, secrets и import/export.

### Изменено
- Версия workspace packages обновлена до `0.3.0`.
- Telegram/VK/Discord adapters больше не завязаны только на env-токены; env используется как fallback.
- `.env.example` дополнен `SECRETS_ENCRYPTION_KEY` и `IMPORT_EXPORT_MAX_BYTES`.
- Seed дополняет permissions scopes для secrets/config/import-export.

### Безопасность
- Secret values хранятся только в зашифрованном виде: ciphertext, iv, authTag, version.
- История ротации secret сохраняется без plain-text значения.
- Доступ к расшифровке отделён отдельным permission scope `secrets:reveal`.

## [0.2.0] - 2026-06-17

### Добавлено
- Рабочая авторизация API: bootstrap JWT через `POST /api/auth/token`, API keys через `POST /api/auth/api-keys`, отзыв ключей, scopes и `GET /api/auth/me`.
- Реальный `ScopedAuthGuard` для NestJS: JWT Bearer, `x-api-key`, bootstrap admin token, проверка scopes.
- Управление пользователями community: создание, чтение, обновление, назначение/снятие ролей.
- Управление ролями и permissions: список permissions, создание ролей, замена scopes роли.
- Управление bot accounts для Telegram, VK и Discord через API и CLI.
- Управление message templates: upsert, список, получение, render с переменными.
- Outbox API: просмотр сообщений, recent deliveries, ручной retry.
- Webhook delivery records: отдельные записи доставки по каждому endpoint, статусы, попытки, HTTP status, response body, last error.
- Prisma migration `20260617020200_product_020`.
- CLI-команды `cajeer auth token`, `cajeer auth api-key:create`, `cajeer bot add`, `cajeer bot list`.
- SDK-методы для auth, users, roles, bot accounts, message templates и outbox.

### Изменено
- Версия всех workspace packages обновлена до `0.2.0`.
- Worker outbox теперь не просто помечает message delivered/failed, а доставляет по endpoint delivery records с backoff и dead-state.
- Controllers переведены с простого admin-token guard на scoped auth.
- Seed создаёт реальные scopes, роли owner/admin и базовые message templates.
- OpenAPI обновлён под новые product endpoints.
- `PrismaService` стал NestJS injectable service с lifecycle hooks.

### Безопасность
- API keys хешируются через HMAC-SHA256 с `API_TOKEN_PEPPER`; raw token возвращается только один раз.
- JWT подписываются HS256 через `JWT_SECRET`, имеют `exp`, `iat`, scopes и principal type.
- Все важные изменения пишутся в audit log с actor id/type.

## [0.1.1] - 2026-06-17

### Добавлено
- Первый рабочий API слой: health, diagnostics, communities, settings, extensions, webhooks, webhook endpoints, audit.
- Signed payloads, idempotency и outbox enqueue.
- Worker доставки outbox events.
- CLI install/doctor/generate/extension validate/update check.
