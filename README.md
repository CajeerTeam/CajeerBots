# CajeerBots — 1.1.1

Русскоязычная self-hosted платформа для Telegram, VK и Discord. Версия 1.1.1 объединяет Production GA и Management Console: авторизация с 2FA, управление ботами, сообществами, участниками, ролями, настройками и секретами, а также рабочий Dashboard и диагностика через RBAC API. Релиз Production GA требует подтверждённого CI, rehearsal, восстановления и эксплуатационной приёмки. См. [RELEASE_VALIDATION_1.1.1.md](RELEASE_VALIDATION_1.1.1.md).

## Обязательный lockfile

Требуются Node.js **22.23.5**, pnpm **9.15.9**, PostgreSQL 17 и Redis 7. В репозитории зафиксирован `pnpm-lock.yaml`. Устанавливайте зависимости только с `pnpm install --frozen-lockfile`; не перегенерируйте lockfile при сборке релиза.


## Локальная установка и проверка

```bash
cp .env.example .env
# PostgreSQL и Redis на localhost
docker compose up -d --wait postgres redis
pnpm prisma:validate
pnpm build
pnpm prisma:deploy
pnpm prisma:seed
pnpm typecheck
pnpm lint
pnpm test
pnpm test:stabilization
pnpm test:security-hardening
pnpm test:runtime-reliability
pnpm test:release-automation
pnpm test:bot-management
pnpm test:community-management
pnpm test:e2e
```

`pnpm build` генерирует Prisma Client и компилирует workspace-пакеты в порядке зависимостей; `pnpm typecheck` проверяет их и исходники корня. Необходимые артефакты: `apps/api/dist/main.js`, `apps/bot-runtime/dist/main.js`, `apps/worker/dist/main.js`, `apps/cli/dist/main.js`. Команды запуска из корня:

```bash
pnpm start:api
# в других терминалах:
pnpm start:bot
pnpm start:worker
pnpm cajeer --version
```

`pnpm dev` запускает три собранных сервиса. При изменении исходников повторите `pnpm build`. Для полного тестового прогона используйте отдельную пустую БД, никогда production:

```bash
CAJEER_SMOKE_ISOLATED=1 pnpm smoke:runtime
```

Smoke поднимает отдельные процессы API, bot-runtime и worker на 3300/3301/3302, проверяет CLI и авторизацию, затем завершает сервисы. Не подключайте настоящие bot accounts к тестовой БД.

Production требует отдельного `SECRETS_ENCRYPTION_KEY`. При миграции ранее использовавшегося JWT-ключа см. [порядок переноса и ротации](RELEASE_VALIDATION_1.0.7.md).

## Production GA и ограниченный pilot

Для production используйте подписанные артефакты: `pnpm ga:deploy`, `pnpm ga:upgrade` (переход с 1.0.6) либо `pnpm pilot:deploy` / `pnpm pilot:upgrade` для ограниченного pilot. Не разворачивайте произвольные непроверенные образы. См. [порядок допуска, мониторинга и восстановления](RELEASE_VALIDATION_1.0.7.md).

Остановить pilot можно через `pnpm pilot:pause PROJECT ENV IMAGE`. Возобновление — `pnpm pilot:resume PROJECT ENV BUNDLE PUBLIC_KEY`; команда повторно проверяет подписанный комплект, установленный образ, конфигурацию, лимиты и состояние сервисов. При ошибке writers остаются остановленными.

## Docker Compose — тестовый стенд production

```bash
pnpm setup:production https://bots.example.org
# .env.production создаётся с правами 0600; при наличии файла команда откажется его перезаписывать.
docker compose --env-file .env.production -f docker-compose.prod.yml config --quiet
docker compose --env-file .env.production -f docker-compose.prod.yml build
docker compose --env-file .env.production -f docker-compose.prod.yml up -d --wait
```

Сервисы используют один образ `cajeerbots:1.1.1`. Сначала запускаются PostgreSQL и Redis, затем `migrate` выполняет `prisma migrate deploy` и идемпотентный seed. После успешной миграции запускается API, затем bot-runtime и worker. API и bot-runtime публикуются только на localhost. Worker health доступен внутри сети Compose.

```bash
curl --fail http://127.0.0.1:3000/api/health
curl --fail http://127.0.0.1:3101/runtime/health
docker compose --env-file .env.production -f docker-compose.prod.yml exec -T worker node -e "fetch('http://127.0.0.1:3102/worker/health').then(r=>process.exit(r.ok?0:1))"
docker compose --env-file .env.production -f docker-compose.prod.yml exec -T api node apps/cli/dist/main.js --version
```

При обновлении существующей инсталляции не создавайте новые секреты и не удаляйте volumes. Сохраните рабочие `DATABASE_URL`, `SECRETS_ENCRYPTION_KEY`, пароли и все ключи из прежнего `.env.production`. Сделайте резервную копию перед запуском миграций. Если использовались порт 3001 и старые имена переменных, приведите их к текущему конфигу; проверьте nginx. Исторические SQL-миграции не изменены.

## Операционные требования перед объявлением GA

- Настройте уникальные webhook credentials, HTTPS и проведите полный прогон Stable перед публикацией. См. [порядок обновления и проверки](RELEASE_VALIDATION_1.0.7.md).
- Полный build, Prisma migrate deploy, E2E, Compose, реальное восстановление и SLO требуют выполнения в целевой инфраструктуре; этот исходный патч не является доказательством публичного GA.
- Для production поддерживается PostgreSQL, Redis и локальное хранилище как базовый профиль проверки. Альтернативные драйверы и масштабирование не подтверждены этим релизом.

Лицензия: [Apache-2.0](LICENSE), [NOTICE](NOTICE). Вопросы разработки: dev@cajeer.ru, безопасность: security@cajeer.ru.

## Production rehearsal

`pnpm rehearsal:production BASELINE_IMAGE TARGET_IMAGE REPORT [COUNT] [CONCURRENCY] PATCH_BASELINE_IMAGE PREVIOUS_106_IMAGE` запускает отдельные Compose-проекты, проверяет фактический upgrade RC6, 1.0.0 и 1.0.6 → 1.0.7, восстановление данных и новые записи после обновления. Требуется `CAJEER_REHEARSAL_ISOLATED=1`. Операции полного backup/restore: `pnpm instance:backup`, `instance:verify`, `instance:restore`, `instance:start`, `instance:upgrade`. См. [руководство](RELEASE_VALIDATION_1.0.7.md).

## Management Console (1.1.1)

Панель доступна по `https://<ваш-домен>/console/` после настройки HTTPS reverse proxy. В 1.1.1 команды `ga:deploy`, `ga:upgrade`, `ga:resume` и `instance:start` (для образа 1.1.1) **автоматически** запускают и проверяют Console; для прямого `docker compose up` по-прежнему необходимо указать `--profile console`. Проверка готовности: `GET /console/health` (200 только при доступном API и собранных frontend assets). Пример production конфигурации: `docker/nginx/cajeerbots.conf`. В development допускается `http://127.0.0.1:4173/console/`. Полная процедура: [RELEASE_VALIDATION_1.1.1.md](RELEASE_VALIDATION_1.1.1.md).


## Management Console: управление ботами (1.1.1)

Веб-консоль работает в профиле `console` с HTTPS через production reverse-proxy. После входа перейдите в раздел **Боты**, выберите сообщество, провайдера и режим, введите настоящий bot token. **VK** также требует числовой ID сообщества. API проверяет токен в Telegram/VK/Discord, создаёт **выключенный** аккаунт и сохраняет токен в зашифрованном Secret Store; новый токен никогда не возвращается клиенту. Затем нажмите «Включить» и проверьте состояние Bot Runtime. Переподключение при изменении credentials выполняет работающий reconciler.

Для режима webhook скопируйте URL из карточки бота и выполните необходимые настройки callback/webhook **на стороне провайдера**. На стороне VK должны быть выданы права на Callback API либо Long Poll (в зависимости от режима); Discord Gateway использует `polling`. Только platform admin с `bot_accounts:write` вправе управлять credentials; проверка прав проводится в backend, не в JavaScript. Для отображения heartbeat необходим `bot_runtime:read`.

Ручная проверка в отдельной тестовой инсталляции: `pnpm test:bot-management`, `pnpm test:e2e`, затем добавить бота, включить его, получить живой heartbeat, заменить token и подтвердить переподключение без рестарта остальных ботов. По умолчанию Telegram/VK/Discord настоящие токены в CI не передаются. Детали — [RELEASE_VALIDATION_1.1.1.md](RELEASE_VALIDATION_1.1.1.md).

## Management Console: Settings & Operations (1.1.1)

Разделы `/console/settings`, `/console/secrets`, `/console/diagnostics` работают с существующими API. Console не читает значения secrets и не раскрывает audit metadata. Запись настроек и ротация secrets проходят через RBAC, CSRF, Origin и серверный аудит. Проверки: `pnpm test:settings-operations`. Порядок приёмки — `RELEASE_VALIDATION_1.1.1.md`.

## OpenAI Integration (1.1.1)

Responses API: `/api/ai/config`, `/api/ai/responses`, `/api/ai/test`, `/api/ai/usage`; Console: `/console/ai`. Store the provider key as encrypted secret `openai.api_key` via Console > Secrets; grant only `ai:use` / `ai:manage` to intended admins. See [RELEASE_VALIDATION_1.1.1.md](RELEASE_VALIDATION_1.1.1.md). Full GA qualification requires external CI and provider acceptance.
