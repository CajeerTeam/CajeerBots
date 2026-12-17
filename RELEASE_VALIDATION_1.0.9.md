# CajeerBots 1.0.9 — Bot Management: проверка production-кода

## Исходная версия и объём изменений

База: **1.0.8 Console Core**. Версия 1.0.9 расширяет *действующую* Management Console, а не создаёт независимый набор фиктивных CRUD-страниц. Backend использует существующие `BotAccount`, `Secret`, `BotRuntimeStatus` и `AuditLog` модели. В миграции нет новой таблицы.

## Реальные операции

- **Подключение:** `POST /api/communities/:communityId/bot-accounts/connect` (`provider`, `mode`, `token`, для VK — `externalId`). Проверка у провайдера -> создание AES-256-GCM secret + выключенного bot account + audit в одной транзакции. Возвращает данные бота без `token` и `tokenRef`.
- **Ротация:** `POST /api/communities/:communityId/bot-accounts/:id/credentials` (`token`). Повторная проверка идентификатора существующего бота, условное обновление ссылки и удаление *только* старого отдельного секрета, которым больше не пользуются.
- **Управление:** штатные `PATCH :id` и `POST :id/enable|disable` с уже действующим RBAC.
- **Диагностика:** существующие `GET /bot-runtime/status` и `GET /bot-runtime/accounts/:id/webhook-url`, реальные heartbeat/stale/error.

Console BFF разрешает строго указанные мутации и проверяет Origin, HttpOnly-сессию и refresh-bound CSRF. Для действий с токенами действующий backend дополнительно требует полномочий platform administrator. API сохраняет audit action и не возвращает plaintext credentials.

## Provider acceptance

1. Telegram: **getMe** с действующим токеном; сверить bot ID и username. Неверный токен не создаёт строк в PostgreSQL.
2. VK: **groups.getLongPollServer** для polling или **groups.getCallbackServers** для webhook с group ID. Отсутствие прав на режим блокирует подключение. Для webhook нужно отдельно настроить Callback API в VK.
3. Discord: **/users/@me** с Bot authorization и `bot=true`. Запуск Gateway через режим polling.
4. Новые аккаунты выключены до явного включения; после enable runtime должен сообщить новый running heartbeat.
5. Ротация должна сохранить прежний bot account ID и externalId, сменить secret reference, без перезапуска других ботов; при попытке подмены identity запрос отклоняется.

## Доступные локальные проверки

```bash
node --experimental-strip-types --test apps/api/src/modules/bot-accounts/provider-identity.test.mjs apps/console/scripts/console.test.mjs
node --test scripts/stable.test.mjs scripts/core-acceptance.test.mjs scripts/release-automation.test.mjs
```

## Обязательные production / CI проверки (при наличии Node, pnpm, PostgreSQL и Docker)

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm prisma:deploy
pnpm test:console-core
pnpm test:bot-management
pnpm test:e2e
```

E2E `apps/api/src/modules/bot-accounts/bot-management.e2e-spec.ts` создаёт реальные записи PostgreSQL и проверяет шифрование, аудит, ротацию и tenant isolation; внешние provider API в нём предсказуемо имитируются. Публичный GA **не подтверждается** этим набором без реального provider smoke, полного Docker production rehearsal и security/release gates.

## Обновление с 1.0.8

При обновлении создать резервную копию и выполнить штатный `instance:upgrade` или проверенный `ga:upgrade` согласно текущему deployment. В `prisma/migrations/20261218000400_bot_management/migration.sql` обновляются **только** неизменённые штатные maintenance-задания 1.0.8 → 1.0.9, пользовательские задания сохраняются. Release rehearsal требует exact baseline 1.0.8 commit и успешные upgrade, restore, сохранность данных, новые записи и load/drain; `RELEASE_ED25519_PRIVATE_KEY` и CI evidence нужны для подписанного релиза.

Не передавайте plaintext bot token в логи, CLI arguments, скриншоты или test output; для Console при production обязателен HTTPS и `SECRETS_ENCRYPTION_KEY`.
