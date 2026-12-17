# CajeerBots 1.0.12 — Settings & Operations — Release Validation

Статус: **код подготовлен; GA/production acceptance ещё не подтверждён**. Исходная версия: 1.0.11. Применяйте патч к полному дереву исходников 1.0.11, а не к другому релизу.

## Реальные операции

- `/console/settings`: список только ключей, получение отдельного JSON-значения по запросу, history без oldValue/newValue, создание и изменение с причиной через существующий PostgreSQL transaction (`setting + history + audit`). Управление ограничено scopes `settings:read` / `settings:write` и community tenant.
- `/console/secrets`: создание encrypted secret, просмотр безопасных метаданных, история ротаций, замена credential через существующее хранение AES-256-GCM. **Reveal отсутствует** в gateway; POST создания возвращает 409 при повторном ключе, ротация не создаёт отсутствующий секрет. Требуются `secrets:read` / `secrets:write`.
- `/console/diagnostics`: фактические health, system diagnostics, observability summary, incidents, probes, запуск проверки и сбор метрик через существующий backend с аудитом. Отдельно `audit:read` показывает только action, actor, resource, time (без metadata).
- Браузерные mutation запросы требуют HttpOnly cookie session, актуальный refresh-bound CSRF, same-origin; console proxy разрешает только конкретные пути. Каждую операцию авторизует существующий серверный RBAC.

## CI / проверка

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm prisma:deploy
pnpm test:settings-operations
pnpm test:security-hardening
pnpm test:users-permissions
pnpm test:console-core
pnpm test:e2e
```

Дополнительно в отдельном staging пройти живой браузерный сценарий: вход с 2FA, смена JSON-настройки и история, создание секрета, отказ повторного создания, ротация без reveal, отказ при недостаточном RBAC, диагностика PostgreSQL/Redis и запускающийся probe. Убедиться, что ни login/refresh токен, ни secrets не попадают в логи или ответы Console.

## Проверка обновления 1.0.11 → 1.0.12

- В production rehearsal указать **точный immutable SHA исходников 1.0.11** (`previous_111_sha` в workflow), загрузить обе реально собранные версии, выполнить baseline load, backup, остановку worker, upgrade, проверку данных, PostgreSQL maintenance jobs и новые операции после обновления.
- В новой миграции `20261218000700_settings_operations` меняется только поле версии штатных заданий, payload которых **точно** совпадает с предыдущим штатным шаблоном; пользовательские job payload/периоды не трогаются.
- Развёртывать лишь подписанный образ после green CI/rehearsal и recovery test.

## Ограничения

В текущем окружении нет установленного pnpm/Prisma и Docker. HTTP gateway тестирует настоящие HTTP запросы к тестовому API-серверу (без фиктивных кнопок), но не подтверждает реальную работу PostgreSQL, Redis, браузера и внешних провайдеров. **Production-ready и опубликованный GA не заявляются, пока эти проверки не пройдены в CI и staging.**
