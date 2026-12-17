# CajeerBots 1.0.13 — Console Experience: проверка релиза

## Реальные изменения

- `apps/console/public/explorer.js`: поиск (включая кириллицу), фильтры, сортировка и пагинация уже полученных из API данных без браузерного постоянного хранения. Предельный размер страницы — 100 строк.
- `apps/console/public/app.js`: Dashboard с API health, реальными bot accounts, runtime heartbeat и observability incidents; поля с недоступными данными не маскируются нулём. Переходы к операциям работают через существующие маршруты.
- Web Console использует строго разрешённые GET-маршруты, backend RBAC, HttpOnly sessions, CSRF и проверку Origin. Секреты и значения настроек не попадают в сводки.
- `apps/console/public/styles.css`: адаптивность, доступные заголовки поиска, пагинация, фокус клавиатуры.

## Локальные проверки

```sh
node --test apps/console/scripts/experience.test.mjs
node --test apps/console/scripts/console.test.mjs apps/console/scripts/community.test.mjs apps/console/scripts/users-permissions.test.mjs apps/console/scripts/settings-operations.test.mjs
pnpm install --frozen-lockfile
pnpm build && pnpm typecheck && pnpm lint
pnpm test:console-experience
pnpm test:e2e
```

## Обязательный production acceptance

1. Запуск Playwright/Chromium browser E2E с реальным API и пользователями с разными permissions: логин/2FA, поиск/пагинация, смена сообщества, создание/ротация credentials, logout.
2. Docker Compose production deployment с профилем `console`, HTTPS, CSP и подтверждённым разграничением серверных secrets.
3. Проверка обновления **1.0.12 → 1.0.13** (бэкап → миграция → проверка данных → restore → повторная запись данных) с реальным PostgreSQL и очередями.
4. Реальные тестовые боты Telegram/VK/Discord, подтверждение состояния runtime и корректной индикации недоступности.
5. Проверенные SHA-256, подпись, исходный commit, SBOM, audit, production rehearsal и release workflow.

**Ограничение:** поисковые операции на клиенте не заменяют серверные query pagination и не обходят лимит ответа BFF. Не заявлять GA до выполнения всех проверок.
