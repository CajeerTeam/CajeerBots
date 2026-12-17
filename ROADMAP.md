# CajeerBots Roadmap

Текущая исходная версия: `1.0.11`. Целевой патч: `1.0.12` — Settings & Operations.

| Версия | Этап | Результат |
|---|---|---|
| 1.0.7 | Production GA | GA deployment и release-gates (публичный GA только после приёмки) |
| 1.0.8 | Console Core | Browser sessions, navigation, auth |
| 1.0.9 | Bot Management | Подключение и управление ботами |
| 1.0.10 | Community Management | Community CRUD, tenant selector |
| 1.0.11 | Users & Permissions | Администраторы, пользователи, роли, сессии |
| **1.0.12** | **Settings & Operations** | **JSON-настройки и история; секреты без reveal; диагностика, probes, инциденты и аудит** |
| 1.0.13 | Console Experience | UX, производительность, доступность |
| 1.1.0 | Management Console GA | Browser E2E, production rehearsal, выпуск |

Рабочие операции 1.0.12 подтверждаются HTTP-регрессионными тестами; полноценная production-приёмка требует PostgreSQL E2E, сборки и Docker rehearsal. См. [RELEASE_VALIDATION_1.0.12.md](RELEASE_VALIDATION_1.0.12.md).
