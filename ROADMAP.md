> 1.0.14 Management Console Acceptance: source patch implemented; full production evidence requires CI, Chromium, PostgreSQL and Docker rehearsal.

# CajeerBots Roadmap

Текущая версия исходников: `1.0.13` — **Console Experience** (стадия проверки, production release требует полного CI и rehearsal).

| Версия | Этап | Результат |
|---|---|---|
| 1.0.7 | Production GA | GA deployment и release-gates |
| 1.0.8 | Console Core | Browser sessions, navigation, auth |
| 1.0.9 | Bot Management | Проверка токенов провайдеров, боты и runtime |
| 1.0.10 | Community Management | Community CRUD, tenant selector |
| 1.0.11 | Users & Permissions | Администраторы, пользователи, роли, сессии |
| 1.0.12 | Settings & Operations | JSON-настройки, секреты, диагностика и аудит |
| **1.0.13** | **Console Experience** | **Рабочий Dashboard с Bot Runtime и инцидентами; поиск, фильтры, сортировка, пагинация и адаптивный UX** |
| 1.1.0-rc.1 | Management Console Acceptance | Полный browser E2E, PostgreSQL, Docker и production rehearsal |
| 1.1.0 | Management Console GA | Проверенный подписанный production-релиз |

Поиск и пагинация в 1.0.13 выполняются на **полученных из действующего API** результатах в памяти браузера; это не серверная пагинация и не средство расширения прав. Существующий backend RBAC остаётся обязательным для каждого запроса. Для крупных наборов данных необходима отдельная серверная пагинация API в будущем релизе.

См. [RELEASE_VALIDATION_1.0.13.md](RELEASE_VALIDATION_1.0.13.md).
