# CajeerBots Roadmap — Production GA & Management Console

Текущая версия исходников: **1.1.0**. Код Production GA и Management Console подготовлен; статус публичного релиза подтверждается только после успешных обязательных CI, Chromium, PostgreSQL и Docker rehearsal с подписанными артефактами и эксплуатационными испытаниями. Один ZIP-патч сам по себе не подтверждает GA.

| Версия | Этап | Результат |
|---|---|---|
| 1.0.7 | Production GA infrastructure | Подписанные артефакты и GA cutover |
| 1.0.8 | Console Core | Сессии, 2FA, навигация, CSRF |
| 1.0.9 | Bot Management | Telegram/VK/Discord, encrypted credentials, lifecycle |
| 1.0.10 | Community Management | Создание, редактирование, tenant isolation |
| 1.0.11 | Users & Permissions | Администраторы, пользователи, роли и сессии |
| 1.0.12 | Settings & Operations | Настройки, секреты, аудит, диагностика |
| 1.0.13 | Console Experience | Dashboard, поиск, фильтры, UX |
| 1.0.14 | Management Console Acceptance | HTTP/Chromium и PostgreSQL acceptance в rehearsal |
| **1.1.0** | **Production GA & Management Console** | **Managed Console lifecycle, live readiness и обязательный GA release gate** |

Текущая Console выполняет поиск и пагинацию над ограниченными серверным RBAC наборами записей в браузере; для крупных объёмов потребуется отдельная серверная пагинация. Релиз 1.1.0 не вводит неподтверждённое SLA/производительность, а предоставляет исполняемые gate-проверки.

См. [RELEASE_VALIDATION_1.1.0.md](RELEASE_VALIDATION_1.1.0.md).
