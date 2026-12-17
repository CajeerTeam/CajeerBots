# Roadmap CajeerBots до production

Текущая исходная версия: `1.0.9`. Целевой патч: `1.0.11` — Community Management. Веб-панель должна пройти отдельные browser/security и production приёмочные испытания.

| Релиз | Работы | Критерий допуска |
|---|---|---|
| 1.0.0-rc.2 | Воспроизводимая сборка, миграции, запуск API/bot/worker/CLI | Подлинный lockfile, зелёный CI, clean install и upgrade PostgreSQL, Compose healthy |
| 1.0.0-rc.3 | Security & Reliability | Проверка provider webhook signatures, community-aware RBAC, SSRF, Redis rate limiting, атомарный захват задач и retry только неуспешных deliveries |
| 1.0.0-rc.4 | Product Completion | Полноценные commands/menus/callbacks/forms, signed extensions install/update/rollback, CLI/SDK parity |
| 1.0.0-rc.5 | Production Rehearsal | Сквозные и нагрузочные тесты, clean install, upgrade, logical backup/restore (PITR — отдельный эксплуатационный допуск), failure tests |
| 1.0.0-rc.6 | Release Hardening | Security review, SBOM, подписанные артефакты, compatibility и эксплуатационные инструкции |
| 1.0.1 | Stable / limited production | Ограниченный pilot, мониторинг и rollback |
| 1.0.2 | Stable Core Acceptance | Clean install, upgrade 1.0.1, восстановление, регрессии ядра и подписанный release gate |
| 1.0.3 | Security Hardening | RBAC без эскалации, scoped-tenant isolation, атомарность аудита и секретов, тесты безопасности |
| 1.0.4 | Runtime Reliability | Provider reconnect, durably fenced outbound delivery, bounded retry/dead-letter and rate-limit handling |
| 1.0.5 | CI/CD & Release Automation | Signed release publication and exact tested-image promotion |
| 1.0.6 | Production Operations | Monitoring, verified backup rotation and load acceptance |
| 1.0.7 | Production GA | Проверяемый релиз, безопасное развёртывание/обновление и обязательные эксплуатационные допуски |
| 1.0.8 | Console Core | Авторизация, HttpOnly cookie BFF, dashboard, сообщества, сессии, профиль, Docker и CSRF. |
| 1.0.9 | Bot Management | Проверка токенов, ротация credentials, управление ботами и runtime. |
| **1.0.11** | **Community Management** | **Рабочие формы создания и редактирования, tenant selection, связанные боты, участники, настройки, права и тесты.** |

Проверки и оставшиеся блокеры: [RELEASE_VALIDATION_1.0.11.md](RELEASE_VALIDATION_1.0.11.md). Не публиковать публичный GA без реальных эксплуатационных доказательств, нагрузочной приёмки и подтверждения восстановления.

