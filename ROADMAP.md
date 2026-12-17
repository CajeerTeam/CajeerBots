# CajeerBots Roadmap — AI Assistant (1.1.0 → 1.2.0)

| Версия | Этап | Результат |
|---|---|---|
| 1.1.0 | Production GA & Management Console | Исходная версия с веб-панелью |
| **1.1.1** | **OpenAI Integration** | **Responses API, зашифрованный ключ, allowlist моделей, тест подключения, учёт токенов** |
| 1.1.2 | AI Conversations | Сессии чата, история и streaming |
| 1.1.3 | Project Context & Knowledge | Проектная документация и RAG |
| 1.1.4 | Administrator AI Assistant | Диагностика, разрешённые системные инструменты |
| 1.1.5 | Developer AI Assistant | SDK, API, код и документация |
| 1.1.6 | AI Security & Governance | Tenant isolation, бюджеты, quotas, redaction |
| 1.1.7 | AI Reliability & Observability | Отказоустойчивость, метрики, мониторинг |
| 1.2.0-beta.1 | AI Integration | Сквозная интеграция подсистем |
| 1.2.0-rc.1 | AI Acceptance | E2E, security, Docker rehearsal |
| 1.2.0 | AI Assistant GA | Проверенный подписанный production-релиз |

**1.1.1** содержит рабочие одноразовые вызовы Responses API, но не заявляет историю диалогов/инструменты, которые планируются отдельно. Подтверждение production-готовности требует полных CI, PostgreSQL, Docker и реального контролируемого запроса с OpenAI API key.

См. [RELEASE_VALIDATION_1.1.1.md](RELEASE_VALIDATION_1.1.1.md).
