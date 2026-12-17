# Observability / Production Diagnostics

CajeerBots 1.0.6 использует действующий слой наблюдаемости для production-эксплуатации.

## Что входит

- `observability_metric_samples` — журнал метрик runtime, очередей, delivery, scheduler, backups и diagnostics.
- `observability_probes` — DB-backed проверки PostgreSQL, Redis TCP, произвольного TCP target и local storage.
- `observability_alert_rules` — правила с операторами `gt/gte/lt/lte/eq/neq`.
- `observability_incidents` — открытые и закрытые инциденты.
- `observability_alert_events` — история срабатываний и ручного/автоматического восстановления.

## Worker

`ObservabilityWorker` запускается в `apps/worker` и регулярно выполняет:

1. сбор snapshot-метрик;
2. due probes;
3. evaluation alert rules;
4. запись incidents при срабатывании правил;
5. auto-resolve, если метрика вернулась в норму.

Переменные окружения:

```env
OBSERVABILITY_WORKER_INTERVAL_MS=30000
OBSERVABILITY_RETENTION_DAYS=14
OBSERVABILITY_PROBE_BATCH_SIZE=20
```

## CLI

```bash
cajeer observability summary
cajeer observability collect
cajeer observability samples:list --metric outbox.dead
cajeer observability probes:set --code database.default --title "PostgreSQL primary" --type database
cajeer observability probes:run database.default
cajeer observability alerts:set --code outbox.dead.nonzero --title "Dead outbox" --metric outbox.dead --threshold 1
cajeer observability alerts:evaluate
cajeer observability incidents:list --status open
cajeer observability incidents:resolve alert.outbox.dead.nonzero --reason "Очередь очищена"
```

## Production Prometheus exporter (1.0.6)

`GET /api/system/metrics` возвращает Prometheus 0.0.4 text exposition с
накопительными `cajeer_http_requests_total`,
`cajeer_http_request_duration_seconds` и `cajeer_api_ready` плюс стандартные
Node.js/process gauges. Метрики регистрируются **один раз при старте**, а не
при каждом scrape. Идентификаторы сообществ, пути с конкретными ID, bot
credentials и query parameters никогда не используются как метки.

Endpoint защищён существующим `ScopedAuthGuard` и scope `system:read`.
В Prometheus используйте отдельный отзываемый API-ключ с разрешением
`system:read`, храните его в `credentials_file`, не переносите bootstrap
admin token в конфигурацию мониторинга. API Compose опубликован только на
`127.0.0.1`; внешний Prometheus подключайте через защищённую сеть/туннель.

Пример проверки с локальной машины:

```bash
curl --fail -H "x-api-key: $CAJEER_METRICS_KEY" \
  http://127.0.0.1:3000/api/system/metrics
```

Пороговые incident rules теперь соблюдают `durationSeconds`, свежесть
измерений (`OBSERVABILITY_MAX_SAMPLE_AGE_SECONDS`, по умолчанию 120)
и отсутствие разрывов в данных. Устаревший сигнал не снимает открытый
инцидент; кратковременный всплеск не создаёт ложное устойчивое срабатывание.

## Backups и эксплуатационная нагрузка

После того как установлен точный подписанный production-образ и создан приватный
внешний каталог резервных копий (0700), запускайте от имени оператора с
доступом к Docker:

```bash
pnpm instance:backup:rotate mybots /etc/cajeerbots/production.env \
  cajeerbots:1.0.6 /srv/cajeerbots-backups 7
pnpm instance:verify /srv/cajeerbots-backups/backup-YYYYMMDDTHHMMSSZ-XXXXXXXXXXXX
```

Операция **offline**: останавливает writers и Redis, выполняет pg_dump,
архивирование Redis/storage/extensions и проверку контрольных сумм,
затем пытается запустить сервисы даже при сбое backup. Удаление старых
копий допускается только после успешной проверки новой копии и запуска
сервисов. При неудачном restart ошибка выводится, старые копии сохраняются.
Каталог содержит файл env и должен быть защищён/зашифрован на уровне
хранилища. Планировщик cron/systemd timer можно настроить на запуск этой
команды во время согласованного окна простоя. Каталог должен находиться
за пределами репозитория и Docker build context.

**Restore drill:** восстановление выполняется только в отдельном свежем
Compose project через `pnpm instance:restore`, затем `pnpm instance:start`.
Не запускайте восстановление поверх работающей production-инсталляции.
Повторная проверка восстановленных данных и очередь после реального upgrade
являются обязательными фазами production rehearsal.

Изолированное staging HTTP-тестирование (не нагружать публичный production):

```bash
pnpm ops:load http://127.0.0.1:3000/api/health 1000 8 1500 10
```

Команда делает реальные запросы с ограниченной конкуренцией, проверяет
HTTP-статус и тело health, вычисляет p50/p95/p99, RPS и выставляет код
завершения 1 при ошибках или нарушении порогов. URL принудительно должен
указывать на loopback. Нагрузочный тест очередей/сохранности после аварии
worker остаётся в `rehearsal:production`.

**Ограничение:** snapshot-копии с downtime не обеспечивают непрерывное
RPO≤15 минут. Для такого RPO потребуется отдельная настройка PostgreSQL
WAL archiving/PITR и повторное доказательное восстановление.
