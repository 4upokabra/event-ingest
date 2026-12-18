# event-ingest

[![CI](https://github.com/4upokabra/event-ingest/actions/workflows/ci.yml/badge.svg)](https://github.com/4upokabra/event-ingest/actions/workflows/ci.yml)

Сервис принимает события (postback-и о просмотрах видео и клики трекинга) и складывает их в ClickHouse для аналитики. Важно три вещи:
- быстро ответить клиенту, не трогая базу;
- не потерять событие, даже если ClickHouse лежит;
- не записать одно и то же событие дважды.

**Стек:** Python 3.12, FastAPI, gunicorn + uvicorn, Redis Streams, ClickHouse, Nginx, Prometheus, Grafana, Docker Compose, k6.

## Архитектура

```mermaid
flowchart LR
    P[Партнёры / трекер] -->|POST /events| N[nginx]
    N --> A[API<br/>FastAPI x4]
    A -->|1 Lua-скрипт:<br/>rate limit, backpressure,<br/>SET NX, XADD| R[(Redis Stream)]
    R -->|XREADGROUP| W[worker]
    W -->|INSERT пачкой<br/>1000 строк / 1 с| C[(ClickHouse)]
    C -->|materialized view| S[(video_stats_hourly)]
    D[Дашборд] -->|GET /stats, /videos| N
    A -->|кэш 30 с| R
    A -.->|SELECT| S
```

1. **`POST /events`** валидирует событие и одним Lua-скриптом в Redis атомарно делает четыре вещи:
   - rate limit на источник;
   - проверку длины очереди (backpressure);
   - дедупликацию `SET dedup:{event_id} NX EX 86400`;
   - `XADD` в стрим.

   Затем отвечает **202**. Базу запрос не трогает.
2. **Воркер** читает стрим через consumer group. Он копит пачку до 1000 событий или 1 секунды и вставляет её в ClickHouse с `insert_deduplication_token`. Только после успешной вставки идёт `XACK`, то есть доставка at-least-once.
3. **Агрегаты** (просмотры, клики и рейтинг по видео за час) считает materialized view при вставке в `SummingMergeTree`. `GET /stats/{video_id}` и `GET /videos` (список для дашборда с серверной пагинацией) кэшируются в Redis на 30 секунд.

Что происходит при сбоях:
- **ClickHouse недоступен**: воркер не подтверждает батч и повторяет его с экспоненциальной задержкой (до 10 с), а события копятся в стриме.
- **ClickHouse отвергает данные**: после 5 попыток батч уходит в `events:dlq`.
- **Очередь переполнена**: API отвечает **503** с `Retry-After`, это backpressure.
- **Воркер упал посреди батча**: записи остались в pending, их заберёт `XAUTOCLAIM`, а повтор вставки погасит токен дедупликации.

## Запуск

```bash
docker compose up -d --build     # API на :8080 (через nginx), Grafana на :3000, Prometheus на :9090
```

```bash
curl -i localhost:8080/events -H 'Content-Type: application/json' -d '{
  "event_id": "7f6c1a2e-0d5b-4c33-9a7e-2a1f7a0c9b11",
  "event_type": "view", "source": "partner_a", "video_id": "v42",
  "watch_seconds": 120, "rating": 5
}'
# HTTP/1.1 202 Accepted   (повтор того же event_id: 200 {"status": "duplicate"})

curl localhost:8080/stats/v42
curl 'localhost:8080/videos?sort=views&page=1&page_size=20'
```

Документация API: `localhost:8080/docs`. Дашборд Grafana **event-ingest** (RPS, p50/p95/p99, длина очереди, ошибки вставки, размер батчей) подключается автоматически.

Тесты и линтеры: `pip install -e ".[dev]" && make lint test`. Юнит-тесты локально идут на fakeredis с Lua, в CI на настоящем Redis; интеграционные тесты в CI идут на настоящем ClickHouse.

## Результаты

Всё измерено в GitHub Actions: workflow **Benchmark**, ручной запуск. Стек работает в docker compose на одной машине: **4 vCPU, генератор нагрузки k6 на тех же ядрах**. API работает в 4 процессах gunicorn, все запросы идут через nginx. Сырые результаты лежат в [docs/bench/report.md](docs/bench/report.md).

### Сколько держит

| Нагрузка | Факт, RPS | p50 | p95 | p99 | Ошибки |
|---|---|---|---|---|---|
| 1 000 RPS | 1 000 | 0.78 мс | **1.7 мс** | 4.8 мс | 0% |
| 2 000 RPS | 2 000 | 0.86 мс | **2.8 мс** | 8.7 мс | 0% |
| 3 000 RPS | 3 000 | 2.0 мс | 17 мс | 40 мс | 0% |
| 4 000 RPS | 3 976 | 10 мс | 112 мс | 191 мс | 0% |
| 5 000 RPS | 4 769 | 89 мс | 268 мс | 380 мс | 0% |

![Задержка от нагрузки](docs/bench/capacity.png)

**Честный итог.**
- **5000 RPS на этой машине не достигнуто.** Потолок около 4 800 RPS, и ни один запрос не потерян.
- Цель «202 быстрее 10 мс по p95» держится до **2000–3000 RPS**: при 3000 RPS в разных прогонах p95 был 8.9, 17 и 45 мс, потому что раннер общий и шумный.
- Узкое место — CPU: k6, nginx, Redis, ClickHouse и API делят 4 ядра.
- API stateless и масштабируется горизонтально. Следующий шаг — прогон с генератором нагрузки на отдельной машине.

**Что дала оптимизация горячего пути.** Первая версия на 2000 RPS давала p95 **320 мс**, после оптимизации **2.8 мс**:
- тело запроса проверяется pydantic-core прямо из байтов (`model_validate_json`), без stdlib `json` и промежуточного `dict`;
- ответ собирается в байты без валидации response model;
- ответы Redis разбирает hiredis;
- k6 строит тело запроса шаблонной строкой.

### Очередь против прямой записи в базу

Один и тот же поток, 1000 RPS, 30 секунд:

| | p95 | Ошибки | INSERT-запросов в ClickHouse |
|---|---|---|---|
| Очередь + батчи (`POST /events`) | **1.2 мс** | 0% | **31** |
| INSERT на каждый запрос (`POST /events/direct`) | 5001 мс (таймаут nginx) | 78% | 14 730 |

На 2000 RPS прямая запись довела таблицу до `TOO_MANY_PARTS` (3043 куска), и ClickHouse начал отвергать вставки. В очереди каждый INSERT несёт ~1000 строк, и кусков создаётся в сотни раз меньше.

### ClickHouse упал

ClickHouse остановлен (`docker compose stop`) на всё время нагрузки 1000 RPS × 30 с:

![ClickHouse недоступен](docs/bench/chaos.png)

- API продолжал отвечать 202, p95 1.0 мс: он вообще не ходит в ClickHouse.
- События копились в стриме: красная линия растёт до 30 тысяч.
- Через **12 секунд** после старта ClickHouse воркер вставил всё: **принято 30 001, в ClickHouse 30 001**. Задержка — это пауза между повторами (до 10 с).

### Воркер перезапущен под нагрузкой

`docker compose restart worker` на 30-й секунде из 60 при 1000 RPS: **принято 60 001, в ClickHouse 60 001**. Нет ни потерь, ни дублей. Graceful shutdown дописывает текущий батч, а новый процесс дочитывает свои pending-записи. Задержка API при этом не меняется (p95 ≈ 1.2 мс):

![Перезапуск воркера](docs/bench/restart-latency.png)

## Баги, которые нашёл бенчмарк

- Воркер падал при старте в Docker: переменная `PROMETHEUS_MULTIPROC_DIR` из Dockerfile попадала и в однопроцессный воркер.
- `XTRIM MINID ~` без `LIMIT` удаляет не больше 10 000 записей за вызов. На 5000 RPS обрезка не успевала, и `XLEN` показывал «хвост» в 23 тысячи уже обработанных событий.
- Сценарий «ClickHouse упал» сначала ничего не проверял: `docker compose run k6` по цепочке `depends_on` поднимал остановленный ClickHouse обратно.
- В OpenAPI была висячая ссылка `#/$defs/EventType`, на которой падал генератор клиента во фронтенде.

У каждого из них есть отдельный PR с описанием.

## Что бы улучшил дальше

- **Генератор нагрузки на отдельной машине** и прогон 5000+ RPS на 2–3 инстансах API за nginx: проверить линейное масштабирование.
- **Батч-эндпоинт** `POST /events/batch` для SDK, которые копят события на клиенте: в 10–100 раз меньше запросов на тот же поток событий.
- **Kafka вместо Redis Streams** при нескольких независимых потребителях (уведомления, антифрод) и долгом хранении истории. Redis Streams проще, но живёт в памяти.
- **Redis Cluster**: Lua-скрипт трогает три ключа, и в кластере они должны оказаться в одном слоте (hash tags `{source}`).
- **Окончательная дедупликация в ClickHouse** через `ReplacingMergeTree` по `event_id`. Сейчас дубль возможен в узком случае: воркер упал после INSERT, а записи забрал другой воркер и собрал их в батч другого состава.
- **Поиск ядовитой записи** бисекцией батча вместо отправки всей тысячи в DLQ.
- **Алерты** в Prometheus: растёт `ingest_stream_length`, есть `ingest_dead_letters_total`, растёт доля 503.

## К собесу

Async и event loop, батчинг, идемпотентность, backpressure, зачем Nginx перед uvicorn и как искать причину 502/504: [docs/INTERVIEW.md](docs/INTERVIEW.md).
