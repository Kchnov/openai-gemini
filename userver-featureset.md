# userver Framework — Детальный Фичасет

> Исследование проведено на основе прямого анализа исходного кода
> репозитория https://github.com/userver-framework/userver.
> Каждый пункт — конкретные классы, методы, enum-значения из `.hpp`/`.cpp`.

---

## Содержание

1. [Coroutine Runtime](#1-coroutine-runtime)
2. [HTTP Server](#2-http-server)
3. [HTTP Client](#3-http-client)
4. [Component System](#4-component-system)
5. [Logging](#5-logging)
6. [Metrics](#6-metrics)
7. [Distributed Tracing](#7-distributed-tracing)
8. [PostgreSQL](#8-postgresql)
9. [Redis](#9-redis)
10. [MongoDB](#10-mongodb)
11. [MySQL](#11-mysql)
12. [ClickHouse](#12-clickhouse)
13. [SQLite](#13-sqlite)
14. [Kafka](#14-kafka)
15. [RabbitMQ](#15-rabbitmq)
16. [gRPC](#16-grpc)
17. [YDB](#17-ydb)
18. [OTLP (OpenTelemetry)](#18-otlp-opentelemetry)
19. [Chaotic (Кодогенерация)](#19-chaotic-кодогенерация)
20. [Chaotic-OpenAPI](#20-chaotic-openapi)
21. [Утилиты и паттерны](#21-утилиты-и-паттерны)
22. [Testing Framework](#22-testing-framework)

---

## 1. Coroutine Runtime

### Scheduler

- Кооперативный планировщик с поддержкой **work-stealing** (`WorkStealingTaskQueue`)
- **Типы очередей** (`TaskQueueType`):
  - `kGlobalTaskQueue` — Global moodycamel queue (по умолчанию)
  - `kWorkStealingTaskQueue` — Global + thread-local queues с work-stealing (экспериментальная)
  - `kPullPinTaskQueue` — Tasks pinned к thread-specific queue (экспериментальная)
  - `kTSanTaskQueue` — Автоматически при запуске с ThreadSanitizer

### Event Loop

- Основан на **libev** (`<ev.h>`)
- Минимальная задержка до wakeup: ~19.5ms (`kMinDurationToDefer`)
- Stackful coroutines через `boost::context`

### TaskProcessor конфигурация

| Параметр | Описание |
|---|---|
| `worker_threads` | Кол-во рабочих потоков (default: 6) |
| `spinning_iterations` | Итерации до блокировки потока (default: 1000) |
| `should_guess_cpu_limit` | Авторасчёт лимита по CPU |
| `os_scheduling` | `kNormal / kLowPriority / kIdle` |
| `trace_coroutines` | Трейсинг корутин |
| `task_trace_every` | Частота трейса (1 из N) |
| `task_trace_max_csw` | Max context switches для трейса |

### Примитивы синхронизации

| Класс | Тип | Cancellation | Ключевые методы |
|---|---|---|---|
| `Mutex` | Эксклюзивная блокировка | Игнорирует | `lock()`, `try_lock()`, `try_lock_until(Deadline)` |
| `SharedMutex` | RW-lock | Игнорирует | `lock()`, `lock_shared()`, `unlock_and_lock_shared()` |
| `Semaphore` | Counting (до N) | Игнорирует | `lock_shared()`, `lock_shared_count(n)` |
| `CancellableSemaphore` | Counting (до N) | **Бросает** `SemaphoreLockCancelledError` | Те же |
| `ConditionVariable` | Условная переменная | **Уважает** | `Wait()`, `WaitFor()`, `WaitUntil(Deadline)`, `NotifyOne/All()` |

### Deadline & Cancellation

- `engine::Deadline` — внутренние сроки задачи (не wall-clock)
- `TaskCancellationReason`: `kNone | kUserRequest | kDeadline | kOverload | kOOM | kAbandoned | kShutdown`
- `TaskCancellationBlocker` — рекурсивный блокер cancellation (для деструкторов)
- API: `engine::current_task::SetDeadline()`, `ShouldCancel()`, `CancellationPoint()`

---

## 2. HTTP Server

### Поддерживаемые HTTP-методы

`GET | HEAD | POST | PUT | PATCH | DELETE | CONNECT | OPTIONS | custom`

### Версии протокола

| Enum | Поведение |
|---|---|
| `k10` | HTTP/1.0 only |
| `k11` | HTTP/1.1 only |
| `k2` | HTTP/2 с fallback на HTTP/1.1 |
| `k2Tls` | HTTP/2 over TLS, иначе HTTP/1.1 |
| `k2PriorKnowledge` | HTTP/2 only (без Upgrade) |

### Middleware Pipeline

- `HttpMiddlewareBase` — базовый класс
- `HttpMiddlewareFactoryBase` / `SimpleHttpMiddlewareFactory` — фабрики

**Встроенные middleware:**

| Имя | Функция |
|---|---|
| `userver-handler-metrics-middleware` | Метрики обработчика |
| `userver-tracing-middleware` | Трейсинг |
| `userver-rate-limit-middleware` | Rate limiting |
| `userver-deadline-propagation-middleware` | Распространение deadline |
| `userver-baggage-middleware` | Baggage propagation |
| `userver-auth-middleware` | Авторизация |
| `userver-decompression-middleware` | Распаковка gzip/deflate |
| `userver-exceptions-handling-middleware` | Обработка исключений |
| `userver-graceful-shutdown-headers` | Graceful shutdown заголовки |

### Лимиты запросов

| Параметр | Default |
|---|---|
| `max_url_size` | 8192 |
| `max_request_size` | 1 MB |
| `max_headers_size` | 64 KB |
| `deadline_expired_status_code` | 498 |

### TLS / mTLS

- `tls_cert_chain` — цепь сертификатов (`crypto::CertificatesChain`)
- `tls_private_key_path` / `tls_private_key_passphrase_name`
- `tls_certificate_authorities` — массив CA
- `ssl_ctx` — `crypto::SslCtx` для кастомной конфигурации

### ListenerConfig

| Параметр | Default |
|---|---|
| `backlog` | 1024 (truncated to `net.core.somaxconn`) |
| `max_connections` | 32768 |
| `shards` | optional |
| `task_processor` | имя task processor |

### WebSocket

- `server::handlers::WebsocketHandlerBase` — базовый класс
- `websocket::WebSocketConnection` — handle соединения
- Методы: `Handle()`, `HandleHandshake()`, `HandleNonWebsocketRequest()`, `HandleWebsocketRequest()`

### Streaming

- `Request::async_perform_stream_body()` → `StreamedResponse`
- `StreamedResponse::ReadChunk()` — читать тело по частям
- `concurrent::StringStreamQueue` — очередь для streaming ответов

### Congestion Control

- `server::congestion_control::Limiter`
- `SetRpsRatelimit()` / `SetRpsRatelimitStatusCode()`

---

## 3. HTTP Client

### Поддерживаемые методы

`GET | HEAD | POST | PUT | PATCH | DELETE | OPTIONS | custom (set_custom_http_request_method)`

### Connection Pooling

- `connection_pool_size` — размер пула (default: 10000)
- Global + per-host переиспользование соединений

### Retry Policy

- `retry(retries, on_fails)` — с exponential backoff + jitter
- `on_fails=true` — retry на network errors + error statuses
- `on_fails=false` — только на error statuses

### Timeout

- `timeout(ms)` — общий timeout (lookup + connect + transfer)
- Per-request настройка

### Proxy

- `proxy(url)` — HTTP proxy
- `proxy_headers()` — заголовки для proxy
- `proxy_auth_type()` — `kBasic | kDigest | kBearer | kNegotiate | ...`

### TLS верификация

- `verify(bool)` — verify host и peer (default: true)
- `ca_info(path)` / `ca(cert)` — CA сертификат
- `crl_file(path)` — certificate revocation list
- `client_key_cert(key, cert)` — mTLS (клиентский сертификат + ключ)

### Async / Sync

- `async_perform()` → `ResponseFuture` (совместим с `WaitAny`, `WaitAnyFor`)
- `perform()` — синхронно с timeout
- `PerformWebSocketHandshake()` — WebSocket upgrade

### Streaming

**Response streaming (поддержан):**
- `Request::async_perform_stream_body(queue)` → `StreamedResponse`
- `StreamedResponse::ReadChunk(output, deadline)` → `bool` — читает тело чанками, не дожидаясь полного ответа
- `StreamedResponse::StatusCode()` — приостанавливается до получения заголовков
- `StreamedResponse::GetHeader()` / `GetHeaders()` / `GetCookies()`
- Внутри: `concurrent::StringStreamQueue` (producer — cURL callback, consumer — `ReadChunk`)
- Типичный use case: проксирование больших файлов без буферизации в памяти

**Request body streaming (не реализован):**
- Методы `data()` и `post()` принимают `std::string` целиком
- Chunked upload / streaming request body в API отсутствует

### Cancellation Policy

- `CancellationPolicy::kCancel` — отменять in-flight запросы при отмене task
- `CancellationPolicy::kIgnore` — игнорировать отмену

### Connection Throttling (Dynamic Config)

| Параметр | Описание |
|---|---|
| `http_connect_limit` / `rate` | Глобальный лимит connections |
| `https_connect_limit` / `rate` | Для HTTPS отдельно |
| `per_host_connect_limit` / `rate` | Per-host лимиты |

---

## 4. Component System

### Lifecycle

1. **Constructor** — `ComponentContext::FindComponent()` доступен
2. **OnAllComponentsLoaded()** — все компоненты загружены
3. **OnGracefulShutdown(deadline)** — graceful shutdown
4. **OnAllComponentsAreStopping()** — начало остановки
5. **Destructor**

### Scopes

**Все компоненты — singleton.** Нет понятия `kPrototype`, `kRequestScoped` и т.п.:

- Один инстанс на весь lifetime процесса
- `FindComponent<T>()` работает **только в конструкторе** компонента — результат сохраняется как поле
- Нет параметра scope в `FindComponent`: `T& FindComponent()`, `T& FindComponent(string_view name)`, `T* FindComponentOptional()`

**Per-request данные — `RequestContext` (не DI):**
- `request_context.SetUserData<T>(T{...})` / `GetUserData<T>()` / `GetUserDataOptional<T>()`
- Это bag для произвольных данных в рамках одного запроса, не dependency injection
- Используется для передачи данных между middleware и handler

**Паттерн для per-request объектов — Factory:**
- Component-фабрика (singleton) создаёт новые объекты по требованию
- Сами объекты компонентами не являются и DI-контейнером не управляются

### Dynamic Config (Runtime)

- `dynamic_config::Source` — источник конфига
- `Source::GetSnapshot()` — полный snapshot
- `Source::GetCopy<T>(key)` — копия значения ключа
- `Source::UpdateAndListen()` — подписка на изменения (callback)
- `Source::GetDiffSource()` — слушать diff (previous + current)

Обновляется в runtime без перезапуска. Примеры переменных:
`USERVER_TASK_PROCESSOR_QOS`, `USERVER_TASK_PROCESSOR_PROFILER_DEBUG`,
`http_client_connect_throttle`, `POSTGRES_DEFAULT_COMMAND_CONTROL`

---

## 5. Logging

### Форматы

| Формат | Описание |
|---|---|
| `kTskv` | Tab-separated key-value (по умолчанию) |
| `kLtsv` | Label TSV |
| `kRaw` | Plain text |
| `kJson` | JSON |
| `kJsonYaDeploy` | JSON для Yandex Deploy |

### Structured Logging

- `logging::LogExtra` — контейнер для extra тегов
- Автоматически добавляемые поля: `trace_id`, `span_id`, `link`, `request_id`, `http_status`, `error`

### Logger Types

- `MakeStderrLogger()` / `MakeStdoutLogger()` / `MakeFileLogger()`

---

## 6. Metrics

### Типы метрик (`MetricValue`)

- `std::int64_t` — integer counter
- `double` — floating point gauge
- `Rate` — rate counter (per-second)
- `HistogramView` — histogram distribution

### Конкретные классы

- `Counter<T>` — atomic counter с relaxed memory ordering
- `RateCounter` — atomic counter как Rate
- `HistogramCounter<T>` — гистограмма

### Labeling / Tags

- `Labels` — Key-value пары
- Prometheus формат: `metric{label1=value1,label2=value2}`

---

## 7. Distributed Tracing

### OpenTelemetry-совместимость

- Парсинг `traceparent` header (`tracing::opentelemetry::ExtractTraceParentDataView`)
- Формат: `version trace_id span_id trace_flags`
- `kTraceIdSize = 32` chars (hex), `kSpanIdSize = 16` chars

### Span API

- `tracing::Span` — RAII-like объект
- `Span::CurrentSpan()` — текущий span задачи
- `Span::CreateChild()` — child span (независимое выполнение)
- `Span::CreateFollower()` — follower span (continuation)
- `Span::MakeSpan(name, trace_id, parent_span_id, link)` — кастомные IDs
- `Span::MakeRootSpan()` — новый trace (для background jobs)

### Tags & Events

- `AddTag()` — propagates к children
- `AddTagFrozen()` — immutable tag
- `AddNonInheritableTag()` — local tag (не propagates)
- `AddEvent()` — event с attributes
- `SetLogLevel()` — log level для span

### Scope Time

- `CreateScopeTime(name)` → auto-tag `{scope_name}_time`
- `GetTotalDuration()` — итоговое время

---

## 8. PostgreSQL

### Connection Pooling

- **Тип:** Адаптивный динамический пул (`ConnectionPool` с `NonFifoMpmcQueue`)
- `min_size` (default: 4), `max_size` (default: 15)
- `max_queue_size` (default: 200) — очередь ожидающих клиентов
- `connecting_limit` — лимит одновременных подключений (0 = без ограничений)
- `connecting_interval_ms` — минимум между попытками подключения (token bucket)
- **Keepalive:** Ping задача каждые 30 сек, idle-timeout 15 сек
- `max_ttl` — опциональное максимальное время жизни соединения
- `ConnectionState`: `kOffline | kIdle | kTranIdle | kTranActive | kTranError`
- При исчерпании пула → `PoolError`

### Транзакции

**Isolation levels:**
- `kReadCommitted` (default), `kRepeatableRead`, `kSerializable`, `kReadUncommitted`

**Modes:**
- `kReadWrite` (default), `kReadOnly`, `kDeferrable` (только Serializable RO)

**Готовые константы:**
```
Transaction::RW / RO / Deferrable
Transaction::RepeatableReadRW / SerializableRW
Transaction::RepeatableReadRO / SerializableRO
```

- RAII: при выходе из scope без `Commit()` — автоматический `Rollback()`

### Query Execution

- **Prepared statements:** включены по умолчанию, LRU кэш (`max_prepared_cache_size = 200`)
- **Named queries:** через `Query` объект с опциональным именем
- **Pipeline mode:** поддержан (требует libpq >= 14), `PipelineMode::kEnabled/kDisabled`
  - `EnterPipelineMode()` / `ExitPipelineMode()` / `GatherPipeline()`
- **Bulk insert:**
  - `ExecuteBulk()` — разбивает контейнер на chunks (default 1024)
  - `ExecuteDecomposeBulk()` — column-wise с разбивкой на chunks
- **LISTEN/NOTIFY:** `Listen()` / `WaitNotify()` → `Notification`
- **Portals (курсоры):** `MakePortal()`, `Portal::Fetch(n_rows)` (требует USERVER_FEATURE_PATCH_LIBPQ)

### Type Mapping

| C++ тип | PostgreSQL тип |
|---|---|
| `int16_t / int32_t / int64_t` | `int2 / int4 / int8` |
| `float / double` | `float4 / float8` |
| `std::string` | `text / varchar` |
| `bool` | `boolean` |
| `chrono::time_point` | `timestamp / timestamptz` |
| `boost::uuids::uuid` | `uuid` |
| `formats::json::Value` | `jsonb` |
| `PlainJson` | `json` |
| Сетевые | `inet / cidr / macaddr` |
| Геометрические | `point / lseg / box / path / polygon / circle` |
| Range types | `int4range / int8range / numrange / daterange / tsrange / tstzrange` |

- **Arrays:** `std::vector`, `std::set`, `std::unordered_set`, `std::array<T,N>`, многомерные
- **Composite types:** через Boost.PFR (plain old data introspection), рекурсивно
- **Custom types:** специализация `CppToSystemPg<T>` и `PgToCpp<Oid, T>`
- **Enum:** через `EnumMappingBase` с `enumerators` списком

### Read Replicas & Failover

- `ClusterHostType::kMaster / kSyncSlave / kSlave / kSlaveOrMaster / kRoundRobin / kNearest`
- Автоматический failover при недоступности хоста
- `max_replication_lag` — отключение реплики при превышении лага (default: 60 сек)
- Динамический `SetDsnList()`, `SetTopologySettings()`

### Error Handling

```
Error
├── LogicError → ServerLogicError (SyntaxError, AccessRuleViolation)
└── RuntimeError
    ├── ServerRuntimeError
    ├── ConnectionError
    │   ├── ConnectionFailed / ServerConnectionError / PoolError
    │   ├── ClusterUnavailable / CommandError
    │   ├── ConnectionTimeoutError / ConnectionBusy / ConnectionInterrupted
    └── ClusterError

IntegrityConstraintViolation
├── NotNullViolation / UniqueViolation / ForeignKeyViolation
├── CheckViolation / ExclusionViolation
```

- Методы: `GetSchema()`, `GetTable()`, `GetConstraint()` на constraint исключениях
- Deadline propagation: автоматический server-side `statement_timeout`

### Per-Connection / Dynamic Control

- `CommandControl` — переопределение timeouts per-request
- `SetHandlersCommandControl()` / `SetQueriesCommandControl()`
- `SetConnectionSettings()` / `SetPoolSettings()` — обновление в runtime

---

## 9. Redis

### Topology

- **Cluster:** `ClusterTopologyHolder`, автообнаружение через CLUSTER SLOTS, динамическое обновление
- **Sentinel:** `SentinelTopologyHolder`, мониторинг master/slave, автофailover
  - `WaitConnectedOnce(RedisWaitConnected)`: `kMaster | kSlave | kMasterOrSlave | kMasterAndSlave | kNoWait`
- **Standalone:** `StandaloneTopologyHolder`

### Поддерживаемые команды

**String:** `Get/Set/Append/GetSet/Decr/Incr/Strlen/Setex/Mget/Mset/SetIfExist/SetIfNotExist`

**Hash:** `Hget/Hset/Hdel/Hexists/Hgetall/Hmget/Hmset/Hlen/Hincrby/Hincrbyfloat/Hscan/Hkeys/Hvals`
+ Hash field TTL: `Hexpire/Hpexpire/Hexpireat/Hpexpireat/Hexpiretime/Hpexpiretime/Httl/Hpttl/Hpersist`
+ `Hgetex/Hsetex`

**List:** `Lpush/Rpush/Lpop/Rpop/Llen/Lindex/Lrange/Lrem/Ltrim/Lpushx/Rpushx`

**Set:** `Sadd/Srem/Scard/Smembers/Sismember/Srandmember/Srandmembers/Sscan`

**Sorted Set:** `Zadd/ZaddIncr/ZaddIncrExisting/Zrem/Zcard/Zcount/Zrange/ZrangeWithScores`
`Zrangebyscore/ZrangebyscoreWithScores/Zremrangebyrank/Zremrangebyscore/Zscan/Zscore`

**Geo:** `Geoadd/Geopos/Georadius/Geosearch`

**Pub/Sub:** `Publish/Spublish`

**JSON Module:** `JsonSet/JsonSetIfNotExist/JsonSetIfExist/JsonGet/JsonMget/JsonMset`

**Key:** `Exists/Del/Unlink/Expire/Pexpire/Persist/Rename/Type/Ttl/Pttl/Dbsize/Time/Scan/Bitop`

### Transactions (MULTI/EXEC)

- Класс `Transaction`, создаётся через `Client::Multi(CheckShards::kSame)`
- `Exec(CommandControl)` — выполнение транзакции

### Pub/Sub

- `SubscribeClient::Subscribe(channel, callback)` → `SubscriptionToken`
- `Psubscribe(pattern, callback)` — pattern matching
- `Ssubscribe()` — sharded pub/sub (Redis 7+)
- Batch: `Subscribe(std::vector<channels>)`
- `OnMessageCb` / `OnPmessageCb`

### Lua Scripting

- `Eval<ScriptResult>(script, keys, args)` — inline скрипт
- `EvalSha(hash, keys, args)` / `ScriptLoad(script, shard)`
- `EvalReadOnly()` / `EvalShaReadOnly()`
- `GenericCommand<ReplyType>(command, args, key_index)` — произвольные команды

### CommandControl

| Параметр | Default |
|---|---|
| `timeout_single` | 500ms |
| `timeout_all` | 2000ms |
| `max_retries` | 4 |
| `strategy` | `kDefault / kEveryDc / kLocalDcConductor / kNearestServerPing` |
| `force_request_to_master` | false |
| `allow_reads_from_master` | false |

### Connection Pooling

- Per-shard пулы, thread pool: `kDefaultRedisThreadPoolSize = 8`
- Автоматическое переподключение, heartbeat через Ping
- TLS: `ConnectionSecurity::kNone / kTLS`
- ACL auth (Redis 6+): `AUTH <username> <password>`

### Pipelining

- `ConnectionsBufferingSettings`: `buffering_enabled`, `commands_buffering_threshold`, `watch_command_timer_interval`

---

## 10. MongoDB

### CRUD

`InsertOne / InsertMany (+ Unordered flag) / Find / FindOne / UpdateOne / UpdateMany / ReplaceOne / DeleteOne / DeleteMany / CountApprox / Count`

### Aggregation Pipeline

- `operations::Aggregate` — массив операций в BSON Value, все $-стадии MongoDB

### Transactions (multi-document)

- `Transaction`: `GetCollection()`, `Commit()`, `Abort()`, `IsActive()`
- Состояния: `kNone | kInProgress | kCommitted | kAborted`
- Требует replica sets / sharded clusters

### Read Preference

| Режим | Описание |
|---|---|
| `kPrimary` | Только primary |
| `kSecondary` | Только secondary |
| `kPrimaryPreferred` | Primary, fallback на secondary |
| `kSecondaryPreferred` | Secondary, fallback на primary |
| `kNearest` | Ближайший сервер |

- `SetMaxStaleness()`, `AddTag()` для tag-based routing

### Write Concern

- `kMajority / kUnacknowledged`
- По количеству узлов: `WriteConcern(size_t)`
- По тегу RS: `WriteConcern(std::string tag)`
- `SetJournal(bool)`, `SetTimeout(ms)`

### Read Concern

`local | majority | linearizable | available`

### Type Mapping (BSON)

- `Oid` — ObjectId с `MakeMinimalFor()`
- `Binary`, `Decimal128`
- `datetime` → `chrono::system_clock::time_point`

### Дополнительные опции

`Projection / Sort / Skip / Limit / Hint / ArrayFilters / Collation / MaxServerTime / Tailable`

### Bulk Operations

- `Bulk::Mode::kOrdered / kUnordered`
- Методы: `InsertOne / UpdateOne / UpdateMany / ReplaceOne / DeleteOne / DeleteMany`
- `SuppressServerExceptions` — ошибки в `WriteResult` вместо исключений

### Distributed Lock

- `storages::mongo::DistLockComponentBase` — базовый класс для distributed locking

### Не поддерживается

- GridFS, Change Streams, создание индексов из кода

---

## 11. MySQL

### Query Execution

- `Execute()`, `ExecuteDecompose()`, `ExecuteBulk()`, `ExecuteBulkMapped()` (требует MariaDB 10.2.6+)
- Prepared statements с автоматическим кэшированием

### Transactions

- `Transaction` RAII с auto-ROLLBACK
- `Execute()`, `ExecuteDecompose()`, `ExecuteBulk()`, `ExecuteBulkMapped()`, `Commit()`, `Rollback()`

### Streaming Results

- `CursorResultSet<T>::ForEach(RowCallback, Deadline)` — ленивая загрузка
- `StatementResultSet::AsVector()` / `AsContainer()` — полная загрузка

### Type Mapping

- int8/16/32/64, uint8/16/32/64, float, double, string
- `chrono::system_clock::time_point`
- `Decimal` (decimal_binder.hpp)

### Read Replicas

- `ClusterHostType::kPrimary / kSecondary` (fallback на primary)

### Execution Result

- `ExecutionResult`: `rows_affected`, `last_insert_id`

---

## 12. ClickHouse

### Протокол

- **HTTP protocol** (порт 8123)

### Batch Insert

- `Insert<T>(table, columns, data)` — struct of vectors (1 копия, эффективнее)
- `InsertRows<Container>(table, columns, data)` — контейнер строк (2 копии)

### Type Mapping

**Базовые:** `Int8/16/32/64`, `UInt8/16/32/64`, `Float32/64`, `String`, `DateTime`, `UUID`

**DateTime64:** с точностью `milliseconds / microseconds / nanoseconds`

**Сложные:**
- `NullableColumn<T>` → `std::optional<T>`
- `ArrayColumn<T>` → `std::vector<std::vector<T>>`

**Не поддерживается:** `LowCardinality`, `Enum`, `Map`, `Tuple`

### ParameterStore

- `ParameterStore::PushBack<T>(param)` — добавление параметра
- `MakeQueryWithArgs()` — форматирование через fmt
- Автоматический escaping через `io::impl::Escape()`

### ExecutionResult

- `As<T>()`, `AsRows<T>()`, `AsContainer<Container>()`
- `GetColumnsCount()`, `GetRowsCount()`

---

## 13. SQLite

### Режимы работы

- **WAL mode:** `JournalMode::kWal` (поддерживается)
- **In-memory:** путь `":memory:"`
- **Все режимы журнала:** `kDelete / kTruncate / kPersist / kMemory / kWal / kOff`

### Transactions

- `Transaction` RAII с auto-ROLLBACK
- Isolation: `kSerializable` (default), `kReadUncommitted` (требует shared-cache)
- Locking: `kDeferred / kImmediate / kExclusive`
- `Savepoint` — nested transactions: `Create(name)`, `Commit()`, `Rollback()`

### Connection Pooling

- Dual pool: отдельно для `kReadOnly` и `kReadWrite`
- `initial_pool_size` (default: 5), `max_pool_size` (default: 10)

### Async Integration

- Все SQLite операции выполняются в `blocking_task_processor` (dedicated thread pool)
- `Client` принимает `engine::TaskProcessor& blocking_task_processor`

### Prepared Statements

- `kCachePreparedStatements` (по умолчанию), `max_prepared_cache_size = 200`

### Streaming

- `GetCursor<T>(batch_size)` → `CursorResultSet::ForEach(callback, deadline)`

### SQLite Settings

| Параметр | Default |
|---|---|
| `foreign_keys` | true |
| `shared_cache` | false |
| `busy_timeout` | 5000ms |
| `cache_size` | -2000 страниц |
| `journal_size_limit` | 64 MB |
| `mmap_size` | 128 MB |
| `page_size` | 4096 |
| `synchronous` | `kExtra / kFull / kNormal / kOff` |
| `temp_store` | `kMemory / kFile` |

---

## 14. Kafka

### Producer

**Delivery semantics:**
- **At-least-once** (по умолчанию) — ждёт подтверждения от брокера
- Delivery report статусы: `NOT_PERSISTED / POSSIBLY_PERSISTED / PERSISTED` (ISR)

**Batching:**
- `queue_buffering_max` (default: 10ms)
- `queue_buffering_max_messages` (default: 100,000)
- `queue_buffering_max_kbytes` (default: 1 GB)

**Параметры:**
- `message_max_bytes` (default: 1 MB)
- `enable_idempotence` (default: false) — дедупликация, порядок в партиции
- `message_send_max_retries` (default: INT_MAX)
- `retry_backoff` (default: 100ms), `retry_backoff_max` (default: 1000ms)
- `delivery_timeout` (default: 3000ms)

**Partition key:**
- `std::optional<uint32_t> partition` — явная партиция
- `kUnassignedPartition` — auto-partitioning

**Send API:**
- `Send()` — sync, блокирует до доставки
- `SendAsync()` → `engine::TaskWithResult<void>` — async
- `BulkSend()` — батч, ошибки в `BulkSendException` (map<index, exception_ptr>)

**Headers:** `HeaderView` / `OwningHeader`, несколько заголовков с одинаковыми ключами

**Исключения:**
```
SendException
├── DeliveryTimeoutException
├── QueueFullException
├── MessageTooLargeException
├── UnknownTopicException
└── UnknownPartitionException
BulkSendException
```

**Не поддерживается:** Transactional producer, exactly-once semantics, Compression type (только через `rd_kafka_custom_options`), Schema Registry

### Consumer

**Consumer Groups:**
- `group_id` — обязательный
- `group_instance_id` — static group membership (без rebalance при переподключении)
- `env_pod_name` — подстановка pod name через `{pod_name}`

**Offset management:**
- Auto-commit **выключен** по умолчанию (`enable.auto.commit: false`)
- `ConsumerScope::AsyncCommit()` — явный commit

**Seek:**
- `Seek(topic, partition_id, offset, timeout)`
- `SeekToBeginning()` / `SeekToEnd()`
- `MultiSeek()` — несколько партиций за раз

**Rebalance callbacks:**
- `ConsumerRebalanceCallback` — `std::function<void(TopicPartitionBatchView, RebalanceEventType)>`
- `RebalanceEventType::kAssigned / kRevoked`
- Поддержка Cooperative и Eager rebalance

**Batch consumption:**
- `max_batch_size` (default: 1), `poll_timeout` (default: 1000ms)
- Callback вызывается при достижении `max_batch_size` или истечении `poll_timeout`

**При ошибке обработки:**
- Consumer перезапускается через `restart_after_failure_delay` (default: 10s)
- Сообщения переполучаются с необработанного offset

**Message API:**
```cpp
GetTopic() / GetKey() / GetPayload() / GetTimestamp()
GetPartition() / GetOffset() / GetHeaders() / GetHeader(name)
```

**Не поддерживается:** Pause/Resume партиций

### Конфигурация безопасности

| Протокол | Описание |
|---|---|
| `Plaintext` | Без авторизации |
| `SaslPlaintext` | SASL без SSL |
| `SaslSsl` | SASL + SSL |
| `Ssl` | SSL only |

- SASL механизмы: `PLAIN`, `SCRAM-SHA-512`
- SSL: `ssl_ca_location`, `ssl_certificate_location`, `ssl_key_location`, `ssl_key_password`
- `rd_kafka_custom_options` — произвольные librdkafka параметры

### Тестирование

```cpp
class KafkaCluster {
    std::string GenerateTopic(uint32_t partition_cnt = 1);
    Producer MakeProducer(name, ProducerConfiguration);
    Consumer MakeConsumer(name, topics, ConsumerConfiguration);
    void SendMessages(span<const Message>);
    std::vector<Message> ReceiveMessages(consumer, expected_count, commit);
    void PushMockRequestError(api_key, error_code, count); // симуляция ошибок
};
```

---

## 15. RabbitMQ

### Exchange Types

`kDirect | kTopic | kFanout | kHeaders | kConsistentHash | kMessageDeduplication`

### Publisher Confirms

- `ReliableChannel::PublishReliable()` — ждёт подтверждения от брокера
- `Client::PublishReliable(exchange, routing_key, envelope, deadline)`

### Consumer Acknowledgements

- Автоматические ACK при успешном `Process()`
- При исключении в `Process()` — сообщение requeued
- Гарантия **at-least-once**
- `Queue::Flags::kNoAck` — implicit ACK на сервере

### QoS / Prefetch

- `ConsumerSettings::prefetch_count` — лимит unacked сообщений
- Степень параллелизма: до `prefetch_count` задач выполняется параллельно
- `prefetch_count = 1` → синхронная обработка

### Queue Flags

`kPassive | kDurable | kExclusive | kAutoDelete | kNoAck`

### Message / Envelope

```
ConsumedMessage: message, exchange, routingKey, reply_to, correlation_id, headers
Envelope: + expiration (TTL), + type (kPersistent / kTransient)
```

### Connection Pool

| Параметр | Default |
|---|---|
| `min_pool_size` | 5 |
| `max_pool_size` | 10 |
| `max_in_flight_requests` | 5 |
| `heartbeat_interval_seconds` | 60 |

- Автоматический reconnect
- TLS через `TlsSettings`
- Auth: `login / password / vhost`

### Admin Operations

- `AdminChannel` — `DeclareExchange()`, `DeclareQueue()`, `BindQueue()`

---

## 16. gRPC

### RPC типы (`RpcType`)

`kUnary | kServerStreaming | kClientStreaming | kBidiStreaming`

- `Reader<Response>` — server-streaming
- `Writer<Request, Response>` — client-streaming
- `BidiStream<Request, Response>` — bidirectional

### Middleware (Interceptors)

**Client middleware lifecycle:**
- `PreStartCall()` / `PreSendMessage()` / `PostRecvMessage()` / `PostFinish()`

**Встроенные client middleware:**
`baggage | deadline_propagation | headers_propagator | log | origin | testsuite`

**Встроенные server middleware:**
`access_log | baggage | congestion_control | deadline_propagation | graceful_shutdown_headers`

### Deadline Propagation

- Автоматическое распространение от клиента к серверу
- Интеграция с `engine::Deadline`
- Версионирование: `kDeadlinePropagationExperimentVersion = 1`

### TLS / mTLS

- `ClientCertSettings`, `ClientFactorySettings`
- `AuthType::kNoAuth / kInsecure / kSslMutual / kSslServer`

### Generic Client (Reflection)

- `GenericClient::AsyncUnaryCall()` / `UnaryCall()`
- `call_name` формат: `service.full.path/MethodName`
- Работает с `grpc::ByteBuffer` без кодогенерации

### Retry Policy

- `RetryConfig::attempts` (default: 1)
- `RetryLimiter` — rate limiting переповторов
- `CallOptions::SetAttempts(int)`

### Call Options

```cpp
SetTimeout() / SetDeadline()
SetAttempts()
AddMetadata()
SetClientContextFactory()
```

### Health Check

- Реализуется через generic client или middleware

---

## 17. YDB

### Поддерживаемые подсистемы

**Table API:**
- `ExecuteDataQuery()` — лимит 1000 строк
- `ExecuteQuery()` — Query SDK, неограниченный результат
- `ExecuteScanQuery()` — аналитические запросы
- `BulkUpsert()` — массовая вставка
- `ReadTable()` — потоковое чтение
- Схема: `CreateTable()`, `DropTable()`, `DescribeTable()`, `MakeDirectory()`, `RemoveDirectory()`, `ExecuteSchemeQuery()`

**Topic API:**
- `TopicReadSession`: `GetEvents()`, `Close()`
- `TopicWriteSession`: `Write()`, `GetEvent()`, `TryGetEvent()`, `Close()`
- `TopicProducer`: `Write()`, `Flush()`, `Close()` (буферизация)
- `AlterTopic()`, `DescribeTopic()`, `CreateReadSession()`, `CreateWriteSession()`, `CreateProducer()`

**Federated Topic API:**
- `FederatedTopicReadSession` — координация чтения из нескольких YDB инстанций

**Coordination Service:**
- `CoordinationSession`: `AcquireSemaphore()`, `ReleaseSemaphore()`, `DescribeSemaphore()`
- `CreateSemaphore()`, `UpdateSemaphore()`, `DeleteSemaphore()`
- `GetSessionId()`, `GetSessionState()`, `GetConnectionState()`, `Ping()`, `Reconnect()`

### Протокол соединения

- gRPC + Native YDB C++ SDK
- TCP keepalive: `idle_sec`, `probe_count`, `interval_sec`
- gRPC keepalive: `grpc_keepalive_timeout`, `grpc_keepalive_permit_without_calls`
- `network_threads_num`, `client_threads_num`
- `prefer_local_dc` — предпочитать локальный датацентр

### Транзакции

**Transaction Modes:**
`kSerializableRW | kOnlineRO | kStaleRO | kSnapshotRO | kSnapshotRW | kImplicitTx`

**Retry транзакции (рекомендуется):**
```cpp
TableClient::RetryTx(lambda) // auto-retry с RetryTxSettings
// RetryTxSettings: tx_mode, timeout_ms, retries, is_idempotent
```

**Явные транзакции (deprecated):**
- `TableClient::Begin()` → `Transaction::Execute()`, `Commit()`, `Rollback()`

### Session Pool

| Параметр | Default |
|---|---|
| `min_pool_size` | 10 |
| `max_pool_size` | 50 |
| `get_session_retry_limit` | 5 |
| `keep_in_query_cache` | true |
| `use_query_client` | true |

### Метрики

- Per-transaction metrics с `DynamicTransactionName`
- `by_database_timings_buckets` / `by_query_timings_buckets` (конфигурируемые)

---

## 18. OTLP (OpenTelemetry)

### Поддерживаемые сигналы

| Сигнал | Статус |
|---|---|
| Logs | Поддержан (gRPC, Protobuf) |
| Traces | Поддержан (gRPC, Protobuf) |
| Metrics | **Не реализовано** |

### Транспорт и формат

- **gRPC** через `LogsServiceClient` / `TraceServiceClient`
- **Protobuf** — основной формат (OpenTelemetry proto)
- HTTP endpoint — **не реализован**

### Batch Export

- `NonFifoMpscQueue<Action>` — асинхронная очередь
- `max_queue_size` (default: 10000)
- `max_batch_delay` — максимальная задержка перед отправкой

### Sink Types

```cpp
enum class SinkType : uint8_t {
    kDefault = 0x1,    // только default logger
    kOtlp = 0x2,       // только OTLP
    kBoth = 0x3        // оба канала
};
```

- `logs_sink` / `tracing_sink` — раздельная конфигурация

### Resource Attributes

- `service_name` — имя сервиса
- `extra_attributes` — дополнительные атрибуты `map<string, string>`
- `attributes_mapping` — маппинг имён атрибутов

### Sampling

- Явная конфигурация семплирования **не реализована**
- Фильтрация только по `log_level`

---

## 19. Chaotic (Кодогенерация)

### Входные форматы

- **JSON Schema** (draft-handrews-json-schema-01+) — основной
- **OpenAPI 3.0.0** / **Swagger 2.0** — через `chaotic_openapi` субмодуль
- Protobuf — **не поддерживается**

### Генерируемые C++ типы

```cpp
CppPrimitiveType          // int32, string, bool, double, etc.
CppAnyValue               // {} (any value)
CppConstType              // const значение
CppStringWithFormat       // date-time, uuid, etc.
CppRef                    // $ref ссылка
CppIntEnum                // enum с int дискриминатором
CppStringEnum             // enum со string дискриминатором
CppStruct                 // struct/object
CppArray                  // array → std::vector
CppStructAllOf            // allOf composition
CppVariant                // oneOf без дискриминатора → std::variant
CppVariantWithDiscriminator // oneOf с дискриминатором
```

### Optional / Nullable

```cpp
template<typename D> struct Required { using Value = T; };
template<typename D> struct Optional { using Value = std::optional<T>; };
template<typename D, typename T, const T& Default>
struct Defaulted { ... };
```

### AllOf / OneOf / AnyOf

- **AllOf** → `CppStructAllOf` — flatten всех полей
- **OneOf с дискриминатором** → `OneOfWithDiscriminator<Settings, T...>` (`OneOfStringSettings / OneOfIntegerSettings`)
- **OneOf без дискриминатора** → `std::variant<T...>`
- **AnyOf** — не реализован явно

### Валидаторы

```cpp
MinLength, MaxLength        // строки
Minimum, Maximum            // числа
Pattern                     // regex
Items, MinItems, MaxItems   // массивы
// Custom через template specialization
```

### Custom Type Mapping

```bash
-n '/schemas/UUID=boost::uuids::uuid'
-n '/schemas/Date=utils::datetime::date'
# или через x-usrv-cpp-type в схеме
```

### Генерируемые артефакты

- SAX Parser (default: `generate_sax_parser=true`)
- Stream Writers / Serializers (`generate_stream_writer=true`)
- JSON Serializers (`generate_serializers=false`)
- Форматы: JSON (default), YAML, YAML Config (`--parse-extra-formats`)

---

## 20. Chaotic-OpenAPI

### Версии OpenAPI

- **OpenAPI 3.0.0** — полная поддержка (references, parameters, request/response, headers, security)
- **Swagger 2.0** — полная поддержка (definitions, формат параметров: formData, body)
- OpenAPI 3.1 — вероятно работает как 3.0

### HTTP Client Codegen

- Type-safe методы для каждой операции
- Request/Response типы
- `Config`: `base_url`, `attempts` (default: 1), `timeout` (default: 100ms)

**Middleware для клиента:**
- `FollowRedirectsMiddleware` — 3xx redirect handling
- `LoggingMiddleware` — логирование запросов/ответов
- `ProxyMiddleware` — proxy
- `QosMiddleware` — rate limiting
- `SslMiddleware` — TLS конфигурация

### HTTP Server Codegen

- `BaseHandler<Name, ErrorResponseBase, Request, Response, HandlerTag, View, HiddenArguments>`
- `Handle()` — реализуется в View
- `Request::FromString()` — парсинг JSON body
- `Response` — `std::variant` всех возможных ответов

**View interface:**
```cpp
View::Handle(const Request&) -> Response
// Optional:
GetRequestBodyForLogging()
GetInvalidRequestBodyForLogging()
GetResponseForLogging()
```

### Parameter Styles

`matrix | label | form | simple | spaceDelimited | pipeDelimited`

**Locations:** `path | query | header | cookie`

### Media Types

- `application/json` (default)
- `application/x-www-form-urlencoded`
- Custom через `x-usrv-cpp-type`

### Генерируемые артефакты

- `--gen client` — только клиент
- `--gen handlers` — только обработчики
- `--gen views` — только view stubs
- `--gen handlers+views` — handlers + view stubs

---

## 21. Утилиты и Паттерны

### Distributed Lock

**PostgreSQL вариант:**
```cpp
class MyWorker : public storages::postgres::DistLockComponentBase {
    void DoWork() final;  // выполняется только у одного инстанса
};
// Конфиг: cluster, table, lockname, pg-timeout, lock-ttl, autostart
```

**MongoDB вариант:**
```cpp
class MyWorker : public storages::mongo::DistLockComponentBase {
    void DoWork() final;
};
```

### Cache (Кэширование)

**Generic HTTP Cache:**
```cpp
class MyCache : public components::CachingComponentBase<DataType> {
    void Update(cache::UpdateType type, ...) override;
    // UpdateType::kFull / kIncremental
};
const auto ptr = cache_.Get();  // ReadablePtr<DataType>
```

**PostgreSQL Cache с политикой:**
```cpp
struct Policy {
    using ValueType = KeyValue;
    static constexpr auto kKeyMember = &KeyValue::key;
    static constexpr const char* kQuery = "SELECT ...";
    static constexpr const char* kOrderBy = "key, updated DESC";
};
using MyCache = components::PostgreCache<Policy>;
```

### Periodic Task

```cpp
utils::StartPeriodicTask(
    periodic_task_,
    "tick",
    utils::PeriodicTask::Settings(std::chrono::seconds(5)),
    [this] { doWork(); },
    testsuite::GetTestsuiteTasks(context)
);
// periodic_task_ должен быть последним членом класса!
```

### Secdist (Секреты)

- `components::Secdist` + `components::DefaultSecdistProvider`
- Файл `secdist.json` с секретами (connection strings, passphrases, API keys)

### RCU Variable (Dynamic Config)

```cpp
rcu::Variable<ConfigData> config_values_;

// Запись:
config_values_.Assign(ConfigData{...});

// Чтение:
const auto ptr = config_values_.Read();  // ReadablePtr<ConfigData>
```

### Easy API (быстрое прототипирование)

```cpp
easy::HttpWith<easy::Dependencies<easy::PgDep, easy::HttpDep>>()
    .Get("/users", [](const easy::PgDep& deps) -> Response {
        return deps.pg().Execute("SELECT * FROM users");
    });
```

---

## 22. Testing Framework

### Testsuite (Python / pytest)

**Плагины pytest:**
- `pytest_userver.plugins.core`
- `pytest_userver.plugins.postgresql`
- `pytest_userver.plugins.mongo`
- `pytest_userver.plugins.grpc`
- `pytest_userver.plugins.kafka`
- `pytest_userver.plugins.redis`

**Возможности:**
- `service_client` — async HTTP клиент к запущенному сервису
- Мок-серверы для внешних зависимостей
- Тестовые точки (`testpoints`) — управление потоком выполнения
- Переопределение dynamic config в тестах
- Проверка метрик
- Перехват логов
- Контроль времени (`time mocking`)

### TestsuiteSupport Component

```cpp
GetCacheControl()          // принудительное обновление кэшей
GetDumpControl()           // управление dumps
GetPeriodicTaskControl()   // управление периодическими задачами
GetTestpointControl()      // testpoint управление
GetPostgresControl()       // инжекция ошибок в PostgreSQL
GetRedisControl()          // инжекция ошибок в Redis
GetGrpcControl()           // управление gRPC
GetIncreasedTimeout()      // увеличенные timeout для slow тестов
```

### Unit Tests

- Базируется на Google Test
- `userver::utest` — библиотека для coroutine-aware тестов
- `UTEST()` / `UTEST_F()` — макросы для async тестов
- `userver::ubench` — benchmarks на Google Benchmark

### Kafka Test Fixtures

```cpp
KafkaCluster::PushMockRequestError(api_key, error_code, count);
// Симуляция: сетевых ошибок, timeout, недоступности брокера
```

### Error Injection

- `error_injection::Settings` — для PostgreSQL
- Chaos proxy через testsuite для симуляции отказов сети

---

## Краткая матрица поддержки

| Компонент | Транзакции | Connection Pool | Streaming | TLS | Retry | Тесты |
|---|---|---|---|---|---|---|
| PostgreSQL | ACID, 4 уровня, SAVEPOINT | Adaptive, min/max | Portal/Cursor | mTLS | Congestion ctrl | Full |
| Redis | MULTI/EXEC | Per-shard | Pub/Sub | TLS | Built-in (4x) | Full |
| MongoDB | Multi-doc ACID | Dynamic | Cursor | — | — | Full |
| MySQL | ACID | Configured | CursorResultSet | — | — | Full |
| ClickHouse | — | HTTP pool | — | — | Auto reconnect | Full |
| SQLite | ACID + Savepoint | Dual (RO/RW) | CursorResultSet | — | — | Full |
| Kafka | — | — | — | SASL/SSL | Built-in | MockCluster |
| RabbitMQ | — | Per-host | — | TLS | Auto reconnect | — |
| gRPC | — | Per-channel | 4 RPC types | mTLS | Per-call | — |
| YDB | Serializable + RO | Session pool | ReadTable | gRPC TLS | RetryBudget | — |
| OTLP | — | — | — | gRPC TLS | — | — |
