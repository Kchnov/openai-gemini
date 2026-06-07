# Production Async Framework — Requirements Checklist

> Generic чеклист для разработки production-grade async фреймворка.
> Основан на анализе userver, Actix, Axum, Netty, Armeria, Spring WebFlux, Vert.x.
> Пункты помечены: ✅ есть в userver · ⚠️ частично · ❌ отсутствует.

---

## Содержание

1. [Async Runtime](#1-async-runtime)
2. [HTTP Server](#2-http-server)
3. [HTTP Client](#3-http-client)
4. [Dependency Injection & Component Model](#4-dependency-injection--component-model)
5. [Конфигурация](#5-конфигурация)
6. [Logging](#6-logging)
7. [Metrics & Observability](#7-metrics--observability)
8. [Distributed Tracing](#8-distributed-tracing)
9. [Resilience Patterns](#9-resilience-patterns)
10. [Security](#10-security)
11. [Data Access — SQL](#11-data-access--sql)
12. [Data Access — NoSQL & Cache](#12-data-access--nosql--cache)
13. [Messaging](#13-messaging)
14. [RPC](#14-rpc)
15. [Кодогенерация & Contract-First](#15-кодогенерация--contract-first)
16. [Testing](#16-testing)
17. [Developer Experience](#17-developer-experience)
18. [Операционная готовность](#18-операционная-готовность)

---

## 1. Async Runtime

### Scheduler

- [ ] ✅ Cooperative scheduler с preemption-подобным поведением
- [ ] ✅ Work-stealing между потоками
- [ ] ✅ Раздельные thread pool'ы для CPU-bound и I/O-bound операций
- [ ] ✅ Настраиваемый размер пула потоков (в т.ч. авторасчёт по CPU)
- [ ] ✅ OS scheduling priority (normal / low / idle)
- [ ] ❌ Task pinning к конкретному CPU core (для cache locality)
- [ ] ❌ Приоритеты задач (high / normal / low) — для latency-sensitive путей

### Coroutines

- [ ] ✅ Stackful coroutines (полноценный call stack, отладчик видит стек)
- [ ] ❌ Stackless coroutines как опция (меньше памяти при массовом параллелизме)
- [ ] ✅ Прозрачная отмена (cancellation propagation через весь call chain)
- [ ] ✅ Deadline propagation между корутинами и в RPC-вызовы
- [ ] ❌ Structured concurrency (явные scope'ы для групп задач, аналог `nursery` в Trio)

### Синхронизация

- [ ] ✅ Mutex (cooperative, не блокирует OS-поток)
- [ ] ✅ RW-lock (shared/exclusive)
- [ ] ✅ Semaphore (counting)
- [ ] ✅ Cancellable semaphore
- [ ] ✅ Condition variable
- [ ] ❌ Latch / CountDownLatch
- [ ] ❌ Barrier (ждать N горутин)
- [ ] ❌ AsyncChannel (typed, buffered/unbuffered) — как Go channels
- [ ] ❌ Select / WaitAny с timeout и отменой из коробки

### Event Loop

- [ ] ✅ epoll / kqueue
- [ ] ❌ io_uring как опция (zero-copy I/O на Linux 5.1+)
- [ ] ✅ Timer с deadline (не wall-clock зависимый)
- [ ] ❌ Управляемые часы для тестов (mock clock влияющий на все таймеры)

---

## 2. HTTP Server

### Протоколы

- [ ] ✅ HTTP/1.0, HTTP/1.1
- [ ] ✅ HTTP/2 (с fallback на 1.1)
- [ ] ⚠️ HTTP/2 prior knowledge (без upgrade)
- [ ] ❌ HTTP/3 / QUIC

### Методы & Routing

- [ ] ✅ Все стандартные методы (GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS/CONNECT)
- [ ] ✅ Custom HTTP methods
- [ ] ❌ Параметры в пути (`/users/:id`) с type-safe extraction
- [ ] ❌ Wildcard routes (`/static/*`)
- [ ] ❌ Prefix routing (группировка роутов с общим prefix/middleware)
- [ ] ❌ Версионирование API в пути (`/v1/`, `/v2/`) как first-class концепт

### Request / Response

- [ ] ✅ Streaming response (отдавать тело по частям)
- [ ] ❌ Streaming request body (читать upload по частям без буферизации в памяти)
- [ ] ❌ Multipart/form-data парсинг
- [ ] ❌ Server-Sent Events (SSE)
- [ ] ✅ WebSocket (upgrade + full-duplex)
- [ ] ❌ WebSocket ping/pong keepalive управление
- [ ] ❌ Long polling helpers

### Middleware Pipeline

- [ ] ✅ Per-handler middleware
- [ ] ❌ Per-route-group middleware (применить к группе роутов)
- [ ] ✅ Request decompression (gzip, deflate)
- [ ] ❌ Response compression (gzip, brotli) — автоматически по Accept-Encoding
- [ ] ❌ Content negotiation (Accept / Content-Type)
- [ ] ✅ Baggage propagation
- [ ] ✅ Deadline propagation
- [ ] ✅ Rate limiting (RPS)
- [ ] ❌ Request size limit per-route (а не только global)
- [ ] ✅ Auth middleware (расширяемый)
- [ ] ❌ CORS — preflight + заголовки из коробки
- [ ] ❌ CSRF protection

### TLS

- [ ] ✅ TLS (server-side)
- [ ] ✅ mTLS (клиентские сертификаты)
- [ ] ❌ SNI (несколько сертификатов на один listener)
- [ ] ❌ Автоматическое обновление сертификатов (Let's Encrypt / cert-manager)
- [ ] ❌ TLS session resumption

### Graceful Shutdown

- [ ] ✅ Прекратить принимать новые соединения
- [ ] ✅ Дождаться завершения in-flight запросов до deadline
- [ ] ❌ Drain timeout конфигурируется отдельно от shutdown timeout

---

## 3. HTTP Client

### Протоколы

- [ ] ✅ HTTP/1.1, HTTP/2
- [ ] ❌ HTTP/3 / QUIC
- [ ] ✅ WebSocket upgrade

### Connection Management

- [ ] ✅ Connection pool (global + per-host)
- [ ] ❌ Connection pool per-endpoint с раздельными лимитами
- [ ] ❌ DNS-aware pooling (разные IP одного хоста — отдельные соединения)
- [ ] ❌ HTTP/2 multiplexing (один TCP connection, N параллельных запросов)
- [ ] ✅ Keepalive управление

### Streaming

- [ ] ✅ Response streaming (читать тело по частям)
- [ ] ❌ Request body streaming (upload по частям / pipe из другого stream)

### Retry & Resilience

- [ ] ✅ Retry с exponential backoff + jitter
- [ ] ✅ Retry on network errors / HTTP status codes
- [ ] ❌ Per-host retry budget (не retry если host уже перегружен)
- [ ] ❌ Hedged requests (отправить дублирующий запрос после N мс, использовать первый ответ)
- [ ] ❌ Circuit breaker (автоматически stop sending после порога ошибок)

### Timeout

- [ ] ✅ Total request timeout
- [ ] ❌ Connect timeout отдельно от read timeout
- [ ] ❌ Per-read-chunk timeout (для streaming)

### Proxy & Auth

- [ ] ✅ HTTP proxy
- [ ] ✅ Proxy auth (Basic, Digest, Bearer)
- [ ] ✅ mTLS (клиентский сертификат)
- [ ] ❌ OAuth2 / Bearer token auto-refresh
- [ ] ❌ Request signing (HMAC, AWS Signature v4)

### Прочее

- [ ] ✅ Redirect следование (конфигурируемо)
- [ ] ❌ Cookie jar (сессионные куки между запросами)
- [ ] ✅ Unix socket support
- [ ] ❌ UNIX domain socket pooling
- [ ] ✅ Per-request метрики с low-cardinality именами

---

## 4. Dependency Injection & Component Model

### Scopes

- [ ] ✅ Singleton (один инстанс на процесс)
- [ ] ❌ Transient / Prototype (новый инстанс при каждом запросе зависимости)
- [ ] ❌ Request-scoped (один инстанс на HTTP-запрос, автоматически)
- [ ] ❌ Session-scoped
- [ ] ❌ Custom scope (определяемый пользователем lifetime)

> **Примечание:** userver имеет только singleton. Per-request данные — через `RequestContext::SetUserData<T>()` (bag, не DI). Workaround — Factory pattern.

### Регистрация & Разрешение

- [ ] ✅ Регистрация по типу
- [ ] ✅ Регистрация по имени (несколько реализаций одного интерфейса)
- [ ] ✅ Разрешение только в конструкторе компонента
- [ ] ❌ Lazy initialization (инстанциирование при первом обращении)
- [ ] ❌ Optional dependencies (`FindComponentOptional` есть, но без scope-контекста)
- [ ] ❌ Conditional registration (зарегистрировать компонент только если включена фича)
- [ ] ❌ Decorator pattern (обернуть реализацию другой без изменения кода)
- [ ] ❌ Factory beans с параметрами (передать runtime-параметр при создании)

### Lifecycle

- [ ] ✅ Ordered initialization (по графу зависимостей)
- [ ] ✅ Ordered shutdown (в обратном порядке)
- [ ] ✅ OnAllComponentsLoaded hook
- [ ] ✅ OnGracefulShutdown с deadline
- [ ] ❌ Async initialization (компонент может инициализироваться асинхронно)
- [ ] ❌ Health gate во время инициализации (не принимать трафик пока компоненты не готовы)

---

## 5. Конфигурация

### Источники

- [ ] ✅ YAML статический конфиг (compile-time структура)
- [ ] ✅ Environment variables
- [ ] ✅ Dynamic config (обновляется в runtime без рестарта)
- [ ] ❌ Command-line flags
- [ ] ❌ Config from remote KV store (Consul, etcd, Vault) из коробки
- [ ] ❌ Config file hot-reload (без вызова remote API)

### Типизация & Валидация

- [ ] ✅ Типизированный доступ (`GetCopy<T>(key)`)
- [ ] ✅ Подписка на изменения (callback/diff)
- [ ] ❌ JSON Schema / OpenAPI Schema валидация конфига при старте
- [ ] ❌ Config migration / versioning (переименование ключей без downtime)
- [ ] ❌ Дефолтные значения с документацией на уровне типа

### Секреты

- [ ] ✅ Secrets distribution (secdist — загрузка из файла)
- [ ] ❌ Secrets rotation без рестарта (автоматически обновлять credentials)
- [ ] ❌ Интеграция с Vault / AWS Secrets Manager
- [ ] ❌ Encryption at rest для sensitive конфигов
- [ ] ❌ Audit log изменений конфигурации

---

## 6. Logging

### Форматы

- [ ] ✅ Structured JSON
- [ ] ✅ TSKV (tab-separated key-value)
- [ ] ✅ Plain text (для разработки)
- [ ] ❌ Logfmt
- [ ] ❌ OpenTelemetry Log Data Model

### Автоматические поля

- [ ] ✅ trace_id / span_id / link
- [ ] ✅ request_id / http_status
- [ ] ❌ service.name / service.version (resource attributes)
- [ ] ❌ host.name / pod.name (deployment context)
- [ ] ❌ user_id / tenant_id (application context, pluggable)

### Возможности

- [ ] ✅ Per-span log level (понизить уровень для шумных операций)
- [ ] ✅ Log sampling (писать 1 из N)
- [ ] ❌ Dynamic log level per-logger без рестарта
- [ ] ❌ Log rate limiting (не логировать чаще N раз/сек один паттерн)
- [ ] ❌ Redaction (автоматическое маскирование PII полей)
- [ ] ❌ Correlation по custom полям (user_id, session_id) — propagation через контекст

### Транспорт

- [ ] ✅ stderr / stdout / file
- [ ] ✅ OTLP (gRPC)
- [ ] ❌ Syslog
- [ ] ❌ Fluentd / Fluent Bit protocol
- [ ] ❌ Async batched write с back-pressure (не блокировать корутины при медленном sink)

---

## 7. Metrics & Observability

### Типы метрик

- [ ] ✅ Counter (monotonically increasing)
- [ ] ✅ Gauge (текущее значение)
- [ ] ✅ Histogram (distribution, percentiles)
- [ ] ✅ Rate (производная counter'а)
- [ ] ❌ Summary (client-side percentiles без необходимости Prometheus)
- [ ] ❌ UpDownCounter (gauge с семантикой concurrent users)

### Labeling

- [ ] ✅ Tags / Labels (key-value)
- [ ] ❌ Exemplars (связать метрику с конкретным trace_id для drill-down)
- [ ] ❌ Cardinality guard (предупреждать при взрывном росте cardinality)

### Экспорт

- [ ] ✅ Prometheus (pull)
- [ ] ❌ OTLP Metrics (push, gRPC и HTTP) — **отсутствует в userver**
- [ ] ❌ StatsD
- [ ] ❌ Graphite
- [ ] ❌ Configurable push interval

### Встроенные метрики

- [ ] ✅ HTTP server (latency, rps, error rate per handler)
- [ ] ✅ HTTP client (latency, rps, error rate per destination)
- [ ] ✅ Connection pool (size, used, waiting, errors)
- [ ] ✅ Task processor (queue depth, worker utilization)
- [ ] ❌ Memory allocator metrics (jemalloc / tcmalloc stats)
- [ ] ❌ GC / memory pressure (если managed runtime)
- [ ] ❌ FD count / socket count

### Health & Readiness

- [ ] ❌ `/health` — liveness probe (процесс жив)
- [ ] ❌ `/ready` — readiness probe (готов принимать трафик)
- [ ] ❌ `/startup` — startup probe (инициализация завершена)
- [ ] ❌ Dependency health checks (БД, брокер, downstream сервисы)
- [ ] ❌ Health check aggregation с configurable severity

> **Примечание:** userver имеет `/ping` handler, но нет стандартных liveness/readiness по Kubernetes convention.

---

## 8. Distributed Tracing

### Форматы propagation

- [ ] ✅ W3C Trace Context (`traceparent` / `tracestate`)
- [ ] ❌ B3 (Zipkin, single и multi header)
- [ ] ❌ Jaeger (`uber-trace-id`)
- [ ] ✅ Baggage (W3C Baggage header)
- [ ] ❌ AWS X-Ray

### Span lifecycle

- [ ] ✅ Автоматический root span для HTTP requests
- [ ] ✅ Child span / follower span
- [ ] ✅ Custom root span (для background jobs)
- [ ] ✅ Tags: key-value, inheritable / non-inheritable
- [ ] ✅ Events с attributes
- [ ] ❌ Span links (связь между spans из разных traces — для batch jobs)
- [ ] ❌ Span kind (SERVER / CLIENT / PRODUCER / CONSUMER / INTERNAL)

### Экспорт

- [ ] ✅ OTLP gRPC
- [ ] ❌ OTLP HTTP
- [ ] ❌ Jaeger (native)
- [ ] ❌ Zipkin
- [ ] ❌ Sampling: head-based (probabilistic, rate-limiting)
- [ ] ❌ Sampling: tail-based (решение после завершения trace)
- [ ] ❌ Sampling rules per-service / per-route

---

## 9. Resilience Patterns

### Timeout & Deadline

- [ ] ✅ Deadline propagation (единый deadline для всей цепочки вызовов)
- [ ] ✅ Per-request timeout
- [ ] ❌ Soft deadline (предупреждение за N мс до истечения)
- [ ] ❌ Timeout budget (уменьшать timeout downstream на время уже потраченное)

### Retry

- [ ] ✅ Retry с exponential backoff + jitter
- [ ] ✅ Max attempts
- [ ] ✅ Retry on specific error codes
- [ ] ❌ Retry budget (не retry если >X% запросов уже в retry — защита от cascade)
- [ ] ❌ Non-idempotent protection (не retry POST без explicit флага)

### Circuit Breaker

- [ ] ❌ Half-open / open / closed состояния
- [ ] ❌ Configurable failure threshold (% или count)
- [ ] ❌ Recovery probe (отправить 1 запрос в half-open)
- [ ] ❌ Per-destination circuit breaker
- [ ] ❌ Метрики состояния circuit breaker

> **Примечание:** userver имеет congestion control (RPS limiting под нагрузкой), но полноценного circuit breaker нет.

### Bulkhead

- [ ] ❌ Isolation pool per upstream (не дать одному upstream занять весь пул потоков)
- [ ] ❌ Semaphore-based concurrency limit per endpoint
- [ ] ❌ Queue size limit per upstream с rejection policy

### Rate Limiting

- [ ] ✅ RPS limit на сервере (global)
- [ ] ❌ Per-client / per-IP rate limiting
- [ ] ❌ Per-user / per-tenant rate limiting
- [ ] ❌ Token bucket / leaky bucket / sliding window — выбор алгоритма
- [ ] ❌ Distributed rate limiting (через Redis/shared state)

### Fallback

- [ ] ❌ Fallback value при ошибке upstream
- [ ] ❌ Stale cache fallback (отдать устаревшие данные если источник недоступен)
- [ ] ❌ Degraded mode (продолжать работу с ограниченной функциональностью)

---

## 10. Security

### TLS

- [ ] ✅ TLS 1.2 / 1.3
- [ ] ✅ mTLS (клиентские сертификаты)
- [ ] ❌ Certificate pinning
- [ ] ❌ OCSP stapling
- [ ] ❌ Automatic certificate rotation

### Аутентификация & Авторизация

- [ ] ✅ Расширяемый auth middleware
- [ ] ❌ JWT validation (подпись, expiry, claims) из коробки
- [ ] ❌ OAuth2 / OIDC (token introspection, JWKS endpoint)
- [ ] ❌ API key validation
- [ ] ❌ RBAC (Role-Based Access Control) как extension point
- [ ] ❌ Request signing verification (HMAC)

### Input Validation

- [ ] ✅ Request size limits
- [ ] ❌ Schema validation на входе (JSON Schema / OpenAPI)
- [ ] ❌ SQL injection protection (параметризованные запросы — обязательно)
- [ ] ❌ Path traversal protection
- [ ] ❌ Header injection protection

### HTTP Security Headers

- [ ] ❌ CORS (конфигурируемый)
- [ ] ❌ CSRF tokens
- [ ] ❌ HSTS
- [ ] ❌ Content-Security-Policy
- [ ] ❌ X-Frame-Options, X-Content-Type-Options из коробки

### Secrets

- [ ] ✅ Secrets из файла (secdist)
- [ ] ❌ Secrets из environment variables с маскированием в логах
- [ ] ❌ Secrets rotation без рестарта
- [ ] ❌ Audit log для доступа к секретам

---

## 11. Data Access — SQL

### Connection Pool

- [ ] ✅ Min / max size
- [ ] ✅ Queue ожидающих клиентов с лимитом
- [ ] ✅ Connection validation (ping / keepalive)
- [ ] ✅ Max connection lifetime (TTL)
- [ ] ❌ Idle eviction по времени
- [ ] ❌ Pool per-shard / per-tenant
- [ ] ❌ Borrowing timeout настраивается отдельно от query timeout

### Транзакции

- [ ] ✅ Все 4 isolation levels
- [ ] ✅ Read-only транзакции
- [ ] ✅ RAII (автоматический rollback)
- [ ] ❌ Savepoints / nested transactions
- [ ] ❌ Distributed transactions (XA / 2PC)
- [ ] ❌ Optimistic locking (версионирование строк)

### Query API

- [ ] ✅ Параметризованные запросы (prepared statements)
- [ ] ✅ Named queries
- [ ] ✅ Batch / bulk insert
- [ ] ✅ Cursor / portal (streaming результатов)
- [ ] ✅ Pipeline mode
- [ ] ❌ Query builder (type-safe, не конкатенация строк)
- [ ] ❌ ORM / Active Record (опциональный, поверх raw API)

### Type Mapping

- [ ] ✅ Стандартные типы (int, float, string, bool, datetime, uuid)
- [ ] ✅ JSON / JSONB
- [ ] ✅ Arrays / composite types
- [ ] ✅ Custom type mapping
- [ ] ❌ Enum mapping (DB enum ↔ C++ / language enum)
- [ ] ❌ Decimal / Numeric с произвольной точностью

### Read Replicas & HA

- [ ] ✅ Read / write routing
- [ ] ✅ Automatic failover
- [ ] ✅ Replication lag monitoring
- [ ] ❌ Sticky session (один запрос всегда на один хост)
- [ ] ❌ Split-brain detection

### Migrations

- [ ] ❌ Built-in schema migrations (применяются при старте)
- [ ] ❌ Migration versioning (up / down)
- [ ] ❌ Migration locking (не запускать параллельно)
- [ ] ❌ Dry-run mode

> **Примечание:** userver не имеет встроенных миграций, требует внешних инструментов.

### Observability

- [ ] ✅ Per-query метрики (latency, errors, count)
- [ ] ✅ Connection pool метрики
- [ ] ❌ Slow query log (автоматически логировать запросы дольше X мс)
- [ ] ❌ Query explain в dev mode
- [ ] ❌ Query tracing (span на каждый запрос с SQL текстом)

---

## 12. Data Access — NoSQL & Cache

### Redis

- [ ] ✅ Standalone / Sentinel / Cluster
- [ ] ✅ Полный набор команд (String, Hash, List, Set, ZSet, Geo, Streams)
- [ ] ✅ Pub/Sub (channel, pattern, sharded)
- [ ] ✅ Transactions (MULTI/EXEC)
- [ ] ✅ Lua scripting
- [ ] ✅ TLS + ACL auth (Redis 6+)
- [ ] ❌ RedisJSON / RediSearch / RedisTimeSeries modules из коробки
- [ ] ❌ Read-from-replica policy per-command

### MongoDB

- [ ] ✅ CRUD + Aggregation pipeline
- [ ] ✅ Multi-document transactions
- [ ] ✅ Read preference / Write concern
- [ ] ❌ Change Streams
- [ ] ❌ GridFS
- [ ] ❌ Index management из кода

### In-Process Cache

- [ ] ✅ LRU cache (библиотека multi-index-lru)
- [ ] ✅ Full-read cache с периодическим обновлением (CachingComponentBase)
- [ ] ✅ Incremental update (partial refresh)
- [ ] ❌ TTL per-entry
- [ ] ❌ Write-through / write-behind политики
- [ ] ❌ Stale-while-revalidate (отдавать устаревшее пока идёт обновление)
- [ ] ❌ Cache stampede protection (single-flight / coalescing)
- [ ] ❌ Distributed cache invalidation

---

## 13. Messaging

### Kafka

- [ ] ✅ Producer: at-least-once, sync/async send
- [ ] ✅ Producer: idempotent mode
- [ ] ✅ Producer: batching (linger, batch size, queue limits)
- [ ] ✅ Consumer: consumer groups
- [ ] ✅ Consumer: manual offset commit
- [ ] ✅ Consumer: seek / assign partitions
- [ ] ✅ Consumer: rebalance callbacks (cooperative + eager)
- [ ] ✅ Headers support
- [ ] ✅ SASL/SSL security
- [ ] ❌ Exactly-once semantics (transactional producer)
- [ ] ❌ Pause / Resume partitions
- [ ] ❌ Schema Registry integration (Avro, Protobuf, JSON Schema)
- [ ] ❌ Dead letter topic (автоматически после N retry)
- [ ] ❌ Compression type selection из API (сейчас только через librdkafka custom options)

### RabbitMQ / AMQP

- [ ] ✅ Exchange types (direct, topic, fanout, headers)
- [ ] ✅ Publisher confirms
- [ ] ✅ Consumer ACK / NACK
- [ ] ✅ QoS / prefetch
- [ ] ✅ Persistent messages
- [ ] ✅ Message TTL
- [ ] ❌ Dead Letter Exchange из API (сейчас через headers вручную)
- [ ] ❌ Priority queues
- [ ] ❌ Quorum queues
- [ ] ❌ Stream queues (RabbitMQ 3.9+)

### Паттерны (любой брокер)

- [ ] ❌ Outbox pattern (атомарно с БД-транзакцией, гарантированная доставка)
- [ ] ❌ Saga orchestration (координация distributed transactions)
- [ ] ❌ Message deduplication (idempotency key)
- [ ] ❌ Retry with dead letter на уровне фреймворка
- [ ] ❌ Batch acknowledgement с configurable window

---

## 14. RPC

### gRPC

- [ ] ✅ Unary / Server-streaming / Client-streaming / Bidirectional streaming
- [ ] ✅ Deadline propagation
- [ ] ✅ Middleware (client + server, full lifecycle)
- [ ] ✅ mTLS
- [ ] ✅ Generic client (без кодогенерации)
- [ ] ✅ Retry (per-call attempts)
- [ ] ❌ gRPC-Web (для браузерных клиентов)
- [ ] ❌ gRPC reflection (server reflection protocol)
- [ ] ❌ Load balancing: round-robin / pick-first / custom LB policy
- [ ] ❌ Timeout backoff (экспоненциальный backoff для retry в gRPC)
- [ ] ❌ Health check protocol (grpc.health.v1)
- [ ] ❌ Keepalive PING управление

### GraphQL

- [ ] ❌ Schema definition
- [ ] ❌ Query / Mutation / Subscription
- [ ] ❌ DataLoader (batching N+1 queries)
- [ ] ❌ Persisted queries

---

## 15. Кодогенерация & Contract-First

### OpenAPI / Swagger

- [ ] ✅ OpenAPI 3.0.0 — генерация server handlers + client
- [ ] ✅ Swagger 2.0 — генерация server handlers + client
- [ ] ❌ OpenAPI 3.1
- [ ] ❌ Генерация OpenAPI spec из кода (code-first) — **отсутствует в userver**
- [ ] ❌ Validation request/response по схеме в runtime

### JSON Schema / Type Generation

- [ ] ✅ Генерация C++ типов из JSON Schema
- [ ] ✅ Optional / Required / Defaulted поля
- [ ] ✅ allOf / oneOf (с и без дискриминатора)
- [ ] ✅ Enum (int + string)
- [ ] ✅ Custom type mapping
- [ ] ✅ Валидаторы (min/max, pattern, minItems)
- [ ] ❌ anyOf
- [ ] ❌ Recursive / self-referencing schemas
- [ ] ❌ Генерация из Protobuf

### Contract Testing

- [ ] ❌ Consumer-driven contract testing (Pact)
- [ ] ❌ Provider verification

---

## 16. Testing

### Unit Testing

- [ ] ✅ Coroutine-aware unit tests (UTEST макрос)
- [ ] ✅ Benchmarks (Google Benchmark)
- [ ] ❌ Property-based testing (fuzzing-like)
- [ ] ❌ Parameterized tests с типизированными параметрами из конфига

### Integration / Functional Testing

- [ ] ✅ Запуск сервиса в тесте (в том же процессе или subprocess)
- [ ] ✅ HTTP test client (async)
- [ ] ✅ PostgreSQL test fixture (real DB)
- [ ] ✅ Redis test fixture
- [ ] ✅ Kafka test fixture (mock broker + real broker)
- [ ] ✅ MongoDB test fixture
- [ ] ✅ gRPC test utilities
- [ ] ❌ WireMock / MockServer для HTTP downstream (сейчас только через testsuite)
- [ ] ❌ Contract verification в тестах

### Test Controls

- [ ] ✅ Testpoints (управление потоком выполнения из теста)
- [ ] ✅ Dynamic config override в тестах
- [ ] ✅ Metrics assertion
- [ ] ✅ Log capture
- [ ] ✅ Mock clock (контроль времени)
- [ ] ✅ Error injection для БД и брокеров
- [ ] ❌ Network chaos (задержки, packet loss, connection reset) из коробки
- [ ] ❌ Snapshot testing (golden files для HTTP responses / JSON)

### Performance Testing

- [ ] ❌ Built-in load test runner (хотя бы simple wrk-style)
- [ ] ❌ Performance regression detection в CI

---

## 17. Developer Experience

### Scaffolding & Templates

- [ ] ✅ Service template (структура, CMake, конфиги)
- [ ] ✅ Примеры для всех компонентов (45+ samples)
- [ ] ❌ CLI для генерации нового сервиса / handler / component
- [ ] ❌ Plugin / extension marketplace

### Build System

- [ ] ✅ CMake интеграция
- [ ] ✅ Conan пакет
- [ ] ❌ Bazel support
- [ ] ❌ vcpkg пакет
- [ ] ❌ Docker image с готовым toolchain

### Разработка

- [ ] ✅ Easy API (быстрое прототипирование без бойлерплейта)
- [ ] ❌ Hot reload компонентов в dev mode
- [ ] ❌ Dev mode с mock-заглушками для зависимостей
- [ ] ❌ REPL / interactive mode для отладки запросов

### Документация

- [ ] ✅ Doxygen API docs
- [ ] ✅ Примеры с аннотациями
- [ ] ❌ Changelogs / migration guides между версиями
- [ ] ❌ Runbook для типичных production проблем

---

## 18. Операционная Готовность

### Kubernetes

- [ ] ❌ Liveness / Readiness / Startup probes (стандартные endpoints)
- [ ] ❌ Graceful shutdown по SIGTERM с configurable drain timeout
- [ ] ✅ Graceful shutdown (есть, но без Kubernetes-специфичных endpoint'ов)
- [ ] ❌ Pod disruption budget awareness
- [ ] ❌ Resource limits awareness (CPU throttling detection)

### Профилирование

- [ ] ✅ Coroutine tracing (context switch профилировщик)
- [ ] ❌ CPU profiling (perf / pprof endpoint)
- [ ] ❌ Heap profiling (jemalloc / tcmalloc)
- [ ] ❌ Continuous profiling (Pyroscope / Parca) интеграция
- [ ] ❌ Flame graph из web UI

### Admin & Introspection

- [ ] ✅ Monitor listener (отдельный порт для служебных endpoints)
- [ ] ❌ `/debug/pprof` (Go-style, для heap/cpu dumps)
- [ ] ❌ `/metrics` в Prometheus формате на monitor порту
- [ ] ❌ Admin API (список активных задач, состояние пулов, force-refresh кэша)
- [ ] ❌ Dynamic log level change через HTTP (без рестарта)

### Feature Flags

- [ ] ❌ Feature flags как first-class концепт (не просто dynamic config bool)
- [ ] ❌ A/B / canary rollout (разные флаги для % трафика)
- [ ] ❌ Kill switch (мгновенно отключить функциональность)
- [ ] ❌ Интеграция с OpenFeature стандартом

### Multi-tenancy

- [ ] ❌ Tenant context propagation через весь стек
- [ ] ❌ Per-tenant конфигурация / rate limits / quotas
- [ ] ❌ Per-tenant метрики

---

## Приоритизация must-have отсутствующих фич

Отсортировано по важности для production сервисов:

| Приоритет | Категория | Фича | Обоснование |
|---|---|---|---|
| 🔴 P0 | Resilience | Circuit breaker | Без него cascade failures неизбежны |
| 🔴 P0 | Kubernetes | Liveness / Readiness probes | Обязательно для K8s деплоя |
| 🔴 P0 | Security | JWT / OIDC validation | 99% сервисов нужна auth |
| 🔴 P0 | Observability | OTLP Metrics export | OpenTelemetry стандарт де-факто |
| 🔴 P0 | Data Access | Schema migrations built-in | Нельзя деплоить без миграций |
| 🔴 P0 | Security | CORS из коробки | Любой API для браузера сломается |
| 🟠 P1 | Resilience | Retry budget | Защита от thundering herd |
| 🟠 P1 | HTTP Client | Request body streaming | Нужен для proxy / upload |
| 🟠 P1 | HTTP Client | Circuit breaker | Защита от slow downstreams |
| 🟠 P1 | DI | Request-scoped components | Стандарт в Java/C# экосистемах |
| 🟠 P1 | Messaging | Exactly-once (Kafka) | Финансы / billing требуют |
| 🟠 P1 | Messaging | Outbox pattern | Гарантированная доставка с БД |
| 🟠 P1 | Sampling | Tail-based sampling | Head-based теряет интересные trace'ы |
| 🟡 P2 | DX | OpenAPI spec generation | Contract-first становится стандартом |
| 🟡 P2 | DX | Hot reload в dev mode | Скорость разработки |
| 🟡 P2 | Observability | Slow query log | Стандарт для SQL |
| 🟡 P2 | Kafka | Schema Registry | Без него эволюция схемы опасна |
| 🟡 P2 | HTTP/3 | QUIC support | Нужен для mobile-heavy трафика |
| 🟡 P2 | Resilience | Hedged requests | Снижение tail latency |
