# Архитектура и план

## 1. Анализ

ТЗ требует четыре HTTP-операции, PostgreSQL, историю и атомарность. Критерий корректности: balance >= 0, balance = SUM(operations.amount), у генерации одна debit и не более одной refund, refund только при failed; payment_id глобально уникален. Очереди и внешние провайдеры не нужны. Цель — минимально достаточная архитектура, не распределённая система.

Порядок работ: (1) описать инварианты и HTTP-контракты; (2) создать таблицы с FK/CHECK/UNIQUE; (3) реализовать транзакции и идемпотентность; (4) добавить API, обработку ошибок, lifecycle; (5) написать тесты на реальном PostgreSQL, включая contention и rollback; (6) проверить failure modes и документировать ограничения.

## 2. Слои и стек

Python 3.12, FastAPI, SQLAlchemy Core, Psycopg 3, PostgreSQL 16. Синхронные обработчики FastAPI работают в threadpool; один Engine на процесс, ограниченный пул соединений. SQLAlchemy Core выбран для явного SQL и границ транзакций. Нет ORM identity map, фоновых задач и собственных очередей. Транзакции короткие, без внешних I/O внутри.

```mermaid
flowchart TD
    Client[Client / simulated provider] --> API[FastAPI routes and Pydantic]
    API --> Service[CreditsService]
    Service --> DB[(PostgreSQL)]
    DB --- A[accounts]
    DB --- G[generations]
    DB --- O[operations]
```

## 3. Схема и ограничения

```mermaid
erDiagram
    accounts ||--o{ generations : owns
    accounts ||--o{ operations : owns
    generations o|--o{ operations : relates
    accounts {
      string user_id PK
      numeric balance
    }
    generations {
      uuid id PK
      string user_id FK
      string status
      bigint cost
      string idempotency_key
      timestamp created_at
      timestamp completed_at
    }
    operations {
      bigint id PK
      string user_id FK
      string kind
      bigint amount
      string payment_id UK
      uuid generation_id FK
      timestamp created_at
    }
```

База: CHECK неотрицательного баланса, допустимых статусов, положительной цены, согласованности completed_at и статуса, формы и знака операции; UNIQUE payment_id, (generation_id, kind), (user_id, idempotency_key); составной FK привязывает ledger к владельцу генерации. NULL в UNIQUE PostgreSQL не конфликтует по умолчанию. Индекс (user_id,id) ускоряет историю. Ledger — append-only на уровне приложения, не криптографический журнал и не запрещённый на уровне DB-привилегий UPDATE. Согласованность суммы ledger и баланса обеспечивают атомарные операции сервиса, а не один межтабличный CHECK.

Баланс хранится как NUMERIC(38,0) во избежание практического переполнения при накоплении отдельных BIGINT-пополнений; API суммы — Python int. Теоретическая граница остаётся, см. аудит. ID операций могут иметь пропуски после rollback, это нормально. Сортировка по ID отражает порядок вставок, а время now() — начало транзакции, не точный порядок commit.

## 4. Транзакции

Все изменения используют `with engine.begin()`: commit после успешного выхода, rollback при исключении, возврат соединения в пул. `READ COMMITTED` достаточно: изменения защищены блокировками и уникальными индексами. Бизнес-ошибки выбрасываются внутри транзакции; обработка HTTP выполняется снаружи. Нет автоматических ретраев с неопределённым исходом.

### Пополнение

1. INSERT account ON CONFLICT DO NOTHING (создание счёта по необходимости).
2. SELECT account FOR UPDATE (сериализация записей конкретного пользователя).
3. INSERT ledger topup ON CONFLICT(payment_id) DO NOTHING RETURNING id.
4. Если запись новая — атомарно увеличить balance. Если конфликт — отдельный SELECT квитанции; при совпадении payload вернуть прежний результат, иначе 409 и rollback. Отдельный SQL-оператор важен: READ COMMITTED получает свежий snapshot после ожидания уникального индекса.
5. COMMIT перед HTTP response.

### Создание генерации

```mermaid
sequenceDiagram
    participant A as Request A
    participant B as Request B
    participant P as PostgreSQL
    A->>P: BEGIN; SELECT account FOR UPDATE
    B->>P: BEGIN; SELECT account FOR UPDATE (wait)
    A->>P: UPDATE balance - 10 WHERE balance >= 10
    A->>P: INSERT generation + ledger debit
    A->>P: COMMIT
    P-->>B: lock acquired, balance now 0
    B->>P: conditional UPDATE returns no row
    B->>P: ROLLBACK
    A-->>A: HTTP 201
    B-->>B: HTTP 402
```

Опциональный ключ проверяется после блокировки счёта, до списания; повтор возвращает существующую генерацию, даже если средств уже нет. Состояние при replay может быть уже terminal. Неуспешный debit не сохраняет ключ. Без ключа повторить запрос безопасно нельзя: невозможно различить новый заказ и повтор предыдущего.

### Завершение

`SELECT generation FOR UPDATE`; отсутствует — 404; совпавший финальный статус — неизменённый ответ; другой финальный статус — 409. Для pending и ok=false: UPDATE account + stored cost; INSERT refund; UPDATE generation failed; COMMIT. Для ok=true только UPDATE generation done. При сбое любой шаг откатывается. Повторная доставка callback безопасна даже с нескольких API-процессов. Первый зафиксированный финальный результат побеждает.

Порядок блокировок: topup и create блокируют один счёт, create не блокирует существующую генерацию (обычный MVCC SELECT для replay); complete блокирует существующую генерацию, затем счёт при refund. Создание новой генерации не ждёт существующую строку. В заявленных операциях нет обратного пути ожидания той же существующей генерации. При добавлении пакетных операций порядок надо пересмотреть. Таймауты и обработка 40P01 остаются защитой, а не доказательством отсутствия всех deadlock.

### Истечение зависших генераций

Провайдер может не ответить никогда, и тогда кредиты заморожены навсегда. Фоновая asyncio-задача в lifespan раз в `EXPIRE_EVERY_SECONDS` выбирает `pending` старше `PENDING_TIMEOUT_SECONDS` (до 100 за проход, сначала самые старые) и для каждой вызывает `complete(ok=False)` в отдельной транзакции. Отдельного кода возврата нет: та же блокировка строки, та же проверка статуса, тот же UNIQUE(generation_id, kind). Гонка с поздним ответом провайдера разрешается правилом «первый зафиксированный результат побеждает»: проигравший провайдер получает 409, проигравшее истечение пропускает задачу. Несколько процессов API могут выполнять проверку одновременно без двойного возврата. Без очередей и cron; ограничение — время ожидания задаётся одно на все генерации.

### Чтение баланса

Один SELECT с LEFT JOIN обеспечивает общий snapshot для баланса и операций. Два отдельных SELECT под READ COMMITTED могут увидеть разные commits. Для нового пользователя — 0 и [].

## 5. Сетевые сбои и ACK

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as PostgreSQL
    C->>A: POST generations, Idempotency-Key: k
    A->>P: debit + generation + ledger
    P-->>A: COMMIT
    A--xC: response lost
    C->>A: retry with same k
    A->>P: lock account and find existing k
    P-->>A: same generation UUID
    A-->>C: 201, current status
```

Обрыв HTTP после commit не отменяет транзакцию. Даже потеря ответа на сам COMMIT даёт неизвестный исход: сервер мог зафиксировать изменения. Клиент повторяет topup с payment_id, complete с тем же ID/ok, create с тем же Idempotency-Key. Без ключа create нельзя повторять вслепую. 503 и Retry-After не являются гарантией rollback. Для автоматических ретраев клиента — ограниченный exponential backoff + jitter, не повторять 402/409/422 без нового решения пользователя. Одинаковый ключ нельзя заменять новым при транспортном сбое.

Брокер исключён из ТЗ. Если позже появится реальный провайдер: в одной транзакции debit+generation+outbox; отдельный relay публикует с publisher confirms; повтор публикации возможен; worker дедуплицирует по стабильному generation_id; ACK после фиксации локального результата, а не до. Потерянный ACK вызывает redelivery, а не повторный финансовый эффект. Для внешней генерации нужен idempotency key провайдера или reconciliation, иначе exactly-once внешнего вызова недостижим. Таймаут RPC не равен failed: внешний результат может прийти позже, поэтому требуется политика reconciliation и явный pending timeout. В текущей реализации этих механизмов нет и они не нужны для имитации callback.
