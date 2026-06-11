# PostgreSQL to Kafka ETL

Данный проект представляет собой локальную event-driven архитектуру,
построенную на базе Apache Kafka и Debezium.

Система реализует механизм Change Data Capture (CDC), при котором все изменения
в базе данных PostgreSQL автоматически передаются в Kafka-топики в режиме
реального времени.

## Компоненты и взаимосвязи

Проект включает в себя:

- PostgreSQL — источник данных
- Apache Kafka — брокер сообщений и event streaming платформа
- Kafka Connect — слой интеграции данных
- Debezium Connector — механизм CDC для PostgreSQL
- Debezium UI — интерфейс управления коннекторами
- Kafka UI — визуализация топиков и сообщений
- Prometheus — сбор метрик
- Grafana — визуализация метрик
- Consumer приложение (Go) — чтение событий из Kafka

PostgreSQL
   ↓ (WAL / CDC)
Debezium Connector (Kafka Connect)
   ↓
Kafka topics
   ↓
Consumer приложения (Go)

## Запуск приложения

### 1. Запуск инфраструктуры

`docker compose up -d`

### 2. Создание и наполнение БД

#### Создание таблиц

`docker exec -i postgres psql -h 127.0.0.1 -U postgres-user -d customers < create_db.sql`

Ожидаемый вывод:

```
CREATE TABLE
CREATE TABLE
```

#### Добавление записей

`docker exec -i postgres psql -h 127.0.0.1 -U postgres-user -d customers < fill_db.sql`

Ожидаемый вывод:

```
INSERT 0 1
INSERT 0 1
INSERT 0 1
INSERT 0 1
INSERT 0 1
INSERT 0 1
INSERT 0 1
INSERT 0 1
INSERT 0 1
```

### 3. Настройка Debezium-коннектора

Настройки коннектора хранятся в файле connector-truncate.json

#### Применение настроек

`curl -X PUT -H 'Content-Type: application/json' --data @connector-truncate.json http://localhost:8083/connectors/pg-connector/config | jq`

Ожидаемый вывод:

```
{
  "name": "pg-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "postgres-user",
    "database.password": "postgres-pw",
    "database.dbname": "customers",
    "database.server.name": "customers",
    "table.include.list": "public.users,public.orders",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "topic.prefix": "customers",
    "topic.creation.enable": "true",
    "topic.creation.default.replication.factor": "-1",
    "topic.creation.default.partitions": "-1",
    "skipped.operations": "none",
    "name": "pg-connector"
  },
  "tasks": [],
  "type": "source"
}
```

### 4. Запуск консьюмера

`go run consumer/main.go`

Ожидаемый вывод:

```
Consumer started...
Waiting for CDC events...
========================================
Topic: customers.public.users
Partition: 0
Offset: 0
Key:
Value: John Doe john@example.com
========================================
========================================
Topic: customers.public.users
Partition: 0
Offset: 1
Key:
Value: Jane Smith jane@example.com
========================================

...
```

## Проверка работоспособности решения

#### Проверка наличия нужных топиков

В Kafka UI по адресу http://localhost:8085/ui/clusters/kraft/all-topics должны быть топики

customers.public.users
customers.public.orders


#### Проверка доступных коннекторов

`curl localhost:8083/connector-plugins | jq`

Ожидаемый вывод:

```
...
  {
    "class": "io.debezium.connector.postgresql.PostgresConnector",
    "type": "source",
    "version": "3.5.2.Final"
  },
...
```

Настройки коннектора также доступны для управление в Debezium UI по адресу http://localhost:8080/

#### Сбор метрик

Prometheus endpoint Kafka Connect:

`curl http://localhost:9876/metrics`

Ожидаемый вывод:

```
# HELP jvm_memory_pool_allocated_bytes_total Total bytes allocated in a given JVM memory pool. Only updated after GC, not continuously.
# TYPE jvm_memory_pool_allocated_bytes_total counter
jvm_memory_pool_allocated_bytes_total{pool="CodeHeap 'profiled nmethods'",} 2.4747392E7

...

jvm_memory_pool_allocated_bytes_created{pool="Metaspace",} 1.781188950447E9
jvm_memory_pool_allocated_bytes_created{pool="CodeHeap 'non-nmethods'",} 1.781188950448E9
```

## Observability

Графики доступны в веб-интерфейсах

#### Нагрузочное тестирование

`docker exec -i postgres psql -h 127.0.0.1 -U postgres-user -d customers < load_db.sql`

Ожидаемый вывод:

```
INSERT 0 2000000
INSERT 0 5000000
```

#### Prometheus:

http://localhost:9090/targets

#### Graphana:

http://localhost:3000/d/kafka-connect-overview-0


## Результат работы системы

- PostgreSQL генерирует изменения данных
- Debezium фиксирует изменения через WAL
- Kafka передаёт события в топики
- Consumer приложения читают события в реальном времени
- Prometheus и Grafana обеспечивают мониторинг системы
