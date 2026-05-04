# Лабораторная работа: Kafka

## База

Проект по теме Kafka. Есть API для добавления оценок студентов, Kafka для передачи сообщений, отдельный сервис обработки данных и PostgreSQL для хранения.

Сервисы:

- `api-service` - принимает HTTP-запросы, отправляет оценки в Kafka, отдает поиск и отчеты.
- `data-service` - читает сообщения из Kafka и пишет данные в PostgreSQL.
- `postgres` - база данных.
- `kafka` - брокер сообщений.
- `zookeeper` - нужен для Kafka в этом docker-compose.

API доступно на:

```text
http://localhost:18000
```

## Запуск

```bash
docker compose up --build
```

Остановка:

```bash
docker compose down
```

Остановка с удалением данных:

```bash
docker compose down -v
```

## Проверка

Health:

```bash
curl http://localhost:18000/health
```

Добавить оценку:

```bash
curl -X POST http://localhost:18000/grades \
  -H "Content-Type: application/json" \
  -d "{\"student_name\":\"Ivan Petrov\",\"group_name\":\"IKBO-01\",\"subject\":\"Math\",\"grade\":5}"
```

Добавить еще данные:

```bash
curl -X POST http://localhost:18000/grades \
  -H "Content-Type: application/json" \
  -d "{\"student_name\":\"Anna Smirnova\",\"group_name\":\"IKBO-01\",\"subject\":\"Math\",\"grade\":4}"

curl -X POST http://localhost:18000/grades \
  -H "Content-Type: application/json" \
  -d "{\"student_name\":\"Ivan Petrov\",\"group_name\":\"IKBO-01\",\"subject\":\"Cloud Computing\",\"grade\":5}"
```

Поиск:

```bash
curl "http://localhost:18000/grades?student=Ivan"
curl "http://localhost:18000/grades?subject=Math"
```

Отчеты:

```bash
curl http://localhost:18000/reports/top-students
curl http://localhost:18000/reports/subject-average
curl http://localhost:18000/reports/group-average
```

## База данных

В PostgreSQL две таблицы:

- `students`
- `grades`

Связь:

```text
grades.student_id -> students.id
```

## Структура

```text
.
├── api-service/
├── data-service/
├── db/
├── docker-compose.yml
├── requests.http
└── README.md
```

## CI

GitHub Actions лежит тут:

```text
.github/workflows/ci.yml
```

Он проверяет `docker compose config`, сборку образов и базовый запуск проекта.
