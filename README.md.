
Лабораторная работа №3: Асинхронная обработка IoT-телеметрии (gRPC + RabbitMQ)


Архитектура

• Приём данных: gRPC-сервер (server.py, telemetry.proto) с асинхронной отправкой сообщений в брокер по паттерну Fire-and-Forget
• Очереди и отказоустойчивость: RabbitMQ (telemetry_processing с привязкой DLX/DLK к dead_letter_queue)
• Обработка и хранение: асинхронный Python-воркер (consumer.py) + PostgreSQL в Docker
• Механизм повторов: сервис переотправки сбойных сообщений (retryer.py)
• Тестирование: нагрузочный gRPC-клиент (client.py) и проверка идемпотентности (test_idempotency.py, test_idempotency_direct.py)

Запуск проекта

1. Запуск инфраструктуры и сервисов в Docker:
bash
docker-compose -f docker-compose-db.yml up -d --build
Используйте код с осторожностью.
2. Проверка отправки телеметрии и идемпотентности:
bash
python client.py
python test_idempotency.py
Используйте код с осторожностью.

Критерии защиты


1. Развёртывание инфраструктуры (Docker)

Собраны и запущены контейнеры с gRPC-сервером, консьюмером, брокером сообщений RabbitMQ и базой данных PostgreSQL.

2. Очереди RabbitMQ и Dead Letter Exchange (DLX)

Настроена основная очередь telemetry_processing с автоматической маршрутизацией ошибочных сообщений в dead_letter_queue.

3. Обработка сообщений, идемпотентность и запись в PostgreSQL

Консьюмер (lab3_consumer) асинхронно вычитывает сообщения из очереди, отсеивает дубликаты и сохраняет уникальные записи телеметрии в PostgreSQL (COUNT(*) = 87).
