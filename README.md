# integration_patterns

Практика 1 по шаблонам интеграции: обмен сообщениями через RabbitMQ.
Приложения написаны на Python ([pika](https://pypi.org/project/pika/)), каждое задание поднимается своим `docker-compose`.

| Папка | Задача | Шаблон |
|---|---|---|
| [task1](task1/) | Заявки на ремонт скважин: заявка должна попасть ровно одной бригаде | Точка-точка (Point-to-Point) + конкурирующие потребители |
| [task2](task2/) | Цена на баррель: каждый отдел получает свою копию | Публикация-подписка (Publish-Subscribe) + Dead Letter Channel |

## Запуск

Нужен только Docker.

```bash
cd task1            # или task2
docker compose up -d --build
docker compose logs -f
docker compose down
```

RabbitMQ management UI: http://localhost:15672 (guest/guest).

Оба задания используют порты `5672` и `15672`, поэтому запускайте их по очереди: перед запуском второго выполните `docker compose down` в папке первого.
