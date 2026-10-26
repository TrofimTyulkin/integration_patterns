# Задание 2: изменение цены на баррель

Отдел трейдинга публикует новую цену на баррель. Ее независимо и одновременно должны получить
Бухгалтерия, Нефтебаза и Аналитический отдел, каждый свою копию.

## Шаблон: публикация-подписка (Publish-Subscribe Channel)

Трейдинг публикует цену в `fanout`-exchange `oil.price`. У каждого отдела **своя очередь**, привязанная
к этому exchange, поэтому каждый получает копию и отделы не конкурируют друг с другом.

```
                        ┌─► oil.price.accounting ─► accounting ─── nack / TTL ─┐
trading ─► [oil.price] ─┼─► oil.price.oil_depot  ─► oil-depot  ─── nack / TTL ─┼─► [oil.price.dlx] ─┬─► oil.price.dlq.accounting ─┐
           (fanout)     └─► oil.price.analytics  ─► analytics  ─── nack / TTL ─┘     (direct)       ├─► oil.price.dlq.oil_depot  ─┼─► dlq-monitor
                                                                                                    └─► oil.price.dlq.analytics  ─┘
```

## Состав

| Сервис | Папка | Что делает |
|---|---|---|
| `rabbitmq` | — | брокер, образ `rabbitmq:3-management` |
| `trading` | [trading/](trading/) | раз в 5 секунд публикует цену `{id, grade, price_usd}` в `oil.price` |
| `accounting`, `oil-depot`, `analytics` | [department/](department/) | один образ, три экземпляра (отдел задается через `DEPARTMENT`). У каждого отдела своя обработка: бухгалтерия пересчитывает в рубли, нефтебаза обновляет отпускную цену, аналитика считает изменение к предыдущей цене |
| `dlq-monitor` | [dlq_monitor/](dlq_monitor/) | читает DLQ всех отделов и пишет в лог, откуда и почему пришло сообщение |

## Дополнительные шаблоны

### Durable Subscriber

Очереди отделов именованные и `durable`, сообщения persistent. Если отдел временно выключен,
цены копятся в его очереди и будут обработаны после запуска.

### Dead Letter Channel

У каждого отдела своя DLQ: `oil.price.dlq.<отдел>`.
- Очередь отдела объявлена с `x-dead-letter-exchange: oil.price.dlx` и `x-dead-letter-routing-key: <отдел>`.
- `oil.price.dlx` — это `direct`-exchange: по ключу отдела он кладет сообщение в DLQ именно этого отдела.

Сообщение попадает в DLQ в двух случаях:
1. **`rejected`.** Отдел не смог обработать сообщение и сделал `basic_nack(requeue=False)`. Для демонстрации каждый отдел
   независимо «падает» со случайной вероятностью `FAIL_RATE` (по умолчанию 0.2), поэтому одно и то же сообщение
   один отдел обрабатывает, а другой отправляет в свою DLQ. Некорректная цена (не число или ≤ 0) тоже отклоняется.
2. **`expired`.** Сообщение пролежало в очереди дольше `x-message-ttl` (60 с): цена устарела.

Причину и исходную очередь `dlq-monitor` берет из заголовка `x-death`, который добавляет RabbitMQ.

## Запуск и проверка

```bash
docker compose up -d --build
docker compose logs -f
```

Что видно в логах:
- каждую цену получают все три отдела;
- при случайном сбое у одного отдела в логе `dlq-monitor` появляется `[analytics] из очереди oil.price.analytics, причина: rejected`, а остальные отделы обрабатывают то же сообщение как обычно.

Проверка TTL: `docker compose stop analytics`. Примерно через минуту в мониторе появятся сообщения с причиной `expired`.
После `docker compose start analytics` отдел получит цены, которые еще не устарели.

Чтобы увидеть, как сообщения копятся в DLQ в UI (http://localhost:15672 → Queues), остановите монитор: `docker compose stop dlq-monitor`.

Частоту сбоев можно поменять для отдельного отдела в `docker-compose.yml`, например
`environment: { <<: *env, DEPARTMENT: analytics, FAIL_RATE: "0.5" }`.

## Ограничения

- Цены, опубликованные **до того**, как отделы создали свои очереди (первые секунды после старта), никуда не попадут:
  у `fanout`-exchange еще нет привязок. Дальше очереди уже существуют и копят сообщения, даже когда отдел выключен.
- Если поменять тип exchange или аргументы очередей, нужно пересоздать брокер (`docker compose down`), иначе RabbitMQ вернет `PRECONDITION_FAILED`.
