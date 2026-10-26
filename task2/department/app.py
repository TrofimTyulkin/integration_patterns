import json, logging, os, random
import pika

EXCHANGE = "oil.price"
DLX = "oil.price.dlx"
DEPT = os.environ["DEPARTMENT"]          # accounting / oil_depot / analytics
QUEUE = f"oil.price.{DEPT}"
DLQ = f"oil.price.dlq.{DEPT}"            # своя DLQ у каждого отдела
FAIL_RATE = float(os.getenv("FAIL_RATE", "0.2"))  # вероятность сбоя обработки
USD_RUB = 92.5

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger(DEPT)

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()

# Direct-exchange раскладывает "мертвые" сообщения по DLQ отделов по routing key = DEPT
ch.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
ch.queue_declare(queue=DLQ, durable=True)
ch.queue_bind(queue=DLQ, exchange=DLX, routing_key=DEPT)

# Своя очередь отдела (Durable Subscriber): цены копятся, даже если отдел временно недоступен
ch.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
ch.queue_declare(queue=QUEUE, durable=True, arguments={
    "x-dead-letter-exchange": DLX,      # куда отправлять "мертвые" сообщения
    "x-dead-letter-routing-key": DEPT,  # с каким ключом -> попадут в DLQ этого отдела
    "x-message-ttl": 60000,             # цена старше минуты неактуальна -> в DLQ
})
ch.queue_bind(queue=QUEUE, exchange=EXCHANGE)
ch.basic_qos(prefetch_count=1)

last_price = None

# Делаем разную логику для отделов
def handle(price):
    global last_price
    if DEPT == "accounting":
        log.info("Пересчет себестоимости: %.2f $/барр = %.2f руб/барр", price, price * USD_RUB)
    elif DEPT == "oil_depot":
        log.info("Обновлена отпускная цена: %.2f $/барр", price)
    elif DEPT == "analytics":
        delta = "" if last_price is None else f" (изменение {price - last_price:+.2f})"
        log.info("Новая точка в ряду цен: %.2f%s", price, delta)
    last_price = price

def on_price(ch, method, props, body):
    try:
        msg = json.loads(body)
        price = msg["price_usd"]
        if not isinstance(price, (int, float)) or price <= 0:
            raise ValueError(f"некорректная цена {price!r}")
        if random.random() < FAIL_RATE:
            raise RuntimeError("сбой обработки в отделе")  # имитация: у каждого отдела свой случайный сбой
    except (json.JSONDecodeError, KeyError, ValueError, RuntimeError) as e:
        log.error("Сообщение %s отклонено (%s) -> %s", props.message_id, e, DLQ)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return
    handle(price)
    ch.basic_ack(delivery_tag=method.delivery_tag)

ch.basic_consume(queue=QUEUE, on_message_callback=on_price, auto_ack=False)
log.info("Подписан на %s через очередь %s, DLQ: %s", EXCHANGE, QUEUE, DLQ)
ch.start_consuming()
