import json, logging, os, random, time
import pika

EXCHANGE = "oil.price"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("Трейдинг")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
# fanout: каждая привязанная очередь получает свою копию, routing_key игнорируется
ch.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)

price, msg_id = 80.0, 0
while True:
    msg_id += 1
    price = round(price + random.uniform(-2, 2), 2)
    msg = {"id": msg_id, "grade": "Brent", "price_usd": price}
    ch.basic_publish(
        exchange=EXCHANGE,
        routing_key="",
        body=json.dumps(msg, ensure_ascii=False).encode(),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                        message_id=str(msg_id), timestamp=int(time.time())),
    )
    log.info("Опубликована цена %s", msg)
    conn.sleep(5)
