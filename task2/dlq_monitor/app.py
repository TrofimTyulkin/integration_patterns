import logging, os
import pika

DLX = "oil.price.dlx"
DEPARTMENTS = os.getenv("DEPARTMENTS", "accounting,oil_depot,analytics").split(",")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("DLQ")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)

def on_dead(ch, method, props, body):
    # RabbitMQ сам добавляет заголовок x-death: из какой очереди и почему сообщение "умерло"
    death = (props.headers or {}).get("x-death", [{}])[0]
    log.warning("[%s] из очереди %s, причина: %s, сообщение: %s",
                method.routing_key, death.get("queue"), death.get("reason"), body.decode())
    ch.basic_ack(delivery_tag=method.delivery_tag)

# один монитор читает DLQ всех отделов
for dept in DEPARTMENTS:
    dlq = f"oil.price.dlq.{dept}"
    ch.queue_declare(queue=dlq, durable=True)
    ch.queue_bind(queue=dlq, exchange=DLX, routing_key=dept)
    ch.basic_consume(queue=dlq, on_message_callback=on_dead)

ch.start_consuming()
