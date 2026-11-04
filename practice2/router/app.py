import json, logging, os
import pika

PARTS = "repair.parts"
INVALID = "repair.invalid"  # Invalid Message Channel: части, которые некому обработать

# Content-Based Router: правила маршрутизации в одном месте
ROUTES = {
    "drilling": "works.drilling",
    "electrical": "works.electrical",
    "logistics": "works.logistics",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("Маршрутизатор")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
for queue in [PARTS, INVALID, *ROUTES.values()]:
    ch.queue_declare(queue=queue, durable=True)
ch.basic_qos(prefetch_count=1)

def on_part(ch, method, props, body):
    part = json.loads(body)
    work_type = part["work"].get("type")
    target = ROUTES.get(work_type, INVALID)
    # содержимое и свойства (correlation_id, reply_to, headers) не меняются, меняется только канал
    ch.basic_publish(exchange="", routing_key=target, body=body, properties=props)
    if target == INVALID:
        log.warning("Заявка %s: нет исполнителя для '%s' -> %s", props.correlation_id, work_type, INVALID)
    else:
        log.info("Заявка %s: %s -> %s", props.correlation_id, work_type, target)
    ch.basic_ack(delivery_tag=method.delivery_tag)

ch.basic_consume(queue=PARTS, on_message_callback=on_part)
ch.start_consuming()
