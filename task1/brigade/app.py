import json, os, random, time
import pika
import logging

QUEUE = "well.repair.requests"
NAME = os.getenv("BRIGADE_NAME", "Бригада")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("NAME")
conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.queue_declare(queue=QUEUE, durable=True)
ch.basic_qos(prefetch_count=1)  # не брать новую заявку, пока не закончена текущая

def on_request(ch, method, props, body):
    req = json.loads(body)
    log.info(f"[{NAME}] выехала на скважину {req['well']} (заявка {req['id']} от {props})")
    time.sleep(random.uniform(3, 6))  # работа
    ch.basic_ack(delivery_tag=method.delivery_tag)  # только после ack сообщение удаляется
    log.info(f"[{NAME}] заявка {req['id']} выполнена")

ch.basic_consume(queue=QUEUE, on_message_callback=on_request, consumer_tag=NAME)  # auto_ack=False
ch.start_consuming()