import json, os, random, time
import pika
import logging

QUEUE = "well.repair.requests"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("Диспетчер")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.queue_declare(queue=QUEUE, durable=True)
wells = ["W-101", "W-102", "W-203", "W-305"]
id = 0
while True:
    req = {"id": str(id), "well": random.choice(wells),
           "type": random.choice(["ремонт", "обслуживание"])}
    ch.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=json.dumps(req, ensure_ascii=False).encode(),
        properties=pika.BasicProperties(delivery_mode=2, message_id=req["id"]),  # persistent
    )
    log.info(f"Отправлена заявка {req}")
    id+=1
    time.sleep(5)