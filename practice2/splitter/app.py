import json, logging, os
import pika

REQUESTS = "repair.requests"
PARTS = "repair.parts"              # выход разделителя -> вход маршрутизатора
ESTIMATE_PARTS = "estimate.parts"   # вход агрегатора: сюда исполнители присылают расчеты

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("Разделитель")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.queue_declare(queue=REQUESTS, durable=True)
ch.queue_declare(queue=PARTS, durable=True)
ch.basic_qos(prefetch_count=1)

def on_request(ch, method, props, body):
    req = json.loads(body)
    works = req["works"]
    all_types = [w["type"] for w in works]
    for index, work in enumerate(works, start=1):
        part = {"request_id": req["request_id"], "well": req["well"], "work": work}
        ch.basic_publish(
            exchange="",
            routing_key=PARTS,
            body=json.dumps(part, ensure_ascii=False).encode(),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
                correlation_id=req["request_id"],  # все части одной заявки связаны одним ID
                reply_to=ESTIMATE_PARTS,            # исполнитель ответит агрегатору
                headers={
                    "part_index": index,            # Message Sequence: позиция
                    "parts_total": len(works),      # Message Sequence: размер
                    "parts_types": all_types,       # чтобы агрегатор знал каких расчетов не хватает
                    "initiator_reply_to": props.reply_to,  # куда агрегатор отправит итоговую смету
                },
            ),
        )
    log.info("Заявка %s разделена на %d части: %s", req["request_id"], len(works), ", ".join(all_types))
    ch.basic_ack(delivery_tag=method.delivery_tag)

ch.basic_consume(queue=REQUESTS, on_message_callback=on_request)
ch.start_consuming()
