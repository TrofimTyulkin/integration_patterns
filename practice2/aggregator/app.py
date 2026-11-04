import json, logging, os
import pika

ESTIMATE_PARTS = "estimate.parts"
TIMEOUT = int(os.getenv("AGGREGATION_TIMEOUT", "20"))  # сколько ждать недостающие расчеты

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("Агрегатор")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.queue_declare(queue=ESTIMATE_PARTS, durable=True)

pending = {}     # correlation_id -> состояние сборки сметы
finished = set() # уже отправленные сметы чтобы распознать опоздавшие расчеты

def publish_estimate(request_id, timed_out=False):
    state = pending.pop(request_id)
    finished.add(request_id)
    items = [state["parts"][i] for i in sorted(state["parts"])]
    received = {item["type"] for item in items}
    estimate = {
        "request_id": request_id,
        "well": state["well"],
        "status": "complete" if len(items) == state["total"] else "incomplete",
        "items": [{"type": i["type"], "cost_rub": i["cost_rub"], "days": i["days"]} for i in items],
        "total_cost_rub": sum(i["cost_rub"] for i in items),
        "total_days": sum(i["days"] for i in items),
        "missing": [t for t in state["types"] if t not in received],
    }
    ch.basic_publish(
        exchange="",
        routing_key=state["reply_to"],
        body=json.dumps(estimate, ensure_ascii=False).encode(),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                        correlation_id=request_id),
    )
    if timed_out:
        log.warning("Заявка %s: тайм-аут, отправлена неполная смета (%d из %d), нет: %s",
                    request_id, len(items), state["total"], ", ".join(estimate["missing"]))
    else:
        log.info("Заявка %s: собраны все %d расчета, смета на %s руб -> %s",
                 request_id, state["total"], estimate["total_cost_rub"], state["reply_to"])

def on_part(ch, method, props, body):
    result = json.loads(body)
    request_id = props.correlation_id
    headers = props.headers or {}

    if request_id in finished:
        log.warning("Заявка %s: расчет '%s' опоздал, смета уже отправлена", request_id, result["type"])
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    state = pending.get(request_id)
    if state is None:  # если первая часть заявки то заводим состояние и запускаем таймер
        state = pending[request_id] = {
            "total": headers["parts_total"],
            "types": headers["parts_types"],
            "reply_to": headers["initiator_reply_to"],
            "well": result["well"],
            "parts": {},
        }
        state["timer"] = conn.call_later(TIMEOUT, lambda: publish_estimate(request_id, timed_out=True))

    state["parts"][headers["part_index"]] = result  # повторная доставка той же части просто перезапишется
    log.info("Заявка %s: получен расчет '%s' (%d из %d)",
             request_id, result["type"], len(state["parts"]), state["total"])
    ch.basic_ack(delivery_tag=method.delivery_tag)

    if len(state["parts"]) == state["total"]:  # условие завершения: все части на месте
        conn.remove_timeout(state["timer"])  # отмена отправки сообщения о сбое
        publish_estimate(request_id)

ch.basic_consume(queue=ESTIMATE_PARTS, on_message_callback=on_part)
ch.start_consuming()
