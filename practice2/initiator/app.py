import json, logging, os, random, uuid
import pika

REQUESTS = "repair.requests"  # вход составного обработчика
REPLY_QUEUE = "repair.estimates.initiator"  # обратный адрес
INTERVAL = int(os.getenv("INTERVAL", "15"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("Инициатор")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.queue_declare(queue=REQUESTS, durable=True)
ch.queue_declare(queue=REPLY_QUEUE, durable=True)

WELLS = ["W-101", "W-102", "W-203", "W-305"]
TITLES = {"drilling": "бурение", "electrical": "электрика", "logistics": "логистика"}

def make_works():
    works = [
        {"type": "drilling", "depth_m": random.choice([800, 1200, 1500, 2100])},
        {"type": "electrical", "equipment": "ЭЦН", "power_kw": random.choice([45, 90, 125])},
        {"type": "logistics", "distance_km": random.randint(50, 600), "trucks": random.randint(1, 4)},
    ]
    works = random.sample(works, k=random.randint(2, 3))
    # иногда в заявке вид работ, для которого нет исполнителя -> Invalid Message Channel
    if random.random() < 0.25:
        works.append({"type": "cementing", "volume_m3": 30})
    return works

def send_request():
    request_id = f"REQ-{uuid.uuid4().hex[:6]}"
    req = {"request_id": request_id, "well": random.choice(WELLS), "works": make_works()}
    ch.basic_publish(
        exchange="",
        routing_key=REQUESTS,
        body=json.dumps(req, ensure_ascii=False).encode(),
        properties=pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
            correlation_id=request_id,  # по нему инициатор узнает ответ
            reply_to=REPLY_QUEUE,  # куда вернуть сводную смету
        ),
    )
    log.info("Отправлена заявка %s по скважине %s: %s", request_id, req["well"],
             ", ".join(w["type"] for w in req["works"]))
    conn.call_later(INTERVAL, send_request)

def rub(value):
    return f"{value:,}".replace(",", " ")

def on_estimate(ch, method, props, body):
    est = json.loads(body)
    lines = [f"Смета {props.correlation_id} по скважине {est['well']}: "
             f"{'ПОЛНАЯ' if est['status'] == 'complete' else 'НЕПОЛНАЯ'}"]
    for item in est["items"]:
        lines.append(f"    {TITLES.get(item['type'], item['type']):<10} {rub(item['cost_rub']):>12} руб  {item['days']:>3} дн")
    lines.append(f"    {'ИТОГО':<10} {rub(est['total_cost_rub']):>12} руб  {est['total_days']:>3} дн")
    if est["missing"]:
        lines.append(f"    нет расчета: {', '.join(est['missing'])}")
    log.info("\n".join(lines))
    ch.basic_ack(delivery_tag=method.delivery_tag)

ch.basic_consume(queue=REPLY_QUEUE, on_message_callback=on_estimate)
conn.call_later(2, send_request)
ch.start_consuming()
