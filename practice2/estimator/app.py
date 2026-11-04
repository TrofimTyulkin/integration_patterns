import json, logging, math, os, random
import pika

WORK_TYPE = os.environ["WORK_TYPE"]  # drilling / electrical / logistics
QUEUE = f"works.{WORK_TYPE}"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger(f"Исполнитель-{WORK_TYPE}")

conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost")))
ch = conn.channel()
ch.queue_declare(queue=QUEUE, durable=True)
ch.basic_qos(prefetch_count=1)

# у каждого исполнителя свой расчет стоимости
def estimate(work):
    if WORK_TYPE == "drilling":
        return work["depth_m"] * 4500, math.ceil(work["depth_m"] / 300)
    if WORK_TYPE == "electrical":
        return 150_000 + work["power_kw"] * 12_000, 3
    if WORK_TYPE == "logistics":
        return work["distance_km"] * work["trucks"] * 180, math.ceil(work["distance_km"] / 400) + 1
    raise ValueError(f"неизвестный вид работ {WORK_TYPE}")

def on_work(ch, method, props, body):
    part = json.loads(body)
    conn.sleep(random.uniform(1, 4))  # расчет занимает время и ответы приходят в разном порядке
    cost, days = estimate(part["work"])
    result = {"request_id": part["request_id"], "well": part["well"], "type": WORK_TYPE,
              "cost_rub": cost, "days": days}
    # отвечаем туда, куда указал отправитель с тем же correlation_id и заголовками
    ch.basic_publish(
        exchange="",
        routing_key=props.reply_to,
        body=json.dumps(result, ensure_ascii=False).encode(),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                        correlation_id=props.correlation_id, headers=props.headers),
    )
    log.info("Заявка %s: %s руб, %s дн -> %s", props.correlation_id, cost, days, props.reply_to)
    ch.basic_ack(delivery_tag=method.delivery_tag)

ch.basic_consume(queue=QUEUE, on_message_callback=on_work)
ch.start_consuming()
