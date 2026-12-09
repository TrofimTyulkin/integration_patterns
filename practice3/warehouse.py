import asyncio
import logging
import os

import httpx
from dotenv import load_dotenv

from circuit_breaker import CircuitBreaker

load_dotenv()  # настройки из .env, если файла нет - берутся значения по умолчанию

WAREHOUSE_URL = os.getenv("WAREHOUSE_URL", "http://localhost:8081")
TIMEOUT = float(os.getenv("WAREHOUSE_TIMEOUT", "2"))  # сколько пользователь ждет ответа склада, с
RETRIES = int(os.getenv("WAREHOUSE_RETRIES", "1"))  # повторов при 503 и ошибке соединения
MAX_REQUESTS = int(os.getenv("WAREHOUSE_MAX_REQUESTS", "10"))  # одновременных запросов к складу
BREAKER_FAILURES = int(os.getenv("BREAKER_FAILURES", "5"))
BREAKER_OPEN_SECONDS = int(os.getenv("BREAKER_OPEN_SECONDS", "15"))

log = logging.getLogger("Склад")

client = httpx.AsyncClient(base_url=WAREHOUSE_URL, timeout=TIMEOUT)
slots = asyncio.Semaphore(MAX_REQUESTS)  # Bulkhead: ограничение одновременных запросов к складу
breaker = CircuitBreaker(BREAKER_FAILURES, BREAKER_OPEN_SECONDS)


class UnknownPart(Exception):
    pass  # склад ответил 404


class BadRequest(Exception):
    pass  # склад ответил 400


async def ask_warehouse(sku, quantity):
    resp = await client.get(f"/v1/parts/{sku}/availability", params={"quantity": quantity})
    if resp.status_code == 404:
        raise UnknownPart()
    if resp.status_code == 400:
        raise BadRequest()
    resp.raise_for_status()  # 503 и другие ошибки
    return resp.json()["available"]


async def ask_with_retry(sku, quantity):
    # запрос только читает остаток, поэтому повторить его безопасно
    for attempt in range(RETRIES + 1):
        try:
            return await ask_warehouse(sku, quantity)
        except (httpx.ConnectError, httpx.HTTPStatusError):
            if attempt == RETRIES:
                raise
            log.info("%s: склад не ответил, повторяем запрос", sku)
            await asyncio.sleep(0.2)


def unknown(reason, message):
    return {"status": "unknown", "reason": reason, "message": message}


async def check_availability(sku, quantity):
    if not breaker.allow():
        return unknown("circuit_open", f"Склад недоступен, повторите проверку через {breaker.wait_time():.0f} с")
    if slots.locked():
        # все слоты заняты медленными запросами, в очередь не ставим
        return unknown("busy", "Слишком много проверок наличия, повторите через несколько секунд")

    async with slots:
        try:
            # общий срок ожидания вместе с повтором
            available = await asyncio.wait_for(ask_with_retry(sku, quantity), TIMEOUT)
        except (UnknownPart, BadRequest):
            breaker.success()  # склад ответил по контракту, значит работает
            raise
        except (asyncio.TimeoutError, httpx.TimeoutException):
            log.warning("%s: склад не ответил за %s с", sku, TIMEOUT)
            breaker.failure()
            return unknown("timeout", "Склад не ответил вовремя, наличие неизвестно. Повторите проверку позже")
        except (httpx.HTTPError, KeyError, ValueError):
            log.warning("%s: склад недоступен", sku)
            breaker.failure()
            return unknown("unavailable", "Склад временно недоступен, наличие неизвестно. Повторите проверку позже")

    breaker.success()
    if available:
        return {"status": "available", "message": "Запчастей достаточно"}
    return {"status": "not_enough", "message": "Запчастей на складе не хватает"}
