import logging

import uvicorn
from fastapi import FastAPI, HTTPException, Query

import warehouse

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")

app = FastAPI(title="Сервис заявок")

# заранее подготовленная заявка, хранится в памяти
orders = {
    "R-1001": {
        "id": "R-1001",
        "well": "W-203",
        "type": "ремонт",
        "status": "в работе",
        "description": "Замена электроцентробежного насоса",
        "parts": [{"sku": "P-42", "quantity": 3}, {"sku": "P-17", "quantity": 1}],
    },
}


@app.get("/orders/{order_id}")
async def get_order(order_id: str):
    # склад здесь не нужен, поэтому заявка открывается даже когда склад тормозит
    if order_id not in orders:
        raise HTTPException(404, f"Заявка {order_id} не найдена")
    return orders[order_id]


@app.get("/parts/{sku}/availability")
async def check_parts(sku: str, quantity: int = Query(ge=1)):
    try:
        result = await warehouse.check_availability(sku, quantity)
    except warehouse.UnknownPart:
        raise HTTPException(404, f"Артикул {sku} неизвестен складу")
    except warehouse.BadRequest:
        raise HTTPException(400, "Склад отклонил запрос как некорректный")
    return {"sku": sku, "quantity": quantity, **result}


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000)
