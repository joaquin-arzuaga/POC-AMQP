"""
complete_order.py — Producer: publica un evento OrderCompleted en RabbitMQ.

Simula que el servicio de pedidos del foodtruck marca un pedido
como COMPLETED y emite el evento correspondiente.

Uso:
    python src/complete_order.py
"""

import sys
import os
import json
import random
import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pika
from config import create_connection, EXCHANGE_NAME
from setup_topology import setup_topology

# ── Datos de prueba para generar pedidos aleatorios ──────────────────────────

CLIENTES = [
    {"name": "Lucía Pérez",    "phone": "+59899123456"},
    {"name": "Martín García",  "phone": "+59898765432"},
    {"name": "Valentina López","phone": "+59891234567"},
    {"name": "Santiago Díaz",  "phone": "+59897654321"},
    {"name": "Camila Rodríguez","phone": "+59896543210"},
]

MENU = [
    {"name": "Burger completa",   "price": 320},
    {"name": "Burger doble",      "price": 420},
    {"name": "Papas fritas",      "price": 150},
    {"name": "Papas con cheddar", "price": 190},
    {"name": "Gaseosa",           "price": 90},
    {"name": "Agua mineral",      "price": 60},
    {"name": "Onion rings",       "price": 160},
    {"name": "Nuggets x6",        "price": 200},
]

FOODTRUCK_NAME = "Truck N Roll"


def build_random_order():
    """Genera un pedido aleatorio con cliente, ítems y total."""
    order_id  = random.randint(1000, 9999)
    cliente   = random.choice(CLIENTES)
    # Selecciona entre 1 y 3 ítems del menú sin repetir
    selected  = random.sample(MENU, k=random.randint(1, 3))
    items = [
        {
            "name":     item["name"],
            "quantity": random.randint(1, 2),
            "price":    item["price"],
        }
        for item in selected
    ]
    total = sum(i["price"] * i["quantity"] for i in items)

    return {
        "event":         "OrderCompleted",
        "orderId":       order_id,
        "customerName":  cliente["name"],
        "customerPhone": cliente["phone"],
        "pickupCode":    f"FT-{order_id}",
        "foodtruckName": FOODTRUCK_NAME,
        "items":         items,
        "total":         total,
        "status":        "COMPLETED",
        "completedAt":   datetime.datetime.now().isoformat(),
    }


def publish_order_completed(order: dict):
    """
    Publica el evento OrderCompleted en el exchange fanout.
    Usa delivery_mode=2 para que el mensaje sea persistente en disco.
    """
    connection = create_connection()
    channel    = connection.channel()

    message_body = json.dumps(order, ensure_ascii=False)

    channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key="",  # Ignorado en fanout; el exchange enruta a todas las colas
        body=message_body,
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,  # 2 = persistente (sobrevive a reinicios de RabbitMQ)
        ),
    )

    connection.close()


if __name__ == "__main__":
    print("=" * 55)
    print("  FoodTruck Orders Service — Completando pedido")
    print("=" * 55)

    # Asegura que la topología exista antes de publicar
    print("\n[INFO] Verificando topología AMQP...")
    try:
        setup_topology()
    except Exception as error:
        print(f"[ERROR] No se pudo configurar la topología: {error}")
        sys.exit(1)

    # Genera y publica el pedido
    order = build_random_order()

    print(f"\n[INFO] Pedido #{order['orderId']} marcado como COMPLETED")
    print(f"       Cliente:    {order['customerName']}")
    print(f"       Retiro:     {order['pickupCode']}")
    print(f"       Total:      ${order['total']}")
    print(f"\n[INFO] Publicando evento en exchange '{EXCHANGE_NAME}'...")

    try:
        publish_order_completed(order)
    except Exception as error:
        print(f"[ERROR] No se pudo publicar el mensaje: {error}")
        sys.exit(1)

    print("\n[OK] Evento publicado exitosamente.")
    print("\n     Payload enviado:")
    print(json.dumps(order, indent=2, ensure_ascii=False))
    print("\n" + "=" * 55)
