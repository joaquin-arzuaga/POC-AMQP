"""
analytics_worker.py — Consumer: actualiza métricas del foodtruck.

Consume mensajes de analytics.queue y simula la actualización
de un panel de analíticas con datos de ventas y pedidos completados.

Uso:
    python src/analytics_worker.py
"""

import sys
import os
import json
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import create_connection, QUEUE_ANALYTICS


def process_analytics(channel, method, properties, body):
    """
    Callback ejecutado al recibir un mensaje de analytics.queue.
    Simula la actualización de métricas y analíticas del foodtruck.
    """
    try:
        order = json.loads(body)

        order_id       = order["orderId"]
        foodtruck_name = order["foodtruckName"]
        total          = order["total"]
        items          = order["items"]
        completed_at   = order["completedAt"]

        total_items = sum(item["quantity"] for item in items)

        print(f"\n[ANALYTICS] Pedido #{order_id} recibido — actualizando métricas...")

        # Simula el tiempo de procesamiento analítico
        print("  [...]  Procesando datos de analítica...")
        time.sleep(3)

        print(f"\n  [DASHBOARD] Métricas actualizadas:")
        print(f"    Foodtruck:        {foodtruck_name}")
        print(f"    Pedido:           #{order_id}  completado a las {completed_at}")
        print(f"    Total vendido:    ${total}")
        print(f"    Items vendidos:   {total_items} unidades")
        print(f"    Detalle de venta:")
        for item in items:
            subtotal = item["price"] * item["quantity"]
            print(f"      - {item['quantity']}x {item['name']}  → ${subtotal}")

        # ACK manual: mensaje procesado correctamente
        channel.basic_ack(delivery_tag=method.delivery_tag)
        print(f"  [ACK] Mensaje confirmado.\n")

    except Exception as error:
        print(f"\n  [ERROR] Fallo al actualizar analítica: {error}")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def start_worker():
    print("=" * 55)
    print("  Analytics Worker — Iniciando")
    print(f"  Escuchando en: {QUEUE_ANALYTICS}")
    print("=" * 55)

    connection = create_connection()
    channel    = connection.channel()

    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue=QUEUE_ANALYTICS,
        on_message_callback=process_analytics,
        auto_ack=False,
    )

    print("\n[OK] Worker listo. Esperando mensajes... (Ctrl+C para detener)\n")

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[INFO] Worker detenido por el usuario.")
        channel.stop_consuming()

    connection.close()


if __name__ == "__main__":
    try:
        start_worker()
    except Exception as error:
        print(f"\n[ERROR] No se pudo conectar a RabbitMQ: {error}")
        print("        Asegúrate de que RabbitMQ está corriendo: docker compose up -d")
        sys.exit(1)
