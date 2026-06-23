"""
kitchen_log_worker.py — Consumer: registra pedidos completados en el log de cocina.

Consume mensajes de kitchen-log.queue y simula la escritura
de un registro en el sistema interno de cocina.

Uso:
    python src/kitchen_log_worker.py
"""

import sys
import os
import json
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import create_connection, QUEUE_KITCHEN_LOG


def process_kitchen_log(channel, method, properties, body):
    """
    Callback ejecutado al recibir un mensaje de kitchen-log.queue.
    Simula el registro del pedido completado en el log de cocina.
    """
    try:
        order = json.loads(body)

        order_id       = order["orderId"]
        pickup_code    = order["pickupCode"]
        completed_at   = order["completedAt"]
        items          = order["items"]

        print(f"\n[COCINA LOG] Pedido #{order_id} recibido — registrando...")
        print(f"  Código de retiro: {pickup_code}")
        print(f"  Completado a las: {completed_at}")

        # Simula el tiempo de escritura en el sistema de cocina
        print("  [...]  Registrando en log de cocina...")
        time.sleep(2)

        print(f"\n  [LOG COCINA] Pedido #{order_id} — Detalle de ítems preparados:")
        for item in items:
            print(f"    - {item['quantity']}x {item['name']}  (${item['price']} c/u)")

        print(f"  [LOG COCINA] Registro completado a las {completed_at}")

        # ACK manual: mensaje procesado correctamente
        channel.basic_ack(delivery_tag=method.delivery_tag)
        print(f"  [ACK] Mensaje confirmado.\n")

    except Exception as error:
        print(f"\n  [ERROR] Fallo al registrar en cocina: {error}")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def start_worker():
    print("=" * 55)
    print("  Kitchen Log Worker — Iniciando")
    print(f"  Escuchando en: {QUEUE_KITCHEN_LOG}")
    print("=" * 55)

    connection = create_connection()
    channel    = connection.channel()

    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue=QUEUE_KITCHEN_LOG,
        on_message_callback=process_kitchen_log,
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
