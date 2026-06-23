"""
notification_worker.py — Consumer: envía notificaciones al cliente.

Consume mensajes de notifications.queue y simula el envío
de una notificación SMS/push al cliente cuando su pedido está listo.

Uso:
    python src/notification_worker.py
"""

import sys
import os
import json
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import create_connection, QUEUE_NOTIFICATIONS


def process_notification(channel, method, properties, body):
    """
    Callback ejecutado al recibir un mensaje de notifications.queue.
    Simula el envío de una notificación al cliente.
    """
    try:
        order = json.loads(body)

        customer_name  = order["customerName"]
        pickup_code    = order["pickupCode"]
        foodtruck_name = order["foodtruckName"]
        order_id       = order["orderId"]

        print(f"\n[NOTIFICACION] Pedido #{order_id} recibido — procesando...")
        print(f"  Cliente:  {customer_name}")
        print(f"  Retiro:   {pickup_code}")
        print(f"  Local:    {foodtruck_name}")

        # Simula el tiempo de envío de la notificación (SMS, push, etc.)
        print("  [...]  Enviando notificación...")
        time.sleep(2)

        # Mensaje que recibiría el cliente
        notification_text = (
            f"Hola {customer_name}, tu pedido {pickup_code} "
            f"de {foodtruck_name} está listo para retirar."
        )
        print(f"\n  [SMS enviado] -> \"{notification_text}\"")

        # ACK manual: le indica a RabbitMQ que el mensaje fue procesado correctamente
        channel.basic_ack(delivery_tag=method.delivery_tag)
        print(f"  [ACK] Mensaje confirmado.\n")

    except Exception as error:
        print(f"\n  [ERROR] Fallo al procesar notificación: {error}")
        # NACK con requeue=True: el mensaje vuelve a la cola para reintentarse
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def start_worker():
    print("=" * 55)
    print("  Notification Worker — Iniciando")
    print(f"  Escuchando en: {QUEUE_NOTIFICATIONS}")
    print("=" * 55)

    connection = create_connection()
    channel    = connection.channel()

    # prefetch_count=1: el worker procesa un mensaje a la vez (fair dispatch)
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue=QUEUE_NOTIFICATIONS,
        on_message_callback=process_notification,
        auto_ack=False,  # Manual ack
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
