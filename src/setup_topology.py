"""
setup_topology.py — Crea la topología AMQP en RabbitMQ.

Declara el exchange, las tres colas durables y los bindings.
Puede ejecutarse manualmente antes de correr los workers:

    python src/setup_topology.py
"""

import sys
import os

# Permite importar config.py tanto desde la raíz como desde src/
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pika
from config import (
    create_connection,
    EXCHANGE_NAME,
    EXCHANGE_TYPE,
    ALL_QUEUES,
)


def setup_topology():
    """
    Crea en RabbitMQ:
      - Exchange fanout durable: foodtruck.orders.exchange
      - Tres colas durables: notifications.queue, kitchen-log.queue, analytics.queue
      - Un binding de cada cola al exchange
    """
    print("=" * 55)
    print("  FoodTruck AMQP — Configurando topología en RabbitMQ")
    print("=" * 55)

    connection = create_connection()
    channel = connection.channel()

    # ── Exchange ─────────────────────────────────────────────────────────────
    # durable=True: el exchange sobrevive a reinicios de RabbitMQ
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )
    print(f"\n[OK] Exchange declarado: '{EXCHANGE_NAME}' (tipo: {EXCHANGE_TYPE})")

    # ── Colas + Bindings ─────────────────────────────────────────────────────
    for queue_name in ALL_QUEUES:
        # durable=True: la cola y sus mensajes sobreviven a reinicios
        channel.queue_declare(queue=queue_name, durable=True)
        print(f"[OK] Cola declarada:    '{queue_name}'")

        # Binding: conecta la cola al exchange.
        # En fanout la routing_key se ignora, se pasa vacía por convención.
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name, routing_key="")
        print(f"     └─ Binding creado: '{queue_name}' → '{EXCHANGE_NAME}'")

    connection.close()

    print("\n[LISTO] Topología configurada correctamente.")
    print("        Puedes verificarla en: http://localhost:15672")
    print("        Usuario: admin | Contraseña: admin")
    print("=" * 55)


if __name__ == "__main__":
    try:
        setup_topology()
    except Exception as error:
        print(f"\n[ERROR] No se pudo conectar a RabbitMQ: {error}")
        print("        Asegúrate de que RabbitMQ está corriendo: docker compose up -d")
        sys.exit(1)
