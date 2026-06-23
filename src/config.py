"""
config.py — Configuración centralizada de RabbitMQ.

Todos los scripts de la POC importan desde aquí para mantener
la configuración en un único lugar.
"""

import pika

# ── Conexión ────────────────────────────────────────────────────────────────
RABBITMQ_HOST = "localhost"
RABBITMQ_PORT = 5672
RABBITMQ_USER = "admin"
RABBITMQ_PASS = "admin"

# ── Topología AMQP ──────────────────────────────────────────────────────────
EXCHANGE_NAME = "foodtruck.orders.exchange"
EXCHANGE_TYPE = "fanout"   # Un fanout replica el mensaje a TODAS las colas bindeadas

QUEUE_NOTIFICATIONS = "notifications.queue"
QUEUE_KITCHEN_LOG   = "kitchen-log.queue"
QUEUE_ANALYTICS     = "analytics.queue"

ALL_QUEUES = [QUEUE_NOTIFICATIONS, QUEUE_KITCHEN_LOG, QUEUE_ANALYTICS]


def create_connection():
    """
    Crea y devuelve una conexión bloqueante a RabbitMQ.
    Usa PlainCredentials con el usuario y contraseña configurados.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    connection = pika.BlockingConnection(parameters)
    return connection
