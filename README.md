# FoodTruck AMQP — Prueba de Concepto con RabbitMQ

POC académica para la materia **Análisis y Diseño de Aplicaciones**  
Módulo: *Implementando soluciones de arquitectura* — Tema: **AMQP**

---

## Objetivo académico

Demostrar en vivo los siguientes conceptos de arquitectura de software mediante un caso de negocio realista:

- Comunicación **asíncrona** entre servicios
- **Desacoplamiento** total entre producer y consumers
- **Broker de mensajería** como intermediario confiable
- **Exchange** tipo fanout para distribución de eventos
- **Queues durables** y **mensajes persistentes**
- **Acknowledgements** manuales y manejo de errores
- **Escalabilidad** de consumers de forma independiente
- **Resiliencia**: mensajes acumulados cuando un consumer está caído

---

## El caso: FoodTruck Orders Service

Un foodtruck recibe pedidos que pasan por tres estados:

```
CREATED  →  IN_PREPARATION  →  COMPLETED
```

Esta POC se enfoca en el momento en que un pedido pasa a **COMPLETED**.  
Cuando eso ocurre, el servicio de pedidos publica un evento `OrderCompleted`  
en RabbitMQ. Tres servicios independientes consumen ese evento simultáneamente:

| Consumer            | Responsabilidad                                      |
|---------------------|------------------------------------------------------|
| notification_worker | Notifica al cliente que su pedido está listo         |
| kitchen_log_worker  | Registra el pedido completado en el log de cocina    |
| analytics_worker    | Actualiza métricas y analíticas del foodtruck        |

---

## Arquitectura

```
                    ┌──────────────────────────┐
                    │  FoodTruck Orders Service │
                    │    (complete_order.py)    │
                    └────────────┬─────────────┘
                                 │
                  publica evento OrderCompleted
                  (AMQP  ·  JSON  ·  persistente)
                                 │
                                 ▼
              ┌──────────────────────────────────────┐
              │         RabbitMQ  (Docker)            │
              │                                      │
              │  Exchange: foodtruck.orders.exchange  │
              │           (tipo: fanout)              │
              └──────┬───────────────┬──────────┬────┘
                     │               │          │
           replica   │     replica   │  replica │
           a todas   │     a todas   │  a todas │
           las colas │     las colas │  las colas│
                     ▼               ▼          ▼
           ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
           │notifications │ │kitchen-log   │ │analytics     │
           │   .queue     │ │   .queue     │ │   .queue     │
           └──────┬───────┘ └──────┬───────┘ └──────┬───────┘
                  │                │                 │
                  ▼                ▼                 ▼
        notification_worker  kitchen_log_worker  analytics_worker
          (Python local)       (Python local)    (Python local)
```

> **Nota:** RabbitMQ corre **dentro de Docker**. Los scripts Python corren
> **localmente** en tu máquina y se conectan a RabbitMQ vía `localhost:5672`
> usando el protocolo AMQP.

---

## Requisitos previos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado y corriendo
- Python 3.8 o superior instalado
- Terminal (PowerShell, bash, zsh, etc.)

---

## Instalación y puesta en marcha

### 1. Levantar RabbitMQ con Docker

```bash
docker compose up -d
```

Espera unos segundos a que RabbitMQ inicie. Puedes verificar que está listo con:

```bash
docker compose logs rabbitmq
```

#### Interfaz web de RabbitMQ

Abre el navegador en: **http://localhost:15672**

| Campo      | Valor   |
|------------|---------|
| Usuario    | `admin` |
| Contraseña | `admin` |

Desde la UI puedes ver el exchange, las colas, los mensajes pendientes y los consumers conectados en tiempo real.

---

### 2. Instalar dependencias Python

```bash
pip install -r requirements.txt
```

---

### 3. Configurar la topología AMQP

Este paso crea el exchange, las tres colas y los bindings en RabbitMQ:

```bash
python src/setup_topology.py
```

Salida esperada:
```
=======================================================
  FoodTruck AMQP — Configurando topología en RabbitMQ
=======================================================

[OK] Exchange declarado: 'foodtruck.orders.exchange' (tipo: fanout)
[OK] Cola declarada:    'notifications.queue'
     └─ Binding creado: 'notifications.queue' → 'foodtruck.orders.exchange'
[OK] Cola declarada:    'kitchen-log.queue'
     └─ Binding creado: 'kitchen-log.queue' → 'foodtruck.orders.exchange'
[OK] Cola declarada:    'analytics.queue'
     └─ Binding creado: 'analytics.queue' → 'foodtruck.orders.exchange'

[LISTO] Topología configurada correctamente.
```

> `setup_topology.py` también se ejecuta automáticamente al correr `complete_order.py`.

---

## Ejecutar la demo

Abre **4 terminales** desde la raíz del proyecto:

### Terminal 1 — Notification Worker

```bash
python src/notification_worker.py
```

### Terminal 2 — Kitchen Log Worker

```bash
python src/kitchen_log_worker.py
```

### Terminal 3 — Analytics Worker

```bash
python src/analytics_worker.py
```

### Terminal 4 — Publicar un pedido completado

```bash
python src/complete_order.py
```

Ejecuta `complete_order.py` varias veces para generar múltiples pedidos.  
Cada ejecución genera un pedido aleatorio con cliente y menú distintos.

---

## Escenarios de demostración

### Escenario 1 — Flujo normal

1. Inicia los 3 workers (Terminales 1, 2 y 3).
2. Ejecuta `complete_order.py` en la Terminal 4.
3. Observa que los 3 workers reciben el **mismo evento** y lo procesan en paralelo.
4. Verifica en la UI de RabbitMQ que las colas están vacías después del procesamiento.

---

### Escenario 2 — Consumer caído: mensajes acumulados

1. Detén el `notification_worker.py` con `Ctrl+C`.
2. Ejecuta `complete_order.py` varias veces (3-5 pedidos).
3. Observa en la UI de RabbitMQ que `notifications.queue` acumula mensajes  
   mientras que `kitchen-log.queue` y `analytics.queue` se procesan normalmente.

> Esto demuestra que el **broker garantiza la entrega** aunque el consumer no esté disponible.
> Los mensajes son **persistentes** y no se pierden.

---

### Escenario 3 — Consumer se recupera

1. Continúa con el escenario anterior (mensajes acumulados en `notifications.queue`).
2. Vuelve a iniciar el notification worker:
   ```bash
   python src/notification_worker.py
   ```
3. Observa cómo el worker procesa inmediatamente todos los mensajes acumulados.

> Esto demuestra **resiliencia**: el sistema se recupera sin pérdida de datos.

---

### Escenario 4 — Escalabilidad horizontal

1. Abre dos terminales adicionales y ejecuta el notification worker en ambas:

   **Terminal A:**
   ```bash
   python src/notification_worker.py
   ```

   **Terminal B:**
   ```bash
   python src/notification_worker.py
   ```

2. Publica varios pedidos rápidamente (ejecuta `complete_order.py` 4-5 veces).
3. Observa que RabbitMQ **distribuye los mensajes** entre las dos instancias  
   del worker de forma automática (round-robin).

> Esto demuestra **escalabilidad**: puedes agregar más consumers sin cambiar  
> el producer ni la configuración del broker. `prefetch_count=1` asegura  
> **fair dispatch** (ningún worker recibe un segundo mensaje hasta terminar el primero).

---

## Conceptos demostrados

| Concepto        | Dónde se ve en la POC                                                                 |
|-----------------|--------------------------------------------------------------------------------------|
| **Broker**      | RabbitMQ actúa como intermediario entre el producer y los consumers                  |
| **Producer**    | `complete_order.py` publica eventos sin saber quién los consume                      |
| **Consumer**    | Los tres workers procesan mensajes de forma independiente                             |
| **Exchange**    | `foodtruck.orders.exchange` recibe el evento y lo distribuye                         |
| **Queue**       | Cada servicio tiene su propia cola durable                                            |
| **Fanout**      | El exchange replica el mismo mensaje a las 3 colas simultáneamente                   |
| **ACK**         | Los workers confirman el procesamiento con `basic_ack` (o `basic_nack` si hay error) |
| **Persistencia**| Exchange, colas y mensajes son durables (`delivery_mode=2`)                          |
| **Desacoplamiento** | El producer no conoce ni depende de los consumers                               |
| **Escalabilidad**   | Se pueden agregar instancias de un worker sin cambiar nada más               |
| **Resiliencia** | Los mensajes persisten en la cola aunque el consumer esté caído                      |

---

## Preguntas posibles en la presentación

**¿Qué pasa si RabbitMQ se reinicia?**  
Los exchanges, colas y mensajes no procesados se conservan porque son durables y persistentes (`delivery_mode=2`).

**¿Por qué usar fanout y no direct o topic?**  
Fanout es ideal cuando todos los suscriptores deben recibir el mismo evento independientemente de un criterio de routing. Para este caso, los tres servicios siempre necesitan el evento `OrderCompleted`.

**¿Qué es un ACK y para qué sirve?**  
Es la confirmación que el consumer envía a RabbitMQ indicando que procesó el mensaje correctamente. Sin ACK, RabbitMQ reencola el mensaje si el consumer se desconecta.

**¿Qué pasa si un consumer falla durante el procesamiento?**  
El worker hace `basic_nack(requeue=True)`, lo que devuelve el mensaje a la cola para que otro consumer (o el mismo cuando se recupere) lo intente de nuevo.

**¿Cómo agregaría un cuarto servicio que consuma el evento?**  
Solo necesito crear una nueva cola, bindearla al exchange, y escribir un nuevo worker. El producer `complete_order.py` no necesita ningún cambio.

**¿Cuál es la diferencia entre AMQP y REST/HTTP?**  
HTTP es síncrono: el emisor espera la respuesta. AMQP es asíncrono: el producer publica y continúa sin esperar. El broker garantiza la entrega aunque el consumer no esté disponible en ese momento.

**¿Para qué sirve `prefetch_count=1`?**  
Evita que un worker acumule muchos mensajes sin procesar. Con `prefetch_count=1`, RabbitMQ envía un nuevo mensaje al worker solo cuando este hace ACK del anterior, distribuyendo la carga de forma justa.

---

## Estructura del proyecto

```
POC-AMQP/
├── docker-compose.yml      ← Levanta RabbitMQ con la UI de administración
├── requirements.txt        ← Dependencia: pika
├── README.md               ← Este archivo
├── .gitignore
└── src/
    ├── config.py           ← Configuración centralizada y helper de conexión
    ├── setup_topology.py   ← Crea exchange, colas y bindings
    ├── complete_order.py   ← Producer: publica evento OrderCompleted
    ├── notification_worker.py  ← Consumer: notifica al cliente
    ├── kitchen_log_worker.py   ← Consumer: log de cocina
    └── analytics_worker.py     ← Consumer: métricas del foodtruck
```

---

## Detener el entorno

Para apagar RabbitMQ:

```bash
docker compose down
```

Para apagar RabbitMQ **y borrar los datos** (colas y mensajes):

```bash
docker compose down -v
```
