# Tarea 3 - Sistemas Distribuidos

## Procesamiento streaming de métricas con Apache Spark, Elasticsearch y Kibana

Proyecto desarrollado para la asignatura **Sistemas Distribuidos** de la Universidad Diego Portales.

El sistema extiende la arquitectura trabajada en la Tarea 2, incorporando un pipeline de observabilidad en tiempo real, para esto, las métricas generadas por el sistema son publicadas en un tópico de Kafka, procesadas mediante Apache Spark Structured Streaming, almacenadas en Elasticsearch y visualizadas en Kibana.

---

## Integrantes

- Luciano Silva
- Sebastián Varas

## Objetivo del proyecto

El objetivo principal de esta entrega es implementar un sistema distribuido capaz de:

1. Procesar consultas mediante Apache Kafka.
2. Utilizar caché con Redis para reducir latencias.
3. Manejar reintentos y Dead Letter Queue ante fallas.
4. Publicar eventos de métricas en un tópico dedicado de Kafka.
5. Procesar métricas en streaming usando Apache Spark Structured Streaming.
6. Almacenar resultados agregados en Elasticsearch.
7. Visualizar métricas agregadas mediante dashboards en Kibana.

---

## Arquitectura general

La arquitectura está compuesta por los siguientes servicios:

| Servicio | Descripción |
|---|---|
| `zookeeper` | Servicio requerido para la coordinación de Kafka. |
| `kafka` | Broker de mensajería utilizado para consultas, reintentos, DLQ y métricas. |
| `kafka-setup` | Servicio auxiliar que crea los tópicos necesarios al iniciar el sistema. |
| `redis` | Sistema de caché utilizado para almacenar respuestas previamente calculadas. |
| `response_generator` | Servicio encargado de generar respuestas cuando ocurre un cache miss. |
| `cache_service` | Servicio que consulta Redis y deriva al generador de respuestas cuando corresponde. |
| `kafka_producer` | Generador de tráfico que publica consultas en Kafka. |
| `kafka_consumer` | Consumidor principal que procesa consultas y registra métricas. |
| `retry_consumer` | Consumidor encargado de reprocesar consultas desde el tópico de reintentos. |
| `metrics` | Servicio que almacena métricas locales y publica eventos en `metrics-topic`. |
| `spark` | Job de Apache Spark Structured Streaming que procesa métricas desde Kafka. |
| `elasticsearch` | Almacén de métricas agregadas generadas por Spark. |
| `kibana` | Herramienta de visualización para construir dashboards. |

---

## Tópicos de Kafka

El sistema utiliza los siguientes tópicos:

| Tópico | Uso |
|---|---|
| `queries` | Tópico principal donde se publican las consultas generadas. |
| `queries_retry` | Tópico donde se envían consultas que requieren reintento. |
| `queries_dlq` | Dead Letter Queue para consultas que fallan después del máximo de reintentos. |
| `metrics-topic` | Tópico dedicado para publicar eventos de métricas del sistema. |

---

## Flujo de funcionamiento

### 1. Procesamiento de consultas

1. El servicio `kafka_producer` genera consultas Q1-Q5.
2. Las consultas se publican en el tópico `queries`.
3. El servicio `kafka_consumer` consume las consultas.
4. Para cada consulta se revisa primero el sistema caché.
5. Si existe un cache hit, la respuesta se entrega desde Redis.
6. Si existe un cache miss, se consulta al servicio `response_generator`.
7. Si ocurre una falla, la consulta se envía a `queries_retry`.
8. Si la consulta supera el máximo de reintentos, se envía a `queries_dlq`.

### 2. Procesamiento de métricas

1. El consumidor y los servicios del sistema registran eventos de métricas.
2. El servicio `metrics` guarda las métricas y publica eventos en `metrics-topic`.
3. Spark Structured Streaming consume los eventos desde `metrics-topic`.
4. Spark agrupa los eventos en ventanas temporales.
5. Se calculan métricas agregadas como:
   - `total_queries`
   - `hits`
   - `misses`
   - `retries`
   - `dlq_count`
   - `avg_latency_ms`
   - `p50_latency_ms`
   - `p95_latency_ms`
   - `hit_rate`
   - `retry_rate`
6. Los resultados agregados se guardan en Elasticsearch en el índice `metrics-aggregated`.
7. Kibana consulta Elasticsearch y muestra los dashboards.

---

## Requisitos

Antes de ejecutar el proyecto, se debe tener instalado:

- Docker
- Docker Compose
- Git

---

## Instalación y ejecución

### 1. Clonar el repositorio

```bash
git clone https://github.com/sebavaraspizarro4-lgtm/tarea3-sd.git
cd tarea3-sd
```

### 2. Levantar el sistema completo

```bash
docker-compose up --build
```

Este comando construye y ejecuta todos los servicios definidos en `docker-compose.yml`.

### 3. Verificar que los contenedores estén corriendo

```bash
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Deberían aparecer contenedores asociados a Kafka, Zookeeper, Redis, Elasticsearch, Kibana, Spark, métricas, caché, generador de respuestas, productor y consumidores.

---

## Endpoints y puertos principales

| Servicio | URL / Puerto | Descripción |
|---|---|---|
| Cache Service | `http://localhost:5000` | Servicio de caché. |
| Response Generator | `http://localhost:5001` | Servicio generador de respuestas. |
| Metrics Service | `http://localhost:5002` | Servicio de métricas. |
| Elasticsearch | `http://localhost:9200` | Base de datos de métricas agregadas. |
| Kibana | `http://localhost:5601` | Visualización de dashboards. |
| Kafka | `localhost:9092` | Broker Kafka. |
| Redis | `localhost:6379` | Servicio de caché Redis. |

---

## Comandos de verificación

### Ver resumen de métricas del sistema

```bash
curl http://localhost:5002/summary
```

Este comando muestra un resumen con:

- Consultas totales
- Hits
- Misses
- Hit rate
- Latencia promedio
- Latencia p50
- Latencia p95

### Ver eventos recientes registrados

```bash
curl http://localhost:5002/events?limit=10
```

### Ver logs del consumidor Kafka

```bash
docker-compose logs kafka_consumer | tail -20
```

En estos logs se pueden observar consultas procesadas correctamente con `[OK]`, además de eventos de reintento con `[RETRY]` o envío a DLQ con `[DLQ]`.

### Ver logs de Spark

```bash
docker-compose logs spark | grep -E "Batch|escrito"
```

Este comando permite verificar que Spark está procesando batches y escribiendo resultados en Elasticsearch.

### Ver cantidad de documentos agregados en Elasticsearch

```bash
curl http://localhost:9200/metrics-aggregated/_count?pretty
```

### Consultar documentos agregados en Elasticsearch

```bash
curl "http://localhost:9200/metrics-aggregated/_search?pretty&size=2"
```

---

## Visualización en Kibana

Para visualizar las métricas en Kibana:

1. Abrir Kibana en el navegador:

```text
http://localhost:5601
```

2. Crear un Data View usando el índice:

```text
metrics-aggregated
```

3. Crear visualizaciones usando los campos disponibles:

| Campo | Descripción |
|---|---|
| `total_queries` | Total de consultas procesadas por ventana. |
| `hits` | Consultas respondidas desde caché. |
| `misses` | Consultas que no estaban en caché. |
| `retries` | Consultas que requirieron reintentos. |
| `dlq_count` | Consultas enviadas a Dead Letter Queue. |
| `avg_latency_ms` | Latencia promedio. |
| `p50_latency_ms` | Latencia mediana. |
| `p95_latency_ms` | Latencia percentil 95. |
| `hit_rate` | Proporción de cache hits. |
| `retry_rate` | Proporción de consultas con reintentos. |
| `window_start` | Inicio de la ventana procesada. |
| `window_end` | Fin de la ventana procesada. |

4. Construir un dashboard con métricas como:

- Total de consultas
- Hit rate
- Retry rate
- Latencia promedio
- Latencia p50
- Latencia p95
- Reintentos
- DLQ count

---

## Escenarios de evaluación

El sistema permite observar distintos escenarios:

### Operación normal

El sistema procesa consultas de manera continua. Se espera un throughput estable, baja latencia y un retry rate cercano a cero.

### Cache hits y cache misses

Las consultas respondidas desde caché deberían presentar menor latencia. Las consultas con cache miss requieren consultar al generador de respuestas, por lo que pueden presentar mayor latencia.

### Reintentos

Cuando ocurre una falla temporal, una consulta puede ser enviada al tópico `queries_retry`. Esto se refleja en los logs del consumidor y en métricas como `retries` y `retry_rate`.

### Dead Letter Queue

Si una consulta supera el número máximo de reintentos configurado, se envía al tópico `queries_dlq`. Esto se registra en la métrica `dlq_count`.

### Alta carga o spikes de tráfico

Al aumentar la cantidad de consultas generadas, se puede observar el efecto en métricas como `total_queries`, latencia p95 y retry rate.

---

## Variables de configuración relevantes

Algunas variables configuradas en `docker-compose.yml` son:

| Variable | Servicio | Descripción |
|---|---|---|
| `KAFKA_BROKER` | Varios servicios | Dirección del broker Kafka. |
| `DISTRIBUTION` | `kafka_producer` | Distribución utilizada para generar consultas. |
| `NUM_QUERIES` | `kafka_producer` | Cantidad de consultas generadas. |
| `ZIPF_S` | `kafka_producer` | Parámetro de distribución Zipf. |
| `CACHE_TTL` | `cache_service` | Tiempo de vida de elementos en caché. |
| `MAX_RETRIES` | `kafka_consumer`, `retry_consumer` | Máximo de reintentos antes de enviar a DLQ. |
| `FAIL_RATE` | `kafka_consumer` | Probabilidad de falla simulada. |
| `ES_HOST` | `spark` | Host de Elasticsearch. |
| `ES_PORT` | `spark` | Puerto de Elasticsearch. |

---

## Estructura del repositorio

```text
tarea3-sd/
├── cache_service/          # Servicio de caché conectado a Redis
├── data/                   # Datos utilizados por el sistema
├── kafka_consumer/         # Consumidor principal de Kafka
├── kafka_producer/         # Generador de tráfico y productor Kafka
├── metrics/                # Servicio de métricas y publicación a metrics-topic
├── metrics_data/           # Persistencia local de métricas
├── response_generator/     # Servicio generador de respuestas
├── retry_consumer/         # Consumidor de reintentos
├── spark/                  # Job de Spark Structured Streaming
├── docker-compose.yml      # Orquestación completa del sistema
└── README.md               # Documentación del proyecto
```

---

## Evidencia de funcionamiento esperada

Durante una ejecución correcta se debería poder comprobar lo siguiente:

1. Todos los contenedores aparecen activos con `docker ps`.
2. El endpoint `http://localhost:5002/summary` entrega métricas del sistema.
3. Los logs de `kafka_consumer` muestran consultas procesadas con `[OK]`.
4. En escenarios de falla, los logs muestran eventos `[RETRY]` o `[DLQ]`.
5. Los logs de Spark muestran batches escritos en Elasticsearch.
6. Elasticsearch contiene documentos en el índice `metrics-aggregated`.
7. Kibana permite visualizar las métricas agregadas mediante dashboards.

## Tecnologías utilizadas

- Python
- Flask
- Apache Kafka
- Apache Spark Structured Streaming
- Redis
- Elasticsearch
- Kibana
- Docker
- Docker Compose

---

## Observaciones

El sistema fue diseñado de forma modular, separando el procesamiento de consultas del procesamiento de métricas. Esto permite que la arquitectura principal continúe funcionando mientras el pipeline de observabilidad procesa y almacena métricas agregadas en tiempo real.

Como mejora futura, se podrían incorporar alertas automáticas en Kibana, visualizaciones temporales más detalladas, monitoreo de CPU y memoria, y métricas más completas de backlog y recovery time.
