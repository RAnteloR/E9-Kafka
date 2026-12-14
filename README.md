# E9. Reservas en tiempo real con Kafka

Big Data Aplicado · UD2. Actividad individual de Raul Antelo Ramirez.

## Resumen

La web de una red de albergues del Camino de Santiago envía cada reserva a Kafka y un panel las lee en directo, en lugar de consultar la base de datos cada poco. La actividad construye esa pieza con un broker de Kafka (modo KRaft, sin ZooKeeper) y dos scripts de Python.

## Contenido

- `compose.yaml`: broker de Kafka y contenedor `app` para ejecutar los scripts.
- `Dockerfile`: imagen de `app` (Python 3.11 y `confluent-kafka`).
- `produtor_reservas.py`: envía reservas en JSON al topic `reservas`, con el camino como clave. Muestra la partición y el offset de cada una.
- `consumidor_reservas.py`: lee el topic y cada 10 reservas muestra el número de reservas y los ingresos por camino.
- `informe.md`: comandos, salidas y respuestas de la actividad.

## Qué se hace

1. **Topic**: `reservas` con 3 particiones y un solo broker.
2. **Productor**: reservas con `reserva_id`, `data_hora`, `noite`, `albergue_id`, `camino` y `prezo`. La clave es el camino, así que cada camino va siempre a la misma partición.
3. **Consumidor**: resumen por camino y comprobación del retraso (LAG) del grupo al pararlo y volver a arrancarlo.
4. **Grupos**: reparto de particiones entre consumidores del mismo grupo, rebalanceo al cerrar uno y grupo independiente (`auditoria`).
5. **Preguntas**: lotes frente a flujo, y extracción incremental frente a CDC.

## Cómo ejecutarlo

```
docker compose up -d kafka
docker compose --profile app build app
K="docker compose exec kafka /opt/kafka/bin"
$K/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic reservas --partitions 3

docker compose run --rm app produtor_reservas.py --total 30      # productor
docker compose run --rm app consumidor_reservas.py --grupo panel # consumidor

docker compose down -v                                           # al terminar
```
