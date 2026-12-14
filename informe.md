# E9. Reservas en tiempo real con Kafka

**Alumno:** Raul Antelo Ramirez

**Repositorio:** https://github.com/RAnteloR/E9-Kafka

## C1. El topic

Creé el topic `reservas` con 3 particiones y miré cómo quedó:

```
$K/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic reservas --partitions 3
Created topic reservas.

Topic: reservas  PartitionCount: 3  ReplicationFactor: 1
  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

- **Leader**: el broker que se encarga de leer y escribir en esa partición.
- **Replicas**: los brokers que guardan una copia de la partición (el líder también cuenta).
- **Isr** (réplicas sincronizadas): las copias que van al día con el líder. Si el líder se cae, solo una de ellas puede ocupar su lugar.
- Todas las particiones tienen el mismo líder porque solo tengo **un broker** (el 1). No hay ningún otro que pueda hacerse cargo, y además el factor de replicación es 1.

## C2. El productor

El script `produtor_reservas.py` funciona así: crea un `Producer` y, en un bucle, inventa una reserva con los campos que pedía el enunciado. Usa `random` para el albergue, el camino, el precio y la noche (una fecha de los próximos 60 días). Después la pasa a JSON y la envía con `produce("reservas", key=camino, value=json)`. Cuando Kafka confirma la recepción, una función de respuesta imprime la partición y el offset. Con `--total N` se detiene al llegar a N reservas (si no lo pongo, sigue hasta que pulso Ctrl+C) y con `--pausa` elijo el tiempo entre reservas.

Esta es la salida, recortada, de `docker compose run --rm app produtor_reservas.py --total 30`:

```
Portugués -> partición 0, offset 0
Inglés -> partición 2, offset 0
Francés -> partición 0, offset 1
Norte -> partición 0, offset 2
Primitivo -> partición 2, offset 1
Fisterra -> partición 0, offset 6
...
```

- **¿Las reservas de un mismo camino van siempre a la misma partición?** Sí. Kafka decide la partición a partir de la clave (calcula `hash(clave) % número de particiones`) y la clave es el camino. Por eso un camino siempre acaba en la misma partición y, además, sus reservas se mantienen en orden. Eso sí, varios caminos pueden compartir partición: en mi prueba solo se usaron la 0 y la 2.
- **¿Para qué sirve `flush()`?** `produce()` no envía el mensaje al momento, lo deja en una cola y se manda en segundo plano. `flush()` espera a que todo lo pendiente se haya enviado y confirmado. Sin él, el script podría terminar antes y perderse las últimas reservas.

## C3. El consumidor

El script `consumidor_reservas.py --grupo X` crea un `Consumer` con el grupo que le indico y `auto.offset.reset=earliest`, se suscribe a `reservas` y se queda leyendo con `poll()`. De cada mensaje saca el JSON y va sumando, por camino, el número de reservas y el dinero ingresado. Cada 10 reservas imprime un resumen. Al pulsar Ctrl+C se cierra con `close()`.

Así se ve el resumen:

```
--- Resumo tras 30 reservas ---
Fisterra      3 reservas     18 €
Francés       6 reservas     74 €
Inglés        4 reservas     40 €
Norte         4 reservas     23 €
Portugués     9 reservas     69 €
Primitivo     4 reservas     40 €
```

Después paré el consumidor y dejé el productor enviando 20 reservas más. Este era el estado del grupo:

```
GROUP  TOPIC     PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
panel  reservas  0          22              36              14
panel  reservas  2          8               14              6
```

- **¿Qué significa LAG?** Es la diferencia entre `LOG-END-OFFSET` y `CURRENT-OFFSET`, es decir, cuántos mensajes hay en el topic que el grupo todavía no ha leído. Aquí son 14 + 6 = 20, justo las que envié mientras el consumidor estaba parado.
- **¿Qué pasa al arrancarlo otra vez?** El grupo sigue por donde se quedó, desde el último offset guardado (`CURRENT-OFFSET`). Lee las 20 reservas pendientes sin repetir ninguna y sin perder ninguna. Lo comprobé: el nuevo resumen se calculó solo con esas reservas. Los contadores empiezan de cero porque los guardo en memoria; lo único que Kafka recuerda es el offset.

## C4. Grupos de consumidores

Con el productor enviando, abrí los consumidores en terminales distintas. Cada uno imprime las particiones que le tocan.

Primero, el consumidor A (grupo `panel`) solo:

```
A: Particións asignadas: [0, 1, 2]
```

Al arrancar B con el mismo grupo `panel`, Kafka reparte las particiones de nuevo:

```
A: Particións asignadas: [0, 1]
B: Particións asignadas: [2]

GROUP  TOPIC     PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
panel  reservas  0          58              64              6    ...1c4fbda7 (A)
panel  reservas  1          -               0               -    ...1c4fbda7 (A)
panel  reservas  2          27              31              4    ...6ad778e3 (B)
```

Al cerrar B con Ctrl+C, A vuelve a quedarse con todas:

```
A: Particións asignadas: [0, 1, 2]

panel  reservas  0  83  89  6  ...80f970cf (A)
panel  reservas  1  -   0   -  ...80f970cf (A)
panel  reservas  2  37  39  2  ...80f970cf (A)
```

La partición 1 está vacía porque ninguno de los 6 caminos acaba en ella al calcular el hash de la clave.

Por último, un consumidor C con otro grupo (`auditoria`):

```
C: Particións asignadas: [0, 1, 2]
--- Resumo tras 10 reservas ---
```

- **¿Cómo se repartieron las particiones en `panel`, y qué pasó al cerrar un consumidor?** Con dos consumidores se dividieron las 3 particiones (A se quedó con la 0 y la 1, y B con la 2). Dentro de un grupo, cada partición la lee un solo consumidor. Al cerrar uno, Kafka volvió a repartir y el que quedaba asumió las particiones del otro, continuando desde los offsets que el grupo tenía guardados.
- **¿Qué recibe `auditoria` y desde dónde empieza?** Es un grupo distinto, con sus propios offsets, así que recibe **todas** las reservas de las 3 particiones, aunque `panel` ya las esté leyendo. Como todavía no tenía offsets guardados y usé `auto.offset.reset=earliest`, **empieza desde el principio** del topic (offset 0). Los grupos son independientes entre sí: cada uno lee el topic entero.
- **¿Y un cuarto consumidor en `panel` con 3 particiones?** No haría nada: se quedaría sin ninguna partición, porque cada partición solo puede tener un consumidor por grupo. Por eso, el máximo de consumidores que trabajan a la vez es el número de particiones. Ese cuarto solo serviría de repuesto por si otro se cae.

## C5. Preguntas

**¿Qué diferencia hay entre procesar por lotes (E6–E8) y procesar un flujo como este?** En los lotes se acumulan muchos datos y se procesan de una vez cada cierto tiempo, con un conjunto de datos que tiene principio y fin. Hay que esperar minutos u horas para ver el resultado. En un flujo, cada evento se procesa en cuanto llega y los datos no se acaban nunca, así que el resultado se ve casi al instante. Por eso el panel de reservas se puede actualizar en directo.

**¿Cómo llevar las reservas de PostgreSQL a Kafka sin cambiar la web?** Se puede usar un conector que lea la base de datos (por ejemplo, Kafka Connect), de dos maneras:

- **Extracción incremental**: cada cierto tiempo se consulta la tabla pidiendo solo lo nuevo (`SELECT ... WHERE id > último`, o por fecha de modificación) y se envían esas filas. Es fácil de montar, pero llega con retraso (el intervalo entre consultas), añade carga a la base de datos y no se entera bien de los borrados (`DELETE`) ni de los cambios que pasan entre una consulta y la siguiente.
- **CDC** (Change Data Capture): en lugar de consultar las tablas, lee el **registro de transacciones** de la base de datos (el WAL en PostgreSQL). Así captura cada `INSERT`, `UPDATE` y `DELETE` en el momento en que ocurre y casi sin cargar la base. Un ejemplo de herramienta es Debezium.

Para terminar, apagué todo con `docker compose down -v`.
