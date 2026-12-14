import argparse
import json
import os

from confluent_kafka import Consumer

parser = argparse.ArgumentParser()
parser.add_argument("--grupo", required=True)
args = parser.parse_args()

consumer = Consumer({
    "bootstrap.servers": os.environ.get("KAFKA", "kafka:9092"),
    "group.id": args.grupo,
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["reservas"], on_assign=lambda c, parts: print("Particións asignadas:", [p.partition for p in parts]))

reservas = {}   # camiño -> número de reservas
ingresos = {}   # camiño -> euros
total = 0

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Erro:", msg.error())
            continue
        r = json.loads(msg.value())
        camino = r["camino"]
        reservas[camino] = reservas.get(camino, 0) + 1
        ingresos[camino] = ingresos.get(camino, 0) + r["prezo"]
        total += 1
        if total % 10 == 0:
            print(f"\n--- Resumo tras {total} reservas ---")
            for c in sorted(reservas):
                print(f"{c:10} {reservas[c]:4} reservas {ingresos[c]:6} €")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
