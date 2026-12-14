import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta

from confluent_kafka import Producer

CAMINOS = ["Francés", "Portugués", "Norte", "Primitivo", "Inglés", "Fisterra"]
PREZOS = [0, 8, 10, 12, 15, 18]

parser = argparse.ArgumentParser()
parser.add_argument("--total", type=int, default=0, help="reservas a enviar (0 = sen fin)")
parser.add_argument("--pausa", type=float, default=0.5, help="segundos entre reservas")
args = parser.parse_args()

producer = Producer({"bootstrap.servers": os.environ.get("KAFKA", "kafka:9092")})


def informe(err, msg):
    # Se ejecuta cuando kafka confirma que el mensaje se ha enviado correctamente o si ha habido un error
    if err:
        print("Erro:", err)
    else:
        print(f"{msg.key().decode()} -> partición {msg.partition()}, offset {msg.offset()}")


reserva_id = 1
try:
    while args.total == 0 or reserva_id <= args.total:
        camino = random.choice(CAMINOS)
        reserva = {
            "reserva_id": reserva_id,
            "data_hora": datetime.now().isoformat(timespec="seconds"),
            "noite": (datetime.now() + timedelta(days=random.randint(1, 60))).strftime("%Y-%m-%d"),
            "albergue_id": random.randint(1, 400),
            "camino": camino,
            "prezo": random.choice(PREZOS),
        }
        producer.produce("reservas", key=camino, value=json.dumps(reserva), callback=informe)
        producer.poll(0)
        reserva_id += 1
        time.sleep(args.pausa)
except KeyboardInterrupt:
    pass

producer.flush()
