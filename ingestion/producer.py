"""Rejoue les réservations hôtelières dans Kafka, dans l'ordre où elles ont été faites."""

import argparse
import os
import time

import pandas as pd
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

TOPIC = "bookings"
CSV_PATH = "data/raw/hotel_bookings.csv"


def load_bookings(path: str) -> pd.DataFrame:
    df = pd.read_csv(path)

    # 1. ID déterministe, attribué AVANT tout tri
    df.insert(0, "booking_id", range(1, len(df) + 1))

    # 2. Date d'arrivée : le mois est en toutes lettres ("July") -> format %B
    df["arrival_date"] = pd.to_datetime(
        df["arrival_date_year"].astype(str)
        + "-"
        + df["arrival_date_month"]
        + "-"
        + df["arrival_date_day_of_month"].astype(str),
        format="%Y-%B-%d",
    )

    # 3. Date de réservation = arrivée - lead_time jours
    df["booking_date"] = df["arrival_date"] - pd.to_timedelta(df["lead_time"], unit="D")

    # 4. Tri chronologique ; booking_id départage les ex-aequo -> ordre 100 % reproductible
    df = df.sort_values(["booking_date", "booking_id"], kind="stable")

    # Dates en texte ISO pour le JSON
    for col in ("arrival_date", "booking_date"):
        df[col] = df[col].dt.strftime("%Y-%m-%d")

    return df


def delivery_report(err, msg):
    """Appelé par Kafka pour chaque message : on n'affiche que les échecs."""
    if err is not None:
        print(f"Échec de livraison (key={msg.key()}): {err}")


def main():
    parser = argparse.ArgumentParser(description="Rejoue les réservations dans Kafka")
    parser.add_argument(
        "--limit", type=int, default=None, help="nombre max de messages"
    )
    parser.add_argument(
        "--rate", type=float, default=100.0, help="messages/seconde (0 = max)"
    )
    args = parser.parse_args()

    df = load_bookings(CSV_PATH)
    if args.limit:
        df = df.head(args.limit)

    keys = df["hotel"].tolist()
    # to_json gère les NaN (-> null) et les types numpy : on évite les deux pièges d'un coup
    payloads = df.to_json(orient="records", lines=True).splitlines()

    producer = Producer(
        {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")}
    )
    delay = 1 / args.rate if args.rate > 0 else 0
    start = time.time()

    for i, (key, value) in enumerate(zip(keys, payloads), start=1):
        while True:
            try:
                producer.produce(TOPIC, key=key, value=value, callback=delivery_report)
                break
            except BufferError:
                # file d'attente locale pleine : on laisse Kafka vider puis on réessaie
                producer.poll(1)
        producer.poll(0)

        if delay:
            time.sleep(delay)
        if i % 1000 == 0:
            print(f"{i} messages envoyés")

    producer.flush()  # sans ça, les derniers messages ne partent jamais
    print(f"Terminé : {len(payloads)} messages en {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
