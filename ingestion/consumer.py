import json
import os

import psycopg
from confluent_kafka import Consumer
from dotenv import load_dotenv
from psycopg.types.json import Jsonb

load_dotenv()

TOPIC = "bookings"

INSERT_SQL = """
INSERT INTO raw.bookings (booking_id, payload)
VALUES (%s, %s)
ON CONFLICT (booking_id) DO NOTHING
"""


def get_pg_connection():
    return psycopg.connect(
        host="localhost",
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


def main():
    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"
            ),
            "group.id": "bookings-to-postgres",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    conn = get_pg_connection()
    count = 0
    print("En écoute sur 'bookings'... (Ctrl+C pour quitter)")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"EErreur KAFKA: {msg.error()}")
                continue

            data = json.loads(msg.value())

            with conn.cursor() as cur:
                cur.execute(INSERT_SQL, (data["booking_id"], Jsonb(data)))
            conn.commit()
            consumer.commit(message=msg, asynchronous=False)

            count += 1
            if count % 1000 == 0:
                print(f"{count} messages insérés")
    except KeyboardInterrupt:
        print("\nArrêt demandé.")
    finally:
        consumer.close()
        conn.close()
        print(f"Total traité : {count} messages")


if __name__ == "__main__":
    main()
