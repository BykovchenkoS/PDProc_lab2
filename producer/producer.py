import csv
import json
import time
from kafka import KafkaProducer


def main():
    producer = KafkaProducer(
        bootstrap_servers=['kafka:9092'],
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    topic_name = 'taxi_trips'

    print("Starting NYC Taxi Producer...")
    with open('/data/yellow_tripdata_2020-06.csv', mode='r', encoding='utf-8') as file:
        reader = csv.DictReader(file)

        while True:
            for row in reader:
                key = row.get('PULocationID', '')
                producer.send(topic_name, key=key, value=row)
                print(f"Sent trip to partition | Key: {key} | Dist: {row['trip_distance']}")
                time.sleep(0.5)

            print("--- Датасет закончился. Начинаем заново... ---")
            file.seek(0)
            next(reader)


if __name__ == "__main__":
    main()
