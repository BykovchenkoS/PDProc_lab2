FROM python:3.9-slim
WORKDIR /app
RUN pip install kafka-python

COPY producer/producer.py /app/producer.py
COPY data/yellow_tripdata_2020-06.csv /data/yellow_tripdata_2020-06.csv
CMD ["python", "-u", "/app/producer.py"]