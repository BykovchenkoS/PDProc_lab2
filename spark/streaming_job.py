from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, from_json, expr
from pyspark.sql.types import StructType, StructField, StringType
import psycopg2
import pandas as pd
import time

spark = SparkSession.builder \
    .appName("NYCTaxiStreaming") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Схема данных (все колонки как строки, это защитит от падений на пустых ячейках CSV)
schema = StructType([
    StructField("VendorID", StringType(), True),
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    StructField("passenger_count", StringType(), True),
    StructField("trip_distance", StringType(), True),
    StructField("RatecodeID", StringType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", StringType(), True),
    StructField("DOLocationID", StringType(), True),
    StructField("payment_type", StringType(), True),
    StructField("fare_amount", StringType(), True),
    StructField("extra", StringType(), True),
    StructField("mta_tax", StringType(), True),
    StructField("tip_amount", StringType(), True),
    StructField("tolls_amount", StringType(), True),
    StructField("improvement_surcharge", StringType(), True),
    StructField("total_amount", StringType(), True),
    StructField("congestion_surcharge", StringType(), True)
])


# UDF ФУНКЦИЯ (Категоризация поездок по расстоянию)
def categorize_trip(distance):
    if distance is None or distance <= 0: return "Invalid/Cancelled"
    if distance < 2.0:
        return "Short"
    elif distance < 7.0:
        return "Medium"
    else:
        return "Long"


categorize_udf = udf(categorize_trip, StringType())

# Чтение стрима из Kafka
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "taxi_trips") \
    .option("startingOffsets", "earliest") \
    .load()

# Извлекаем JSON и парсим
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

# Конвертация строк в числа (пустые строки автоматически станут null)
df_converted = df_parsed.select(
    col("PULocationID").cast("int").alias("PULocationID"),
    col("trip_distance").cast("double").alias("trip_distance"),
    col("fare_amount").cast("double").alias("fare_amount"),
    col("passenger_count").cast("double").alias("passenger_count")
)

# Оставляем только валидные поездки
df_filtered = df_converted.filter(
    (col("trip_distance") > 0) &
    (col("fare_amount") > 0) &
    (col("passenger_count") > 0)
)

# Применяем UDF
df_enriched = df_filtered.withColumn("trip_category", categorize_udf(col("trip_distance")))

# Агрегируем (группировка по району посадки)
df_aggregated = df_enriched.groupBy("PULocationID") \
    .agg(
    expr("sum(fare_amount)").alias("total_fare"),
    expr("avg(passenger_count)").alias("avg_passengers")
)


def write_to_postgres(batch_df, batch_id):
    start_time = time.time()

    pandas_df = batch_df.toPandas()

    if not pandas_df.empty:
        try:
            conn = psycopg2.connect(
                host="postgres",
                database="taxi_db",
                user="admin",
                password="password"
            )
            cursor = conn.cursor()

            for index, row in pandas_df.iterrows():
                if pd.isna(row['PULocationID']) or pd.isna(row['total_fare']) or pd.isna(row['avg_passengers']):
                    continue

                cursor.execute("""
                    INSERT INTO zone_revenue (pickup_location_id, total_fare, avg_passengers) 
                    VALUES (%s, %s, %s)
                    ON CONFLICT (pickup_location_id) 
                    DO UPDATE SET 
                        total_fare = EXCLUDED.total_fare,
                        avg_passengers = EXCLUDED.avg_passengers,
                        processing_time = CURRENT_TIMESTAMP;
                """, (
                    int(row['PULocationID']),
                    float(row['total_fare']),
                    float(row['avg_passengers'])
                ))

            conn.commit()
            cursor.close()
            conn.close()

            end_time = time.time()
            duration = end_time - start_time
            print(f"Батч {batch_id} записан ({len(pandas_df)} строк). Время записи: {duration:.4f} сек.")

        except Exception as e:
            print(f"ошибка {e}")
    else:
        print(f"Батч {batch_id} пуст")


query = df_aggregated.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("update") \
    .start()

print("--- ..... ---")
time.sleep(30)

jdbc_url = "jdbc:postgresql://postgres:5432/taxi_db"
jdbc_properties = {
    "user": "admin",
    "password": "password",
    "driver": "org.postgresql.Driver"
}

print("\nбез параллелизма")
start_seq = time.time()
df_seq = spark.read.jdbc(url=jdbc_url, table="zone_revenue", properties=jdbc_properties)
df_seq_count = df_seq.count()
time_seq = time.time() - start_seq
print(f"Прочитано строк: {df_seq_count}. Время: {time_seq:.4f} сек.")


print("\n=== параллелизм===")
start_par = time.time()
df_par = spark.read.jdbc(
    url=jdbc_url,
    table="zone_revenue",
    column="pickup_location_id",
    lowerBound=1,
    upperBound=265,
    numPartitions=3,
    properties=jdbc_properties
)
df_par_count = df_par.count()
time_par = time.time() - start_par
print(f"Прочитано строк: {df_par_count}. Время: {time_par:.4f} сек.")

query.awaitTermination()
