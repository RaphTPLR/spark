import argparse
import json
import os

from hdfs import InsecureClient
from kafka import KafkaProducer
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (avg, col, count,
                                   max as spark_max, min as spark_min, month,
                                   percentile_approx, stddev_pop, sum as spark_sum,
                                   to_date, when)
from storage import segment


ROOT = os.getenv("HDFS_ROOT", "hdfs://namenode:9000/hdfs-data")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, help="Année du profil généré")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("historical-meteo")
             .master("spark://spark-master:7077").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    client = InsecureClient(os.getenv("WEBHDFS_URL", "http://namenode:9870"), user="root")
    producer = KafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                             value_serializer=lambda value: json.dumps(value).encode("utf-8"))
    try:
        data = (spark.read.json(f"{ROOT}/*/*/weather_history_raw/history.jsonl")
                .withColumn("day", to_date("event_time"))
                .filter(col("day").isNotNull() & col("temperature").isNotNull()
                        & col("windspeed").isNotNull())
                .withColumn("month", month("day")))
        profile = (data.groupBy("country", "city", "month")
                   .agg(count("*").alias("days"), avg("temperature").alias("temp_mean"),
                        avg("windspeed").alias("wind_mean"),
                        stddev_pop("temperature").alias("temp_std"),
                        stddev_pop("windspeed").alias("wind_std"),
                        spark_min("temperature").alias("temp_min"),
                        spark_max("temperature").alias("temp_max"),
                        spark_min("windspeed").alias("wind_min"),
                        spark_max("windspeed").alias("wind_max"),
                        percentile_approx("temperature", [0.25, 0.5, 0.75]).alias("temp_quantiles"),
                        percentile_approx("windspeed", [0.25, 0.5, 0.75]).alias("wind_quantiles"),
                        avg(when((col("temperature") >= 25) | (col("windspeed") >= 10), 1.0)
                            .otherwise(0.0)).alias("alert_probability")))
        places = data.select("country", "city").distinct().collect()
        year = args.year or data.select(spark_max("day")).first()[0].year
        for place in places:
            country, city = place["country"], place["city"]
            rows = (profile.filter((col("country") == country) & (col("city") == city))
                    .orderBy("month").collect())
            missing = set(range(1, 13)) - {row["month"] for row in rows}
            invalid = [row["month"] for row in rows if not (-50 <= row["temp_mean"] <= 60)
                       or not (0 <= row["wind_mean"] <= 60)]
            if missing or invalid:
                print(f"Profil incomplet {city}, {country} : mois absents {sorted(missing)}, invalides {invalid}")
                continue
            base = f"/hdfs-data/{segment(country)}/{segment(city)}"
            values = [row.asDict(recursive=True) for row in rows]
            for path in (f"{base}/seasonal_profile/profile.json",
                         f"{base}/seasonal_profile_enriched/{year}/profile.json"):
                client.makedirs(path.rsplit("/", 1)[0])
                client.write(path, data="\n".join(json.dumps(row) for row in values) + "\n",
                             overwrite=True, encoding="utf-8")
            subset = data.filter((col("country") == country) & (col("city") == city))
            hottest = subset.orderBy(col("temperature_max").desc_nulls_last()).first()
            coldest = subset.orderBy(col("temperature_min").asc_nulls_last()).first()
            gust = subset.orderBy(col("wind_gust").desc_nulls_last()).first()
            rainy = (subset.withColumn("rain_7d", spark_sum("precipitation").over(
                Window.partitionBy("country", "city").orderBy(col("day").cast("timestamp").cast("long"))
                .rangeBetween(-6 * 86400, 0)))
                     .orderBy(col("rain_7d").desc_nulls_last()).first())
            records = {"country": country, "city": city,
                       "hottest_day": hottest["event_time"], "hottest_temperature": hottest["temperature_max"],
                       "coldest_day": coldest["event_time"], "coldest_temperature": coldest["temperature_min"],
                       "strongest_gust_day": gust["event_time"], "strongest_gust": gust["wind_gust"],
                       "wettest_7d_end": rainy["event_time"], "wettest_7d_mm": rainy["rain_7d"]}
            path = f"{base}/weather_records/records.json"
            client.makedirs(path.rsplit("/", 1)[0])
            client.write(path, data=json.dumps(records) + "\n", overwrite=True, encoding="utf-8")
            producer.send("weather_records", records).get(timeout=20)
            print(f"{city}, {country} : 12 mois validés, records publiés")
    finally:
        producer.flush()
        producer.close()
        spark.stop()


if __name__ == "__main__":
    main()
