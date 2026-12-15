import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (avg, col, count, date_format, from_json, greatest,
                                   lit, max as spark_max, min as spark_min, sum as spark_sum,
                                   to_json, to_timestamp, when, window, struct)
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)


BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
ROOT = os.getenv("HDFS_ROOT", "hdfs://namenode:9000/hdfs-data")
CHECKPOINT = "/home/jovyan/work/checkpoints"


def spark_session():
    return SparkSession.builder.appName("kafka-meteo").master("spark://spark-master:7077").getOrCreate()


def source(spark, topic, schema):
    kafka = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
             .option("subscribe", topic).option("startingOffsets", "earliest").load())
    return kafka.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")


def output(df, topic, name):
    values = df.select(to_json(struct(*df.columns)).alias("value"))
    return (values.writeStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
            .option("topic", topic).option("checkpointLocation", f"{CHECKPOINT}/{name}")
            .outputMode("append").start())


RAW_SCHEMA = StructType([
    StructField("event_time", StringType()), StructField("city", StringType()),
    StructField("country", StringType()), StructField("temperature", DoubleType()),
    StructField("windspeed", DoubleType()), StructField("weather_code", IntegerType()),
])
TRANSFORMED_SCHEMA = StructType(RAW_SCHEMA.fields + [
    StructField("wind_alert_level", StringType()),
    StructField("heat_alert_level", StringType()),
])


def transformed(spark):
    raw = source(spark, "weather_stream", RAW_SCHEMA)
    return (raw.filter(col("event_time").isNotNull() & col("temperature").isNotNull()
                       & col("windspeed").isNotNull())
            .withColumn("wind_alert_level", when(col("windspeed") < 10, "level_0")
                        .when(col("windspeed") <= 20, "level_1").otherwise("level_2"))
            .withColumn("heat_alert_level", when(col("temperature") < 25, "level_0")
                        .when(col("temperature") <= 35, "level_1").otherwise("level_2")))


def aggregates(spark):
    data = source(spark, "weather_transformed", TRANSFORMED_SCHEMA)
    data = data.withColumn("event_time", to_timestamp("event_time"))
    data = data.filter(col("event_time").isNotNull()).withWatermark("event_time", "10 minutes")
    return (data.groupBy(window("event_time", "5 minutes", "1 minute"), "country", "city")
            .agg(spark_sum(when(col("wind_alert_level") != "level_0", 1).otherwise(0)).alias("wind_alerts"),
                 spark_sum(when(col("heat_alert_level") != "level_0", 1).otherwise(0)).alias("heat_alerts"),
                 spark_sum(when(col("wind_alert_level") == "level_1", 1).otherwise(0)).alias("wind_level_1"),
                 spark_sum(when(col("wind_alert_level") == "level_2", 1).otherwise(0)).alias("wind_level_2"),
                 spark_sum(when(col("heat_alert_level") == "level_1", 1).otherwise(0)).alias("heat_level_1"),
                 spark_sum(when(col("heat_alert_level") == "level_2", 1).otherwise(0)).alias("heat_level_2"),
                 avg("temperature").alias("temperature_avg"),
                 spark_min("temperature").alias("temperature_min"),
                 spark_max("temperature").alias("temperature_max"),
                 count("*").alias("measurements")))


def anomalies(spark):
    data = source(spark, "weather_transformed", TRANSFORMED_SCHEMA)
    profiles = (spark.read.json(f"{ROOT}/*/*/seasonal_profile_enriched/*/profile.json")
                .select("country", "city", "month", "temp_mean", "wind_mean",
                        "wind_std", "alert_probability"))
    data = data.withColumn("month", date_format(to_timestamp("event_time"), "M").cast("int"))
    joined = data.join(profiles, ["country", "city", "month"], "inner")
    temperature = (joined.filter(abs(col("temperature") - col("temp_mean")) > 5)
                   .select("event_time", "country", "city", lit("temperature").alias("variable"),
                           col("temperature").alias("observed_value"),
                           col("temp_mean").alias("expected_value"),
                           when(col("temperature") > col("temp_mean"), "heat_wave")
                           .otherwise("cold_wave").alias("anomaly_type")))
    wind = (joined.filter(col("windspeed") > col("wind_mean") + 2 * col("wind_std"))
            .select("event_time", "country", "city", lit("windspeed").alias("variable"),
                    col("windspeed").alias("observed_value"),
                    col("wind_mean").alias("expected_value"), lit("strong_wind").alias("anomaly_type")))
    alert = (joined.filter(((col("wind_alert_level") != "level_0") |
                            (col("heat_alert_level") != "level_0")) & (col("alert_probability") < 0.1))
             .select("event_time", "country", "city", lit("alert").alias("variable"),
                     lit(1.0).alias("observed_value"), col("alert_probability").alias("expected_value"),
                     lit("unusual_alert").alias("anomaly_type")))
    return temperature.unionByName(wind).unionByName(alert).withColumn("is_anomaly", lit(True))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["transform", "aggregate", "anomaly"])
    args = parser.parse_args()
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    if args.mode == "transform":
        query = output(transformed(spark), "weather_transformed", "transform")
    elif args.mode == "aggregate":
        query = (aggregates(spark).writeStream.format("console").outputMode("append")
                 .option("truncate", "false").option("checkpointLocation", f"{CHECKPOINT}/aggregate").start())
    else:
        query = output(anomalies(spark), "weather_anomalies", "anomaly")
    query.awaitTermination()


if __name__ == "__main__":
    main()
