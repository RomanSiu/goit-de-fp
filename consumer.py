import os

os.environ[
    'PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell'

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from configs import kafka_config, jdbc_config
from main import read_athletes_bio


spark = SparkSession.builder \
    .config("spark.jars", "mysql-connector-j-8.0.32.jar") \
    .appName("KafkaStreaming") \
    .getOrCreate()

schema = StructType([
    StructField("edition", StringType()),
    StructField("edition_id", StringType()),
    StructField("country_noc", StringType()),
    StructField("sport", StringType()),
    StructField("event", StringType()),
    StructField("result_id", StringType()),
    StructField("athlete", StringType()),
    StructField("athlete_id", StringType()),
    StructField("pos", StringType()),
    StructField("medal", StringType()),
    StructField("isTeamSport", BooleanType())
])

df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", kafka_config['security_protocol']) \
    .option("kafka.sasl.mechanism", kafka_config['sasl_mechanism']) \
    .option("kafka.sasl.jaas.config",
                 f"org.apache.kafka.common.security.plain.PlainLoginModule "
                 f"required username='{kafka_config["username"]}'"
                 f"password='{kafka_config["password"]}';") \
    .option("subscribe", "roman_athlete_event_results") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", "5") \
    .load()

events_df = df \
    .select(from_json(col("value").cast(StringType()), schema).alias("data")) \
    .select("data.*")

bio_df = read_athletes_bio("athlete_bio")
bio_df = bio_df.drop('country_noc')

joined_df = events_df.join(bio_df.hint('broadcast'), on='athlete_id', how='inner')

agg_df = joined_df.groupby('sport', 'medal', 'sex', 'country_noc').agg(
    avg(col('weight')).alias('avg_weight'),
    avg(col('height')).alias('avg_height'),
).withColumn(
    'timestamp',
    current_timestamp()
)

def compute_stats(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        print(f"[batch {batch_id}] empty – skipping")
        return

    (
        batch_df
        .select(to_json(struct("*")).alias("value"))
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0])
        .option("kafka.security.protocol", kafka_config['security_protocol'])
        .option("kafka.sasl.mechanism", kafka_config['sasl_mechanism'])
        .option("kafka.sasl.jaas.config",
                f"org.apache.kafka.common.security.plain.PlainLoginModule "
                f"required username='{kafka_config["username"]}'"
                f"password='{kafka_config["password"]}';")
        .option("topic", 'romans_athlete_enriched')
        .save()
    )
    print(f"[batch {batch_id}] Sent stats to Kafka topic 'romans_athlete_enriched'")

    (
        batch_df.write
        .format("jdbc")
        .option("url", jdbc_config['jdbc_url'])
        .option("dbtable", "romans.athlete_enriched_agg")
        .option("user", jdbc_config['jdbc_user'])
        .option("password", jdbc_config['jdbc_password'])
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .mode("overwrite")
        .save()
    )
    print(f"[batch {batch_id}] Saved stats to MySQL table 'athlete_stats'")

agg_df.writeStream \
    .foreachBatch(compute_stats) \
    .outputMode('complete') \
    .option("checkpointLocation", "/tmp/checkpoints/athlete_pipeline") \
    .trigger(processingTime="30 seconds") \
    .start() \
    .awaitTermination()
