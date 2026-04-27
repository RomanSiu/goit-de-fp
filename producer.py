import uuid
import os

os.environ[
    'PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell'

from pyspark.sql import SparkSession
from pyspark.sql.functions import *

from main import read_event_results
from configs import kafka_config


spark = SparkSession.builder.appName('KafkaStreaming').master('local[*]').getOrCreate()

df = read_event_results("athlete_event_results")

kafka_df = df.select(
    col('athlete_id').cast('string').alias('key'),
    to_json(struct('*')).alias('value')
)

kafka_df.write \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0]) \
    .option("topic", "roman_athlete_event_results") \
    .option("kafka.security.protocol", kafka_config["security_protocol"]) \
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
    .option("kafka.sasl.jaas.config",
            f'org.apache.kafka.common.security.plain.PlainLoginModule required '
            f'username="{kafka_config["username"]}" '
            f'password="{kafka_config["password"]}";') \
    .save()

# query = kafka_df.writeStream \
#     .trigger(processingTime='5 seconds') \
#     .format("kafka") \
#     .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"][0]) \
#     .option("topic", "roman_athlete_event_results") \
#     .option("kafka.security.protocol", kafka_config["security_protocol"]) \
#     .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
#     .option("kafka.sasl.jaas.config",
#             f"org.apache.kafka.common.security.plain.PlainLoginModule required username='{kafka_config["username"]}' "
#             f"password='{kafka_config["password"]}';") \
#     .option("checkpointLocation", "/tmp/checkpoints-3") \
#     .option("failOnDataLoss", "false") \
#     .outputMode('update') \
#     .start()
