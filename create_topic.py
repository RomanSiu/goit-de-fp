from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config

admin_client = KafkaAdminClient(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password']
)

num_partitions = 2
replication_factor = 1
topic_name = 'roman_athlete_event_results'

topic = NewTopic(name=topic_name,
                    num_partitions=num_partitions,
                    replication_factor=replication_factor)

try:
    admin_client.delete_topics(topics=[topic_name])
    admin_client.create_topics(new_topics=[topic], validate_only=False)
    print(f"Topics created successfully.")
except Exception as e:
    print(f"An error occurred: {e}")

print(admin_client.list_topics())

admin_client.close()