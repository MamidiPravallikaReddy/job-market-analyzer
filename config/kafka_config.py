import os
import json
from dotenv import load_dotenv

load_dotenv()

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
JOB_TOPIC = os.getenv('KAFKA_TOPIC_JOB_POSTINGS', 'job_postings')

# Producer Configuration
PRODUCER_CONFIG = {
    'bootstrap_servers': KAFKA_BOOTSTRAP_SERVERS,
    'acks': 'all',
    'retries': 3,
    'max_in_flight_requests_per_connection': 1,
    'compression_type': 'snappy',
    'value_serializer': lambda v: json.dumps(v).encode('utf-8') if v else None
}