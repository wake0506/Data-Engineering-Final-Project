import json
from kafka import KafkaProducer

class IngestionProducer:
    def __init__(self, bootstrap_servers=None):
        if bootstrap_servers is None:
            bootstrap_servers = ['localhost:9092', 'localhost:9094', 'localhost:9096']
        
        # High reliability enterprise configurations matching Part 2
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8'),
            acks='all',
            retries=3
        )

    def send_reading(self, topic, sensor_type, payload):
        try:
            future = self.producer.send(topic, key=sensor_type, value=payload)
            self.producer.flush()
            record_metadata = future.get(timeout=5)
            return {
                "status": "success",
                "topic": record_metadata.topic,
                "partition": record_metadata.partition,
                "offset": record_metadata.offset
            }
        except Exception as e:
            raise RuntimeError(f"Kafka publishing failed: {str(e)}")

    def close(self):
        self.producer.close()