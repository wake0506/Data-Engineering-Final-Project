import json
import time
import random
import argparse
import sys
from kafka import KafkaProducer

# Sensor constraints per exam specification
SENSORS = {
    "temperature": {"unit": "C", "min": 15.0, "max": 45.0},
    "humidity": {"unit": "%", "min": 30.0, "max": 95.0},
    "pressure": {"unit": "hPa", "min": 980.0, "max": 1040.0}
}

def generate_event(source):
    sensor_type = random.choice(list(SENSORS.keys()))
    config = SENSORS[sensor_type]
    
    # Requirement: At least 10% of messages must be anomalies
    is_anomaly = random.random() < 0.1
    if is_anomaly:
        value = config["max"] + random.uniform(10.0, 50.0)
    else:
        value = random.uniform(config["min"], config["max"])

    event = {
        "sensor": sensor_type,
        "value": round(value, 2),
        "unit": config["unit"],
        "timestamp": int(time.time() * 1000),
        "source": source,
        "anomaly": is_anomaly
    }
    return event, sensor_type

def main():
    parser = argparse.ArgumentParser(description="IoT Sensor Kafka Producer")
    parser.add_argument("--count", type=int, default=200, help="Number of events to produce")
    parser.add_argument("--rate", type=float, default=10.0, help="Events per second")
    parser.add_argument("--source", type=str, default="site-A-rack-12", help="Source identifier")
    args = parser.parse_args()

    try:
        # Requirement: specific reliable configurations (acks='all', retries=5, max_in_flight=1)
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092', 'localhost:9094', 'localhost:9096'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8'),
            acks='all',
            retries=5,
            max_in_flight_requests_per_connection=1,
            linger_ms=10,
            batch_size=16384
        )
    except Exception as e:
        print(f"Failed to connect to Kafka: {e}")
        sys.exit(1)

    print(f"Starting producer: {args.count} events, rate: {args.rate}/s, source: {args.source}")
    
    try:
        for i in range(args.count):
            event, sensor_type = generate_event(args.source)
            
            # Requirement: The message key must be the sensor type
            producer.send('sensor-events', key=sensor_type, value=event)
            
            print(f"Produced [{sensor_type}]: {event}")
            time.sleep(1.0 / args.rate)
            
    except KeyboardInterrupt:
        print("\nProduction interrupted.")
    finally:
        producer.flush()
        producer.close()
        print("Producer gracefully closed.")

if __name__ == "__main__":
    main()