from flask import Flask, jsonify, request
from kafka_utils import IngestionProducer
from lake_utils import LakeReader

app = Flask(__name__)

# Initialize singletons safely
try:
    producer = IngestionProducer()
    lake_reader = LakeReader()
except Exception as e:
    print(f"[WARN] Ingestion/Storage infrastructure bootstrap delayed: {e}")
    producer = None
    lake_reader = None

# 1. GET /health
@app.route('/health', methods=['GET'])
def health_check():
    return jsonify({
        "status": "healthy",
        "service": "aerosense-iot-api-gateway",
        "dependencies": {
            "kafka_cluster": "connected" if producer else "disconnected",
            "data_lake": "accessible" if lake_reader else "inaccessible"
        }
    }), 200

# 2. GET /sensors
@app.route('/sensors', methods=['GET'])
def list_sensors():
    try:
        sensors = lake_reader.get_unique_sensors()
        return jsonify({"sensors": sensors}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# 3. GET /sensors/<type>/latest
@app.route('/sensors/<type>/latest', methods=['GET'])
def get_latest(type):
    try:
        reading = lake_reader.get_latest_reading(type)
        if not reading:
            return jsonify({"error": f"No data found for sensor type: {type}"}), 442 # Unprocessable Entity / Unregistered
        return jsonify({"latest_reading": reading}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# 4. GET /sensors/<type>/stats
@app.route('/sensors/<type>/stats', methods=['GET'])
def get_stats(type):
    try:
        stats = lake_reader.get_sensor_stats(type)
        return jsonify({
            "sensor_type": type,
            "historical_aggregates": stats
        }), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# 5. GET /anomalies
@app.route('/anomalies', methods=['GET'])
def list_anomalies():
    try:
        anomalies = lake_reader.get_all_anomalies()
        return jsonify({
            "total_fetched": len(anomalies),
            "anomalies": anomalies
        }), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# 6. POST /readings (Edge Data Ingestion)
@app.route('/readings', methods=['POST'])
def post_reading():
    # Validation 1: Check Content-Type header (HTTP 400 Bad Request)
    if not request.is_json:
        return jsonify({"error": "Bad Request. Payload must be a valid JSON map."}), 400
    
    data = request.get_json()
    
    # Validation 2: Check semantic schema requirements (HTTP 422 Unprocessable Entity)
    required_fields = ["sensor", "value", "unit", "timestamp"]
    missing_fields = [field for field in required_fields if field not in data]
    if missing_fields:
        return jsonify({
            "error": "Unprocessable Entity",
            "missing_required_fields": missing_fields
        }), 422

    try:
        sensor_type = str(data["sensor"])
        # Publish streaming event seamlessly to Kafka pipeline
        meta = producer.send_reading('sensor-events', sensor_type, data)
        return jsonify({
            "message": "Telemetry event successfully ingested into stream backbone",
            "delivery_metadata": meta
        }), 201
    except Exception as e:
        return jsonify({"error": str(e)}), 500

if __name__ == "__main__":
    # Standard engineering deployment binding to localhost
    app.run(host="127.0.0.1", port=5000, debug=False)