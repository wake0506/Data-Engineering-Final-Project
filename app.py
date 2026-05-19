import logging
from flask import Flask, jsonify, request
from kafka_utils import IngestionProducer
from lake_utils import LakeReader

app = Flask(__name__)

logging.basicConfig(level=logging.INFO)
ALLOWED_SENSORS = ["temperature", "humidity", "pressure"]

try:
    producer = IngestionProducer()
    lake_reader = LakeReader()
except Exception as e:
    app.logger.error(f"[BOOTSTRAP ERROR] Infrastructure layer connection failed: {e}")
    producer = None
    lake_reader = None

@app.errorhandler(404)
def not_found_error(error):
    return jsonify({"error": "Not Found", "message": "The requested URL or resource does not exist."}), 404

@app.errorhandler(405)
def method_not_allowed_error(error):
    return jsonify({"error": "Method Not Allowed", "message": "The HTTP method is not allowed for this endpoint."}), 405

@app.errorhandler(500)
def internal_server_error(error):
    app.logger.error(f"[GLOBAL 500] Unhandled exception triggered: {error}")
    return jsonify({"error": "Internal Server Error", "message": "An unexpected server-side error occurred."}), 500


@app.route('/api/v1/health', methods=['GET'])
def health_check():
    return jsonify({
        "status": "healthy",
        "service": "aerosense-iot-api-gateway",
        "dependencies": {
            "kafka_cluster": "connected" if producer else "disconnected",
            "data_lake": "accessible" if lake_reader else "inaccessible"
        }
    }), 200

@app.route('/api/v1/sensors', methods=['GET'])
def list_sensors():
    try:
        sensors = lake_reader.get_unique_sensors()
        return jsonify({"sensors": sensors}), 200
    except Exception as e:
        app.logger.error(f"Failed to fetch unique sensors: {e}")
        return jsonify({"error": "Internal Server Error", "details": str(e)}), 500

@app.route('/api/v1/sensors/<type>/latest', methods=['GET'])
def get_latest(type):
    if type not in ALLOWED_SENSORS:
        return jsonify({"error": "Unprocessable Entity", "message": f"Sensor type '{type}' is invalid."}), 422
        
    try:
        reading = lake_reader.get_latest_reading(type)
        if not reading:
            return jsonify({"error": "Not Found", "message": f"No historical records found for: {type}"}), 404
        return jsonify({"latest_reading": reading}), 200
    except Exception as e:
        app.logger.error(f"Error retrieving latest reading for {type}: {e}")
        return jsonify({"error": "Internal Server Error"}), 500

@app.route('/api/v1/sensors/<type>/stats', methods=['GET'])
def get_stats(type):
    if type not in ALLOWED_SENSORS:
        return jsonify({"error": "Unprocessable Entity", "message": f"Sensor type '{type}' is invalid."}), 422
        
    days_str = request.args.get('days')
    if days_str:
        try:
            days = int(days_str)
            if not (1 <= days <= 90):
                return jsonify({"error": "Unprocessable Entity", "message": "Parameter 'days' must be an integer between 1 and 90."}), 422
        except ValueError:
            return jsonify({"error": "Bad Request", "message": "Parameter 'days' must be a valid integer syntax."}), 400
    
    try:
        stats = lake_reader.get_sensor_stats(type)
        return jsonify({
            "sensor_type": type,
            "historical_aggregates": stats
        }), 200
    except Exception as e:
        app.logger.error(f"Error retrieving statistics for {type}: {e}")
        return jsonify({"error": "Internal Server Error"}), 500

@app.route('/api/v1/anomalies', methods=['GET'])
def list_anomalies():
    sensor_filter = request.args.get('sensor')
    limit_str = request.args.get('limit')
    
    if sensor_filter and sensor_filter not in ALLOWED_SENSORS:
        return jsonify({"error": "Unprocessable Entity", "message": f"Filtered sensor type '{sensor_filter}' is invalid."}), 422
        
    limit = 100
    if limit_str:
        try:
            limit = int(limit_str)
            if limit <= 0:
                return jsonify({"error": "Bad Request", "message": "Parameter 'limit' must be a positive non-zero integer."}), 400
        except ValueError:
            return jsonify({"error": "Bad Request", "message": "Parameter 'limit' must be a valid integer."}), 400
            
    try:
        anomalies = lake_reader.get_all_anomalies()
        
        if sensor_filter:
            anomalies = [a for a in anomalies if a.get("sensor_type") == sensor_filter or a.get("sensor") == sensor_filter]
            
        anomalies = anomalies[:limit]
        
        return jsonify({
            "total_fetched": len(anomalies),
            "anomalies": anomalies
        }), 200
    except Exception as e:
        app.logger.error(f"Error compiling anomalies stream: {e}")
        return jsonify({"error": "Internal Server Error"}), 500

@app.route('/api/v1/readings', methods=['POST'])
def post_reading():
    if not request.is_json:
        return jsonify({"error": "Bad Request", "message": "Payload must be a valid application/json map."}), 400
    
    data = request.get_json()
    
    required_fields = ["sensor", "value", "unit", "timestamp"]
    missing_fields = [field for field in required_fields if field not in data]
    if missing_fields:
        return jsonify({
            "error": "Unprocessable Entity",
            "message": f"Missing core semantic fields: {missing_fields}"
        }), 422
        
    if data["sensor"] not in ALLOWED_SENSORS:
        return jsonify({"error": "Unprocessable Entity", "message": f"Sensor '{data['sensor']}' is unregistered."}), 422
        
    if not isinstance(data["value"], (int, float)):
        return jsonify({"error": "Unprocessable Entity", "message": "Field 'value' must be a valid numeric type (float/int)."}), 422

    try:
        sensor_type = str(data["sensor"])
        meta = producer.send_reading('sensor-events', sensor_type, data)
        return jsonify({
            "message": "Telemetry event successfully ingested into stream backbone",
            "delivery_metadata": meta
        }), 201
    except Exception as e:
        app.logger.error(f"Inbound edge ingestion gate blocked: {e}")
        return jsonify({"error": "Internal Server Error", "details": str(e)}), 500

if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False)