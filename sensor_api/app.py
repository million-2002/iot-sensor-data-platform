from flask import Flask, jsonify, request, abort
from datetime import datetime, timezone
import json
from kafka_utils import get_latest_readings, publish_reading
from lake_utils import get_statistics, get_sensor_types

app = Flask(__name__)
API_VERSION = "1.0"
API_PREFIX = "/api/v1"

# 传感器类型白名单
VALID_SENSORS = {"temperature", "humidity", "pressure"}

# ==================== Step1 基础框架 + 健康检查接口 ====================
@app.route(f"{API_PREFIX}/health")
def health():
    return jsonify({
        "status": "ok",
        "version": API_VERSION,
        "service": "sensor-data-api",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }), 200

# ==================== Step2 传感器列表 + 最新读数接口 ====================
@app.route(f"{API_PREFIX}/sensors")
def list_sensors():
    try:
        sensor_types = get_sensor_types()
        return jsonify({
            "status": "success",
            "count": len(sensor_types),
            "data": sensor_types
        }), 200
    except Exception as exc:
        app.logger.error("list sensors error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve sensor list."
        }), 500

@app.route(f"{API_PREFIX}/sensors/<sensor_type>/latest")
def latest_reading(sensor_type: str):
    if sensor_type not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Unknown SENSOR type '{sensor_type}'. Valid types: {sorted(VALID_SENSORS)}"
        }), 404

    try:
        reading = get_latest_readings(sensor_type, n=1)
        if not reading:
            return jsonify({
                "status": "error",
                "message": f"No readings available for sensor {sensor_type}."
            }), 404
        return jsonify({
            "status": "success",
            "reading": reading[0],
        }), 200
    except Exception as exc:
        app.logger.error("latest reading error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve latest reading."
        }), 500

# ==================== Step3 数据湖统计接口 ====================
@app.route(f"{API_PREFIX}/sensors/<sensor_type>/stats")
def sensor_stats(sensor_type: str):
    if sensor_type not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Unknown SENSOR type '{sensor_type}'."
        }), 404

    try:
        days = int(request.args.get("days", 7))
        if days < 1 or days > 90:
            raise ValueError("days must be between 1 and 90")
    except (ValueError, TypeError) as exc:
        return jsonify({
            "status": "error",
            "message": f"Invalid 'days' parameter: {exc}"
        }), 400

    try:
        stats = get_statistics(sensor_type, days=days)
        return jsonify({
            "status": "success",
            "sensor_type": sensor_type,
            "days": days,
            "count": len(stats),
            "data": stats
        }), 200
    except Exception as exc:
        app.logger.error("sensor stats error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to retrieve statistics."
        }), 500

# ==================== Step4 写入Kafka的POST接口 ====================
REQUIRED_FIELDS = {"sensor", "value"}

@app.route(f"{API_PREFIX}/readings", methods=["POST"])
def create_reading():
    body = request.get_json(silent=True)
    if body is None:
        return jsonify({
            "status": "error",
            "message": "Request body must be valid JSON."
        }), 400

    missing = REQUIRED_FIELDS - set(body.keys())
    if missing:
        return jsonify({
            "status": "error",
            "message": f"Missing required fields: {missing}"
        }), 400

    sensor = body["sensor"]
    if sensor not in VALID_SENSORS:
        return jsonify({
            "status": "error",
            "message": f"Invalid sensor type '{sensor}'."
        }), 422

    try:
        value = float(body["value"])
    except (ValueError, TypeError):
        return jsonify({
            "status": "error",
            "message": "'value' must be a number."
        }), 422

    reading = {
        "sensor": sensor,
        "value": value,
        "unit": body.get("unit", ""),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "api-timestamp",
        "anomaly": False
    }

    try:
        metadata = publish_reading(reading)
        return jsonify({
            "status": "success",
            "message": "Reading published to Kafka.",
            "data": reading,
            "partition": metadata["partition"],
            "offset": metadata["offset"]
        }), 201
    except Exception as exc:
        app.logger.error("create reading error: %s", exc)
        return jsonify({
            "status": "error",
            "message": "Failed to publish reading."
        }), 500

# ==================== Step5 全局错误处理 ====================
@app.errorhandler(404)
def not_found(e):
    return jsonify({
        "status": "error",
        "code": 404,
        "message": "The requested resource was not found."
    }), 404

@app.errorhandler(405)
def method_not_allowed(e):
    return jsonify({
        "status": "error",
        "code": 405,
        "message": "Method not allowed for this endpoint."
    }), 405

@app.errorhandler(500)
def internal_error(e):
    return jsonify({
        "status": "error",
        "code": 500,
        "message": "An internal server error occurred."
    }), 500

# 启动服务
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
