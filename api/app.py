from datetime import datetime, timezone

from flask import Flask, jsonify, request

from kafka_utils import latest_reading, publish_reading
from lake_utils import daily_stats, recent_anomalies


app = Flask(__name__)

ALLOWED_SENSORS = {
    "temperature": "C",
    "humidity": "%",
    "pressure": "hPa",
}


def response_ok(data=None, message=None, status_code=200, **extra):
    body = {"status": "success"}
    if data is not None:
        body["data"] = data
    if message:
        body["message"] = message
    body.update(extra)
    return jsonify(body), status_code


def response_error(message, status_code=400, **extra):
    body = {"status": "error", "message": message}
    body.update(extra)
    return jsonify(body), status_code


def validate_sensor(sensor_type):
    return sensor_type in ALLOWED_SENSORS


def compute_anomaly(sensor, value):
    if sensor == "temperature":
        return value > 35.0
    if sensor == "humidity":
        return value > 90.0
    if sensor == "pressure":
        return value < 990.0 or value > 1030.0
    return False


@app.route("/api/v1/health", methods=["GET"])
def health():
    return response_ok(
        {
            "service": "aerosense-sensor-api",
            "version": "1.0",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    )


@app.route("/api/v1/sensors", methods=["GET"])
def sensors():
    return response_ok(
        list(ALLOWED_SENSORS.keys()),
        count=len(ALLOWED_SENSORS),
    )


@app.route("/api/v1/sensors/<sensor_type>/latest", methods=["GET"])
def latest(sensor_type):
    if not validate_sensor(sensor_type):
        return response_error(f"Unknown sensor type '{sensor_type}'.", 404)

    try:
        reading = latest_reading(sensor_type)
    except Exception as exc:
        app.logger.exception("Kafka latest reading failed")
        return response_error("Kafka service is temporarily unavailable.", 503, detail=str(exc))

    if reading is None:
        return response_error(f"No readings available for sensor '{sensor_type}'.", 404)

    return response_ok(reading)


@app.route("/api/v1/sensors/<sensor_type>/stats", methods=["GET"])
def stats(sensor_type):
    if not validate_sensor(sensor_type):
        return response_error(f"Unknown sensor type '{sensor_type}'.", 404)

    raw_days = request.args.get("days", "7")
    try:
        days = int(raw_days)
    except ValueError:
        return response_error("Invalid 'days' parameter. It must be an integer.", 400)

    if days < 1 or days > 90:
        return response_error("'days' must be between 1 and 90.", 400)

    try:
        rows = daily_stats(sensor_type, days)
    except Exception as exc:
        app.logger.exception("Stats query failed")
        return response_error("Data lake statistics are temporarily unavailable.", 500, detail=str(exc))

    if not rows:
        return response_error(f"No statistics found for sensor '{sensor_type}'.", 404)

    return response_ok(rows, sensor_type=sensor_type, days=days, count=len(rows))


@app.route("/api/v1/anomalies", methods=["GET"])
def anomalies():
    sensor_type = request.args.get("sensor")
    raw_limit = request.args.get("limit", "10")

    if sensor_type and not validate_sensor(sensor_type):
        return response_error(f"Unknown sensor type '{sensor_type}'.", 400)

    try:
        limit = int(raw_limit)
    except ValueError:
        return response_error("Invalid 'limit' parameter. It must be an integer.", 400)

    if limit < 1 or limit > 100:
        return response_error("'limit' must be between 1 and 100.", 400)

    try:
        rows = recent_anomalies(sensor_type, limit)
    except Exception as exc:
        app.logger.exception("Anomaly query failed")
        return response_error("Data lake anomalies are temporarily unavailable.", 500, detail=str(exc))

    return response_ok(rows, sensor=sensor_type, limit=limit, count=len(rows))


@app.route("/api/v1/readings", methods=["POST"])
def create_reading():
    if not request.is_json:
        return response_error("Request body must be JSON.", 400)

    payload = request.get_json(silent=True)
    if payload is None:
        return response_error("Malformed JSON body.", 400)

    missing = [field for field in ["sensor", "value"] if field not in payload]
    if missing:
        return response_error(f"Missing required fields: {missing}", 400)

    sensor = payload["sensor"]
    if not isinstance(sensor, str):
        return response_error("'sensor' must be a string.", 400)

    if not validate_sensor(sensor):
        return response_error(f"Unknown sensor type '{sensor}'.", 422)

    try:
        value = float(payload["value"])
    except (TypeError, ValueError):
        return response_error("'value' must be numeric.", 400)

    unit = payload.get("unit", ALLOWED_SENSORS[sensor])
    if unit != ALLOWED_SENSORS[sensor]:
        return response_error(
            f"Invalid unit '{unit}' for sensor '{sensor}'. Expected '{ALLOWED_SENSORS[sensor]}'.",
            422,
        )

    reading = {
        "sensor": sensor,
        "value": value,
        "unit": unit,
        "timestamp": int(payload.get("timestamp", datetime.now(timezone.utc).timestamp() * 1000)),
        "source": payload.get("source", "api-v1"),
        "anomaly": compute_anomaly(sensor, value),
    }

    try:
        result = publish_reading(reading)
    except Exception as exc:
        app.logger.exception("Kafka publish failed")
        return response_error("Kafka service is temporarily unavailable.", 503, detail=str(exc))

    return response_ok(result, message="Reading published to Kafka.", status_code=201)


@app.errorhandler(404)
def not_found(error):
    return response_error("Resource not found.", 404)


@app.errorhandler(405)
def method_not_allowed(error):
    return response_error("HTTP method not allowed for this endpoint.", 405, code=405)


@app.errorhandler(500)
def internal_error(error):
    app.logger.exception("Unhandled server error")
    return response_error("Internal server error.", 500)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5050, debug=True)
