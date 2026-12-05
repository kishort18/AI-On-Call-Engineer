
from datetime import datetime
from threading import Lock

from flask import Flask, jsonify

app = Flask(__name__)

state_lock = Lock()

application_state = {
    "status": "UP",
    "error": None,
    "logs": []
}


def add_log(message):
    entry = {
        "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "message": message
    }

    with state_lock:
        application_state["logs"].insert(0, entry)
        application_state["logs"] = application_state["logs"][:50]


@app.route("/", methods=["GET"])
def home():
    with state_lock:
        status = application_state["status"]

    return jsonify({
        "service": "Monitored Demo Application",
        "status": status,
        "message": "Separate application monitored by AI On-Call Engineer."
    })


@app.route("/health", methods=["GET"])
def health():
    with state_lock:
        status = application_state["status"]
        error = application_state["error"]

    if status != "UP":
        return jsonify({
            "status": "DOWN",
            "error": error or "Application is unhealthy",
            "checked_at": datetime.now().isoformat(timespec="seconds")
        }), 503

    return jsonify({
        "status": "UP",
        "checked_at": datetime.now().isoformat(timespec="seconds")
    }), 200


@app.route("/logs", methods=["GET"])
def get_logs():
    with state_lock:
        current_logs = list(application_state["logs"])

    return jsonify(current_logs), 200


@app.route("/simulate-failure", methods=["POST"])
def simulate_failure():
    with state_lock:
        application_state["status"] = "DOWN"
        application_state["error"] = "Database connection failed"

    add_log("Simulated failure: database connection failed.")

    return jsonify({
        "message": "Failure simulated in the separate monitored application.",
        "status": "DOWN"
    }), 200


@app.route("/recover", methods=["POST"])
def recover():
    with state_lock:
        application_state["status"] = "UP"
        application_state["error"] = None

    add_log("Recovery endpoint called. Application health restored.")

    return jsonify({
        "message": "Application health restored.",
        "status": "UP"
    }), 200


if __name__ == "__main__":
    add_log("Monitored demo application started.")

    print("\nMONITORED APPLICATION")
    print("---------------------")
    print("Application URL : http://127.0.0.1:5001")
    print("Health endpoint : http://127.0.0.1:5001/health")
    print("Logs endpoint   : http://127.0.0.1:5001/logs")
    print("Failure test    : POST /simulate-failure")
    print("Recovery test   : POST /recover")
    print("---------------------\n")

    app.run(
        host="127.0.0.1",
        port=5001,
        debug=False,
        use_reloader=False,
        threaded=True
    )
