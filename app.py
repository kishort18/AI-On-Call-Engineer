import os
import re
import sys
import time
import sqlite3
import threading
import subprocess
import smtplib
from email.message import EmailMessage
from collections import deque
from statistics import median
from datetime import datetime
from pathlib import Path

import requests
from flask import Flask, jsonify, render_template_string, request
from dotenv import load_dotenv
from google import genai

# ==========================================================
# CONFIGURATION
# ==========================================================

BASE_DIR = Path(__file__).resolve().parent
os.chdir(BASE_DIR)
load_dotenv(BASE_DIR / ".env")

API_KEY = os.getenv("GEMINI_API_KEY")
MODEL = "gemini-3.5-flash-lite"

TARGET_SCRIPT = BASE_DIR / "target_app.py"
TARGET_BASE_URL = "http://127.0.0.1:5001"
HEALTH_URL = f"{TARGET_BASE_URL}/health"
LOGS_URL = f"{TARGET_BASE_URL}/logs"
FAILURE_URL = f"{TARGET_BASE_URL}/simulate-failure"
RECOVER_URL = f"{TARGET_BASE_URL}/recover"

CHECK_INTERVAL = 3
REQUEST_TIMEOUT = 2
STARTUP_WAIT = 12
DATABASE = str(BASE_DIR / "incidents.db")

# Optional SMTP email notifications. Blank settings safely disable email.
SMTP_HOST = os.getenv("SMTP_HOST")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USERNAME = os.getenv("SMTP_USERNAME")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD")
ALERT_FROM = os.getenv("ALERT_FROM") or SMTP_USERNAME
ALERT_TO = os.getenv("ALERT_TO")
SMTP_USE_TLS = os.getenv("SMTP_USE_TLS", "true").lower() == "true"

# Adaptive performance anomaly thresholds.
# A website is flagged only after repeated slow checks relative to its own baseline.
ANOMALY_MIN_SAMPLES = 5
ANOMALY_MULTIPLIER = 3.0
ANOMALY_MIN_EXTRA_MS = 1500
ANOMALY_CONFIRMATIONS = 3
RECOVERY_CONFIRMATIONS = 3

app = Flask(__name__)
state_lock = threading.RLock()
monitor_lock = threading.Lock()
process_lock = threading.RLock()

target_process = None
website_response_history = {}  # rolling in-memory samples per monitored website
website_slow_streak = {}       # consecutive anomalous checks per website
website_normal_streak = {}     # consecutive normal checks per website
monitor_started = False
incident_active = False

state = {
    "status": "STARTING",
    "process_status": "Starting",
    "error": None,
    "ai_status": "Waiting",
    "diagnosis": "Starting the monitored application.",
    "recovery_status": "Not required",
    "recovery_action": "None",
    "recovery_duration_seconds": None,
    "last_check": None,
    "incident_count": 0,
    "logs": [],
    "target_url": TARGET_BASE_URL,
}


# ==========================================================
# DATABASE
# ==========================================================

def db_connect():
    connection = sqlite3.connect(DATABASE, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def initialize_database():
    with db_connect() as connection:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                error TEXT,
                diagnosis TEXT,
                ai_source TEXT,
                severity TEXT,
                recovery_status TEXT
            )
        """)
        columns = {row["name"] for row in connection.execute("PRAGMA table_info(incidents)").fetchall()}
        if "recovery_action" not in columns:
            connection.execute("ALTER TABLE incidents ADD COLUMN recovery_action TEXT")
        if "recovery_duration_seconds" not in columns:
            connection.execute("ALTER TABLE incidents ADD COLUMN recovery_duration_seconds REAL")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS website_targets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL UNIQUE,
                added_at TEXT NOT NULL
            )
        """)
        connection.execute("""
            CREATE TABLE IF NOT EXISTS website_incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                website_id INTEGER NOT NULL,
                url TEXT NOT NULL,
                detected_at TEXT NOT NULL,
                resolved_at TEXT,
                error TEXT NOT NULL,
                diagnosis TEXT,
                ai_source TEXT,
                status TEXT NOT NULL DEFAULT 'OPEN',
                incident_type TEXT DEFAULT 'AVAILABILITY'
            )
        """)
        website_columns = {
            row["name"] for row in
            connection.execute("PRAGMA table_info(website_incidents)").fetchall()
        }
        if "incident_type" not in website_columns:
            connection.execute(
                "ALTER TABLE website_incidents ADD COLUMN incident_type TEXT DEFAULT 'AVAILABILITY'"
            )

        total = connection.execute(
            "SELECT COUNT(*) AS total FROM incidents"
        ).fetchone()["total"]

    with state_lock:
        state["incident_count"] = total


def save_incident(error_text, diagnosis, source, severity, recovery,
                  recovery_action, recovery_duration_seconds):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with db_connect() as connection:
        connection.execute("""
            INSERT INTO incidents
            (timestamp, error, diagnosis, ai_source, severity, recovery_status,
             recovery_action, recovery_duration_seconds)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (timestamp, error_text, diagnosis, source, severity, recovery,
              recovery_action, recovery_duration_seconds))
        total = connection.execute(
            "SELECT COUNT(*) AS total FROM incidents"
        ).fetchone()["total"]

    with state_lock:
        state["incident_count"] = total


def get_incidents():
    with db_connect() as connection:
        rows = connection.execute("""
            SELECT * FROM incidents ORDER BY id DESC LIMIT 30
        """).fetchall()
    return [dict(row) for row in rows]


def get_analytics():
    """Calculate recovery metrics from the existing incident database."""
    with db_connect() as connection:
        row = connection.execute("""
            SELECT COUNT(*) AS total,
                   SUM(CASE WHEN recovery_status LIKE 'Successful%' THEN 1 ELSE 0 END) AS successful,
                   SUM(CASE WHEN recovery_status = 'Failed' THEN 1 ELSE 0 END) AS failed,
                   AVG(recovery_duration_seconds) AS average_duration
            FROM incidents
        """).fetchone()
        action_rows = connection.execute("""
            SELECT COALESCE(recovery_action, 'Not recorded') AS action, COUNT(*) AS count
            FROM incidents
            GROUP BY COALESCE(recovery_action, 'Not recorded')
            ORDER BY count DESC
        """).fetchall()
    total = int(row["total"] or 0)
    successful = int(row["successful"] or 0)
    failed = int(row["failed"] or 0)
    return {
        "total_incidents": total,
        "successful_recoveries": successful,
        "failed_recoveries": failed,
        "success_rate": round(successful * 100 / total, 1) if total else 0.0,
        "average_recovery_seconds": round(float(row["average_duration"]), 3)
            if row["average_duration"] is not None else None,
        "recovery_actions": [
            {"action": item["action"], "count": item["count"]}
            for item in action_rows
        ],
    }


# ==========================================================
# EXTERNAL WEBSITE MONITORING
# ==========================================================

website_state_lock = threading.RLock()
website_states = {}

def normalize_website_url(raw_url):
    url = (raw_url or "").strip()
    if not url:
        raise ValueError("Enter a website URL.")
    if not re.match(r"^https?://", url, re.IGNORECASE):
        url = "https://" + url
    from urllib.parse import urlparse
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("Enter a valid http:// or https:// website URL.")
    return url.rstrip("/")

def list_websites():
    with db_connect() as connection:
        rows = connection.execute("SELECT id, url, added_at FROM website_targets ORDER BY id DESC").fetchall()
    result = []
    with website_state_lock:
        for row in rows:
            item = dict(row)
            current = website_states.get(item["id"], {})
            item.update({"status": current.get("status", "PENDING"),
                         "http_status": current.get("http_status"),
                         "response_time_ms": current.get("response_time_ms"),
                         "last_checked": current.get("last_checked"),
                         "error": current.get("error")})
            result.append(item)
    return result

def add_website(url):
    normalized = normalize_website_url(url)
    with db_connect() as connection:
        connection.execute("INSERT OR IGNORE INTO website_targets(url, added_at) VALUES (?, ?)",
                           (normalized, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        row = connection.execute("SELECT id FROM website_targets WHERE url = ?", (normalized,)).fetchone()
    with website_state_lock:
        website_states.setdefault(row["id"], {"status": "PENDING"})
    add_log(f"External website added for monitoring: {normalized}")
    return normalized

def analyze_website_incident(url, error_text, http_status, response_time_ms):
    evidence = f"URL: {url}; observed error: {error_text}; HTTP status: {http_status}; response time ms: {response_time_ms}"
    if not API_KEY:
        return (f"Incident summary: External website check failed.\nProbable cause: {error_text}\nEvidence: {evidence}\nRecommended action: Check hosting, DNS, TLS certificate, server logs and network connectivity.\nSeverity: High", "Rule-based fallback")
    prompt = f"You are an AI on-call engineer. Analyse this external website monitoring incident.\n{evidence}\nGive incident summary, probable causes, evidence, safe recommended investigation steps, and severity. Distinguish facts from hypotheses. Do not claim to access or repair the website. Do not suggest unauthorized actions."
    try:
        client = genai.Client(api_key=API_KEY)
        response = client.models.generate_content(model=MODEL, contents=prompt)
        diagnosis = getattr(response, "text", None)
        if diagnosis and diagnosis.strip():
            return diagnosis.strip(), "Gemini AI"
    except Exception as exc:
        add_log(f"Gemini website analysis unavailable: {exc}")
    return (f"Incident summary: External website check failed.\nProbable cause: {error_text}\nEvidence: {evidence}\nRecommended action: Check hosting, DNS, TLS certificate and server logs.", "Rule-based fallback")

def record_website_failure(website_id, url, error_text, http_status, response_time_ms):
    diagnosis, source = analyze_website_incident(url, error_text, http_status, response_time_ms)
    with db_connect() as connection:
        open_row = connection.execute("SELECT id FROM website_incidents WHERE website_id = ? AND status = 'OPEN' ORDER BY id DESC LIMIT 1", (website_id,)).fetchone()
        if open_row:
            return
        connection.execute("""INSERT INTO website_incidents
            (website_id, url, detected_at, error, diagnosis, ai_source, status)
            VALUES (?, ?, ?, ?, ?, ?, 'OPEN')""",
            (website_id, url, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), error_text, diagnosis, source))
    add_log(f"EXTERNAL WEBSITE DOWN: {url} ({error_text}); analysed by {source}.")

def resolve_website_incident(website_id, url):
    with db_connect() as connection:
        cursor = connection.execute("""UPDATE website_incidents SET status = 'RESOLVED', resolved_at = ?
            WHERE website_id = ? AND status = 'OPEN'""",
            (datetime.now().strftime("%Y-%m-%d %H:%M:%S"), website_id))
        changed = cursor.rowcount
    if changed:
        add_log(f"EXTERNAL WEBSITE RECOVERED: {url}. Availability verified by HTTP check.")


def send_email_alert(subject, body):
    """Optional email alert. SMTP errors are logged and never stop monitoring."""
    if not all([SMTP_HOST, ALERT_FROM, ALERT_TO]):
        return False

    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = ALERT_FROM
    message["To"] = ALERT_TO
    message.set_content(body)

    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=8) as server:
            if SMTP_USE_TLS:
                server.starttls()
            if SMTP_USERNAME and SMTP_PASSWORD:
                server.login(SMTP_USERNAME, SMTP_PASSWORD)
            server.send_message(message)
        add_log(f"Email notification sent: {subject}")
        return True
    except Exception as exc:
        add_log(f"Email notification failed; monitoring continues: {exc}")
        return False


def record_performance_anomaly(website_id, url, response_ms, baseline_ms):
    evidence = (
        f"Performance degradation detected. Observed response time: {response_ms} ms. "
        f"Recent median baseline: {baseline_ms} ms. HTTP response was successful."
    )
    diagnosis, source = analyze_website_incident(url, evidence, 200, response_ms)
    recommendation = (
        "\\n\\nAI-ASSISTED RECOMMENDATION (advisory only): "
        "Review server load, application logs, database latency, hosting resource usage "
        "and recent deployments. Compare multiple checks before making changes."
    )
    diagnosis = diagnosis + recommendation

    with db_connect() as connection:
        existing = connection.execute(
            """SELECT id FROM website_incidents
               WHERE website_id = ? AND status = 'DEGRADED'
               ORDER BY id DESC LIMIT 1""",
            (website_id,)
        ).fetchone()
        if existing:
            return
        connection.execute(
            """INSERT INTO website_incidents
               (website_id, url, detected_at, error, diagnosis, ai_source, status, incident_type)
               VALUES (?, ?, ?, ?, ?, ?, 'DEGRADED', 'PERFORMANCE')""",
            (website_id, url, datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
             evidence, diagnosis, source)
        )

    add_log(f"WEBSITE PERFORMANCE ANOMALY: {url} ({response_ms} ms; baseline {baseline_ms} ms).")
    send_email_alert(
        f"[AI On-Call] Website performance degradation: {url}",
        f"{evidence}\\n\\n{diagnosis}"
    )


def resolve_performance_anomaly(website_id, url):
    with db_connect() as connection:
        cursor = connection.execute(
            """UPDATE website_incidents SET status = 'RESOLVED', resolved_at = ?
               WHERE website_id = ? AND status = 'DEGRADED'""",
            (datetime.now().strftime("%Y-%m-%d %H:%M:%S"), website_id)
        )
    if cursor.rowcount:
        add_log(f"WEBSITE PERFORMANCE NORMALIZED: {url}.")
        send_email_alert(
            f"[AI On-Call] Website performance recovered: {url}",
            f"Response time for {url} has returned below the performance-anomaly threshold."
        )


def update_performance_anomaly(website_id, url, response_ms):
    samples = website_response_history.setdefault(website_id, deque(maxlen=12))
    slow_streak = website_slow_streak.setdefault(website_id, 0)
    normal_streak = website_normal_streak.setdefault(website_id, 0)

    # Build a baseline from earlier successful checks only; never include the
    # current sample before comparing it. Avoid judging a site during warm-up.
    if len(samples) >= ANOMALY_MIN_SAMPLES:
        baseline_ms = round(float(median(samples)), 1)
        threshold_ms = max(
            baseline_ms * ANOMALY_MULTIPLIER,
            baseline_ms + ANOMALY_MIN_EXTRA_MS,
        )
        is_anomalous = response_ms >= threshold_ms

        if is_anomalous:
            slow_streak += 1
            normal_streak = 0
            if slow_streak >= ANOMALY_CONFIRMATIONS:
                record_performance_anomaly(website_id, url, response_ms, baseline_ms)
        else:
            normal_streak += 1
            slow_streak = 0
            if normal_streak >= RECOVERY_CONFIRMATIONS:
                resolve_performance_anomaly(website_id, url)

        website_slow_streak[website_id] = slow_streak
        website_normal_streak[website_id] = normal_streak
    else:
        website_slow_streak[website_id] = 0
        website_normal_streak[website_id] = 0

    samples.append(float(response_ms))


def check_external_website(website_id, url):
    started = time.perf_counter()
    try:
        response = requests.get(url, timeout=8, allow_redirects=True,
                                headers={"User-Agent": "AI-OnCall-Monitor/1.0"})
        elapsed = round((time.perf_counter() - started) * 1000, 1)
        ok = 200 <= response.status_code < 400
        error = None if ok else f"HTTP {response.status_code}"
        status = "UP" if ok else "DOWN"
        http_status = response.status_code
    except requests.RequestException as exc:
        elapsed = round((time.perf_counter() - started) * 1000, 1)
        error = str(exc)
        status = "DOWN"
        http_status = None
    with website_state_lock:
        previous = website_states.get(website_id, {}).get("status")
        website_states[website_id] = {"status": status, "http_status": http_status,
            "response_time_ms": elapsed, "last_checked": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "error": error}
    if status == "DOWN" and previous != "DOWN":
        record_website_failure(website_id, url, error, http_status, elapsed)
        send_email_alert(
            f"[AI On-Call] Website DOWN: {url}",
            f"Website: {url}\nStatus: DOWN\nHTTP status: {http_status}\n"
            f"Error: {error}\nResponse time: {elapsed} ms"
        )
    elif status == "UP" and previous == "DOWN":
        resolve_website_incident(website_id, url)
        send_email_alert(
            f"[AI On-Call] Website recovered: {url}",
            f"Website is responding successfully again.\nURL: {url}\n"
            f"HTTP status: {http_status}\nResponse time: {elapsed} ms"
        )
    if status == "UP":
        update_performance_anomaly(website_id, url, elapsed)

def monitor_websites():
    while True:
        try:
            with db_connect() as connection:
                rows = connection.execute("SELECT id, url FROM website_targets").fetchall()
            for row in rows:
                check_external_website(row["id"], row["url"])
        except Exception as exc:
            add_log(f"External website monitor error: {exc}")
        time.sleep(15)

def get_website_incidents():
    with db_connect() as connection:
        rows = connection.execute("SELECT * FROM website_incidents ORDER BY id DESC LIMIT 30").fetchall()
    return [dict(row) for row in rows]


# ==========================================================
# AGENT LOGGING
# ==========================================================

def add_log(message):
    with state_lock:
        state["logs"].insert(0, {
            "time": datetime.now().strftime("%H:%M:%S"),
            "message": str(message),
        })
        state["logs"] = state["logs"][:60]


# ==========================================================
# TARGET PROCESS MANAGEMENT
# ==========================================================

def process_is_running():
    global target_process
    with process_lock:
        return target_process is not None and target_process.poll() is None


def start_target_process():
    """Launch target_app.py as a child process managed by this agent."""
    global target_process

    if not TARGET_SCRIPT.exists():
        add_log(f"Cannot start target: {TARGET_SCRIPT.name} was not found.")
        with state_lock:
            state["process_status"] = "Missing target_app.py"
        return False

    with process_lock:
        if target_process is not None and target_process.poll() is None:
            with state_lock:
                state["process_status"] = "Running"
            return True

        try:
            creation_flags = 0
            popen_options = {}
            if os.name == "nt":
                creation_flags = subprocess.CREATE_NO_WINDOW
                popen_options["creationflags"] = creation_flags

            target_process = subprocess.Popen(
                [sys.executable, str(TARGET_SCRIPT)],
                cwd=str(BASE_DIR),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                **popen_options,
            )

            pid = target_process.pid
            with state_lock:
                state["process_status"] = f"Running (PID {pid})"
            add_log(f"Target application process started (PID {pid}).")
            return True

        except Exception as exc:
            with state_lock:
                state["process_status"] = "Start failed"
            add_log(f"Could not start target application: {exc}")
            return False


def stop_target_process():
    """Stop the managed target process; used for crash simulation and shutdown."""
    global target_process

    with process_lock:
        process = target_process
        if process is None or process.poll() is not None:
            with state_lock:
                state["process_status"] = "Stopped"
            return False

        try:
            process.terminate()
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)

            with state_lock:
                state["process_status"] = "Stopped"
            add_log("Managed target application process has stopped.")
            return True
        except Exception as exc:
            add_log(f"Could not stop target process: {exc}")
            return False


def wait_for_target_health(timeout=STARTUP_WAIT):
    deadline = time.time() + timeout
    last_error = "Target application did not become healthy."
    while time.time() < deadline:
        if not process_is_running():
            last_error = "Target application process exited during startup."
            break
        healthy, error = check_target_health()
        if healthy:
            return True, None
        if error:
            last_error = error
        time.sleep(0.5)
    return False, last_error


# ==========================================================
# HTTP HEALTH AND LOG CHECKS
# ==========================================================

def check_target_health():
    try:
        response = requests.get(HEALTH_URL, timeout=REQUEST_TIMEOUT)
        try:
            body = response.json()
        except ValueError:
            body = {}

        if response.status_code == 200 and body.get("status") == "UP":
            return True, None

        error = body.get("error") or f"Health endpoint returned HTTP {response.status_code}"
        return False, error

    except requests.RequestException as exc:
        return False, f"Cannot reach monitored application: {exc}"


def get_target_logs():
    try:
        response = requests.get(LOGS_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        entries = response.json()
        if isinstance(entries, list):
            return entries[:15]
        return [{"message": str(entries)}]
    except (requests.RequestException, ValueError) as exc:
        return [{"message": f"Target logs unavailable because the process is not responding: {exc}"}]


# ==========================================================
# AI ANALYSIS AND RULE-BASED FALLBACK
# ==========================================================

def fallback_analysis(error_text, logs):
    diagnosis = f"""1. INCIDENT SUMMARY
The monitored application failed its HTTP health check.

2. PROBABLE ROOT CAUSE
{error_text}

3. EVIDENCE
The agent checked {HEALTH_URL}.
Recent target application logs: {logs}

4. RECOMMENDED RECOVERY ACTION
Check whether the managed target process is running. Restart it if it has exited, then verify the HTTP health endpoint.

5. SEVERITY
Critical

Note: Gemini was unavailable. This is a local rule-based fallback analysis."""
    return diagnosis, "Rule-based fallback", "Critical"


def extract_severity(diagnosis):
    match = re.search(
        r"\bSEVERITY\s*[:\-]\s*(LOW|MEDIUM|HIGH|CRITICAL)\b",
        diagnosis or "",
        re.IGNORECASE,
    )
    return match.group(1).capitalize() if match else "Medium"


def analyze_with_ai(error_text, logs, process_running):
    if not API_KEY:
        add_log("GEMINI_API_KEY is not configured; using rule-based analysis.")
        return fallback_analysis(error_text, logs)

    prompt = f"""
You are an AI On-Call Engineer analyzing a monitored Flask service.

Health endpoint: {HEALTH_URL}
Observed error: {error_text}
Is the managed Python process running? {process_running}
Recent application logs: {logs}

Provide:
1. Incident Summary
2. Probable Root Cause
3. Evidence
4. Recommended Recovery Action
5. Severity: Low, Medium, High, or Critical

Distinguish observed facts from possible causes. Do not claim that you performed recovery.
End with one final line in this format: SEVERITY: High
Use exactly one of Low, Medium, High, Critical.
"""
    try:
        client = genai.Client(api_key=API_KEY)
        for attempt in range(1, 3):
            try:
                add_log(f"Gemini analysis attempt {attempt}/2.")
                response = client.models.generate_content(
                    model=MODEL,
                    contents=prompt,
                )
                diagnosis = getattr(response, "text", None)
                if not diagnosis or not diagnosis.strip():
                    raise RuntimeError("Gemini returned an empty response.")
                return diagnosis.strip(), "Gemini AI", extract_severity(diagnosis)
            except Exception as exc:
                if attempt == 1 and any(code in str(exc).upper() for code in (
                    "503", "429", "500", "502", "504", "UNAVAILABLE",
                    "RESOURCE_EXHAUSTED", "INTERNAL",
                )):
                    add_log("Temporary Gemini error; retrying.")
                    time.sleep(2)
                    continue
                raise
    except Exception as exc:
        add_log(f"Gemini analysis unavailable: {exc}")
        return fallback_analysis(error_text, logs)


# ==========================================================
# AUTOMATIC RECOVERY
# ==========================================================

def _execute_recovery_impl():
    """Run only predefined recovery operations; never execute AI-generated commands."""
    add_log("Starting automated recovery.")
    with state_lock:
        state["recovery_status"] = "Recovery in progress"

    if not process_is_running():
        add_log("Target process is not running. Restarting the Python process.")
        if not start_target_process():
            with state_lock:
                state["recovery_status"] = "Failed"
            return "Failed"
        healthy, error = wait_for_target_health()
        if healthy:
            add_log("Process restart verified: HTTP health endpoint is UP.")
            with state_lock:
                state["status"] = "UP"
                state["error"] = None
                state["recovery_status"] = "Successful - Process Restart"
            return "Successful - Process Restart"

        add_log(f"Process restarted but health verification failed: {error}")
        with state_lock:
            state["status"] = "DOWN"
            state["error"] = error
            state["recovery_status"] = "Failed"
        return "Failed"

    # If the process is alive but reports unhealthy, use its supported recovery API.
    add_log("Process is alive. Trying the application's recovery endpoint.")
    try:
        response = requests.post(RECOVER_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
    except requests.RequestException as exc:
        add_log(f"Recovery endpoint failed: {exc}. Restarting the process.")
        stop_target_process()
        if not start_target_process():
            with state_lock:
                state["recovery_status"] = "Failed"
            return "Failed"

    healthy, error = wait_for_target_health(timeout=6)
    if healthy:
        add_log("Recovery verification successful: HTTP health check is UP.")
        with state_lock:
            state["status"] = "UP"
            state["error"] = None
            state["recovery_status"] = "Successful"
        return "Successful"

    add_log(f"Health verification failed: {error}. Trying one process restart.")
    stop_target_process()
    if start_target_process():
        healthy, error = wait_for_target_health()
        if healthy:
            add_log("Second recovery attempt successful after process restart.")
            with state_lock:
                state["status"] = "UP"
                state["error"] = None
                state["recovery_status"] = "Successful - Process Restart"
            return "Successful - Process Restart"

    with state_lock:
        state["status"] = "DOWN"
        state["error"] = error
        state["recovery_status"] = "Failed"
    return "Failed"


def execute_recovery():
    """Choose a whitelisted recovery action from observed process and health state."""
    process_was_running = process_is_running()
    started_at = time.perf_counter()
    result = _execute_recovery_impl()
    duration = round(time.perf_counter() - started_at, 3)

    if not process_was_running:
        action = "Process restart"
    elif "Process Restart" in result:
        action = "Process restart fallback"
    else:
        action = "Application recovery endpoint"

    with state_lock:
        state["recovery_action"] = action
        state["recovery_duration_seconds"] = duration
    add_log(f"Adaptive recovery selected: {action}.")
    add_log(f"Recovery completed in {duration:.3f} seconds ({result}).")
    return result


# ==========================================================
# INCIDENT HANDLING AND MONITOR
# ==========================================================

def handle_incident(error_text):
    add_log("APPLICATION FAILURE DETECTED")
    with state_lock:
        state["ai_status"] = "Analyzing"
        state["diagnosis"] = "AI analysis in progress..."

    running = process_is_running()
    target_logs = get_target_logs()
    diagnosis, source, severity = analyze_with_ai(error_text, target_logs, running)

    with state_lock:
        state["diagnosis"] = diagnosis
        state["ai_status"] = source

    add_log(f"Incident analysis completed using {source}.")
    add_log(f"Incident severity classified as {severity}.")

    recovery = execute_recovery()
    with state_lock:
        recovery_action = state.get("recovery_action", "Unknown")
        recovery_duration = state.get("recovery_duration_seconds")
    try:
        save_incident(
            error_text, diagnosis, source, severity, recovery,
            recovery_action, recovery_duration
        )
        send_email_alert(
            f"[AI On-Call] Local application incident: {severity}",
            f"Observed error: {error_text}\nAI source: {source}\n"
            f"Diagnosis:\n{diagnosis}\nRecovery result: {recovery}"
        )
        if "Successful" not in str(recovery):
            send_email_alert(
                "[AI On-Call] Local application recovery FAILED",
                f"Observed error: {error_text}\\nRecovery result: {recovery}\\n"
                f"Diagnosis:\\n{diagnosis}"
            )
        add_log(f"Incident saved to SQLite. Recovery result: {recovery}")
    except sqlite3.Error as exc:
        add_log(f"Could not save incident history: {exc}")


def monitor_application():
    global incident_active

    while True:
        running = process_is_running()
        with state_lock:
            state["process_status"] = (
                f"Running (PID {target_process.pid})"
                if running and target_process is not None
                else "Stopped"
            )

        healthy, error_text = check_target_health()
        with state_lock:
            state["last_check"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            if healthy:
                state["status"] = "UP"
                state["error"] = None
            else:
                state["status"] = "DOWN"
                state["error"] = error_text

            should_handle = not healthy and not incident_active
            if should_handle:
                incident_active = True

        if should_handle:
            try:
                handle_incident(error_text)
            except Exception as exc:
                add_log(f"Incident handler error: {exc}")
                with state_lock:
                    state["recovery_status"] = "Error"
                    state["diagnosis"] = "Incident handling failed. Check agent logs."
            finally:
                with state_lock:
                    incident_active = False

        time.sleep(CHECK_INTERVAL)


def start_monitor():
    global monitor_started
    with monitor_lock:
        if monitor_started:
            return
        initialize_database()
        add_log("AI On-Call Engineer starting managed target application.")
        start_target_process()
        healthy, error = wait_for_target_health()
        if healthy:
            with state_lock:
                state["status"] = "UP"
                state["error"] = None
            add_log("Target application startup health check successful.")
        else:
            with state_lock:
                state["status"] = "DOWN"
                state["error"] = error
            add_log(f"Target application did not become healthy at startup: {error}")

        worker = threading.Thread(
            target=monitor_application,
            daemon=True,
            name="managed-http-monitor",
        )
        worker.start()
        website_worker = threading.Thread(target=monitor_websites, daemon=True, name="external-website-monitor")
        website_worker.start()
        monitor_started = True
        add_log(f"Local application monitoring started for {HEALTH_URL}")
        add_log("External website monitoring worker started (15-second interval).")


# ==========================================================
# DASHBOARD
# ==========================================================

HTML = """
<!DOCTYPE html>
<html>
<head>
<title>AI On-Call Engineer</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
body { margin:0; font-family:Arial,sans-serif; background:#101827; color:white; }
header { padding:22px; background:#182438; border-bottom:1px solid #34445d; }
h1 { margin:0; font-size:25px; }
.subtitle { color:#aab8cc; margin-top:8px; }
.container { max-width:1150px; margin:auto; padding:24px; }
.grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(210px,1fr)); gap:16px; }
.card { background:#1b2a40; border:1px solid #34445d; padding:20px; border-radius:12px; margin-bottom:18px; }
.card h3 { color:#aab8cc; margin-top:0; font-size:14px; }
.value { font-size:23px; font-weight:bold; margin-top:12px; overflow-wrap:anywhere; }
.green { color:#38d996; } .red { color:#ff6969; } .blue { color:#63a8ff; }
button { padding:12px 18px; border:0; border-radius:7px; cursor:pointer; font-weight:bold; margin:5px; }
button:disabled { opacity:.55; cursor:not-allowed; }
.failure { background:#e14e59; color:white; }
.recover { background:#269b70; color:white; }
.crash { background:#a66be0; color:white; }
pre { white-space:pre-wrap; word-wrap:break-word; color:#d3deec; line-height:1.5; }
.log { border-bottom:1px solid #34445d; padding:10px 0; color:#d3deec; }
.small { color:#91a2b9; font-size:12px; }
table { width:100%; border-collapse:collapse; font-size:13px; }
td,th { padding:11px; text-align:left; border-bottom:1px solid #34445d; }
.table-wrap { overflow-x:auto; }
</style>
</head>
<body>
<header>
<h1>AI On-Call Engineer</h1>
<div class="subtitle">Local Application + External Website Monitoring, AI Root Cause Analysis and Recovery Verification</div>
</header>
<div class="container">
<div class="grid">
<div class="card"><h3>MONITORED APPLICATION</h3><div class="value" id="status">Loading...</div></div>
<div class="card"><h3>TARGET PROCESS</h3><div class="value blue" id="process">Loading...</div></div>
<div class="card"><h3>AI ANALYSIS SOURCE</h3><div class="value blue" id="ai">Waiting</div></div>
<div class="card"><h3>RECOVERY STATUS</h3><div class="value" id="recovery">Not required</div></div>
<div class="card"><h3>TOTAL INCIDENTS</h3><div class="value" id="count">0</div></div>
</div>
<div class="grid">
<div class="card"><h3>SUCCESSFUL RECOVERIES</h3><div class="value green" id="successful">0</div></div>
<div class="card"><h3>FAILED RECOVERIES</h3><div class="value red" id="failed">0</div></div>
<div class="card"><h3>RECOVERY SUCCESS RATE</h3><div class="value" id="successRate">0%</div></div>
<div class="card"><h3>AVERAGE RECOVERY TIME</h3><div class="value blue" id="averageTime">Not available</div></div>
</div>
<div class="card">
<h2>Managed Monitored Service</h2>
<p id="target"></p>
<button class="failure" id="failureButton" onclick="simulateFailure()">Simulate Application Failure</button>
<button class="crash" id="crashButton" onclick="simulateCrash()">Simulate Actual Process Crash</button>
<button class="recover" onclick="manualRecover()">Manual Recovery</button>
<p class="small">The agent starts and manages target_app.py as a separate Python process, checks its HTTP health endpoint, and can restart it after a process crash.</p>
<p class="small" id="lastcheck"></p>
</div>
<div class="card"><h2>Latest Recovery Decision</h2>
<p>Selected action: <strong id="recoveryAction">None</strong></p>
<p>Recovery duration: <strong id="recoveryDuration">Not measured</strong></p>
</div>
<div class="card"><h2>AI Root Cause Analysis</h2><pre id="diagnosis">Waiting for incident...</pre></div>
<div class="card">
<h2>Intelligent Performance Monitoring</h2>
<p class="small">A website can be UP but still be unusually slow. The agent compares each successful check against recent response-time samples.</p>
<p>Detection rule: after 5 baseline samples, flag only after 3 consecutive checks exceed both 3× the recent median or the median + 1,500 ms; resolve after 3 consecutive normal checks.</p>
<p class="small">Gemini recommendations are advisory. Only predefined, authorized recovery actions can execute.</p>
</div>
<div class="card">
<h2>External Website Monitoring</h2>
<p class="small">Add public websites you are authorized to monitor. Checks run every 15 seconds.</p>
<form onsubmit="addWebsite(event)" style="display:flex;gap:10px;flex-wrap:wrap;margin:12px 0;">
  <input id="websiteUrl" type="url" placeholder="https://example.com" required
    style="flex:1;min-width:240px;padding:12px;border-radius:7px;border:1px solid #52647e;background:#101a2b;color:#fff;">
  <button type="submit" class="recover">Add Website</button>
</form>
<div class="table-wrap">
<table>
<thead><tr><th>Website</th><th>Status</th><th>HTTP</th><th>Response (ms)</th><th>Last checked</th><th>Error</th></tr></thead>
<tbody id="websites"><tr><td colspan="6">Loading websites...</td></tr></tbody>
</table>
</div>
</div>
<div class="card">
<h2>External Website Incident History</h2>
<div class="table-wrap">
<table>
<thead><tr><th>Website</th><th>Detected</th><th>Type</th><th>Status</th><th>AI Source</th><th>Diagnosis / AI recommendation</th></tr></thead>
<tbody id="websiteHistory"><tr><td colspan="6">No website incidents recorded.</td></tr></tbody>
</table>
</div>
</div>
<div class="card"><h2>Live Agent Logs</h2><div id="logs">Loading...</div></div>
<div class="card">
<h2>Incident History (SQLite)</h2>
<div class="table-wrap">
<table><thead><tr><th>Time</th><th>Error</th><th>AI Source</th><th>Severity</th><th>Recovery</th><th>Selected Action</th><th>Duration (s)</th></tr></thead>
<tbody id="history"></tbody></table>
</div>
</div>
</div>
<script>
function escapeHTML(value) {
 return String(value ?? "").replace(/[&<>"']/g, character => ({
  "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;"
 })[character]);
}
async function updateDashboard() {
 try {
  const response = await fetch("/api/state");
  const data = await response.json();
  const status = document.getElementById("status");
  status.innerText = data.status;
  status.className = "value " + (data.status === "UP" ? "green" : "red");
  document.getElementById("process").innerText = data.process_status;
  document.getElementById("ai").innerText = data.ai_status;
  document.getElementById("recovery").innerText = data.recovery_status;
  document.getElementById("recoveryAction").innerText = data.recovery_action || "None";
  document.getElementById("recoveryDuration").innerText =
   data.recovery_duration_seconds == null ? "Not measured" : data.recovery_duration_seconds + " seconds";
  document.getElementById("count").innerText = data.incident_count;
  document.getElementById("diagnosis").innerText = data.diagnosis;
  document.getElementById("target").innerText = "Monitoring: " + data.target_url;
  document.getElementById("lastcheck").innerText = "Last check: " + (data.last_check || "Waiting");
  document.getElementById("failureButton").disabled = data.status === "DOWN";
  document.getElementById("crashButton").disabled = data.status === "DOWN";
  document.getElementById("logs").innerHTML = data.logs.map(log =>
   `<div class="log"><span class="small">${escapeHTML(log.time)}</span> &nbsp; ${escapeHTML(log.message)}</div>`
  ).join("");
  const historyResponse = await fetch("/api/incidents");
  const incidents = await historyResponse.json();
  document.getElementById("history").innerHTML = incidents.map(item => `
   <tr><td>${escapeHTML(item.timestamp)}</td><td>${escapeHTML(item.error)}</td>
   <td>${escapeHTML(item.ai_source)}</td><td>${escapeHTML(item.severity)}</td>
   <td>${escapeHTML(item.recovery_status)}</td>
   <td>${escapeHTML(item.recovery_action || "Not recorded")}</td>
   <td>${item.recovery_duration_seconds == null ? "—" : escapeHTML(item.recovery_duration_seconds)}</td></tr>
  `).join("");

  const analyticsResponse = await fetch("/api/analytics");
  const analytics = await analyticsResponse.json();
  document.getElementById("successful").innerText = analytics.successful_recoveries;
  document.getElementById("failed").innerText = analytics.failed_recoveries;
  document.getElementById("successRate").innerText = analytics.success_rate + "%";
  document.getElementById("averageTime").innerText =
   analytics.average_recovery_seconds == null ? "Not available" : analytics.average_recovery_seconds + " s";
  const websitesResponse = await fetch("/api/websites");
  const websites = await websitesResponse.json();
  document.getElementById("websites").innerHTML = websites.length ? websites.map(site => `
   <tr><td>${escapeHTML(site.url)}</td><td class="${site.status === "UP" ? "green" : site.status === "DOWN" ? "red" : ""}">${escapeHTML(site.status)}</td>
   <td>${site.http_status ?? "—"}</td><td>${site.response_time_ms ?? "—"}</td><td>${escapeHTML(site.last_checked || "Waiting")}</td><td>${escapeHTML(site.error || "—")}</td></tr>
  `).join("") : '<tr><td colspan="6">No websites added yet.</td></tr>';
  const websiteHistoryResponse = await fetch("/api/website-incidents");
  const websiteIncidents = await websiteHistoryResponse.json();
  document.getElementById("websiteHistory").innerHTML = websiteIncidents.map(item => `
   <tr><td>${escapeHTML(item.url)}</td><td>${escapeHTML(item.detected_at)}</td><td>${escapeHTML(item.incident_type || "AVAILABILITY")}</td><td>${escapeHTML(item.status)}</td><td>${escapeHTML(item.ai_source)}</td><td>${escapeHTML(item.diagnosis)}</td></tr>
  `).join("");
 } catch (error) { console.error("Dashboard update failed:", error); }
}
async function addWebsite(event) {
 event.preventDefault();
 const url = document.getElementById("websiteUrl").value.trim();
 const response = await fetch("/api/websites", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({url})});
 const result = await response.json();
 if (!response.ok) { alert(result.message || "Could not add website."); return; }
 document.getElementById("websiteUrl").value = "";
 await updateDashboard();
}
async function simulateFailure() {
 const response = await fetch("/api/failure", {method:"POST"});
 const result = await response.json();
 if (!response.ok) alert(result.message || "Could not trigger failure.");
 await updateDashboard();
}
async function simulateCrash() {
 if (!confirm("Stop the managed target application process and test automatic restart?")) return;
 const response = await fetch("/api/crash", {method:"POST"});
 const result = await response.json();
 if (!response.ok) alert(result.message || "Could not simulate process crash.");
 await updateDashboard();
}
async function manualRecover() {
 const response = await fetch("/api/manual-recover", {method:"POST"});
 const result = await response.json();
 if (!response.ok) alert(result.message || "Manual recovery failed.");
 await updateDashboard();
}
updateDashboard();
setInterval(updateDashboard, 1500);
</script>
</body>
</html>
"""


# ==========================================================
# FLASK ROUTES
# ==========================================================

@app.route("/")
def dashboard():
    return render_template_string(HTML)


@app.route("/api/state")
def api_state():
    with state_lock:
        result = dict(state)
        result["logs"] = list(state["logs"])
    return jsonify(result)


@app.route("/api/incidents")
def api_incidents():
    return jsonify(get_incidents())


@app.route("/api/analytics")
def api_analytics():
    return jsonify(get_analytics())


@app.route("/api/websites", methods=["GET", "POST"])
def api_websites():
    if request.method == "POST":
        payload = request.get_json(silent=True) or {}
        try:
            url = add_website(payload.get("url", ""))
            return jsonify({"message": "Website added. First check will run shortly.", "url": url})
        except (ValueError, sqlite3.IntegrityError) as exc:
            return jsonify({"message": str(exc)}), 400
    return jsonify(list_websites())


@app.route("/api/website-incidents")
def api_website_incidents():
    return jsonify(get_website_incidents())


@app.route("/api/failure", methods=["POST"])
def api_failure():
    healthy, error = check_target_health()
    if not healthy:
        return jsonify({"message": "The monitored application is already DOWN.", "error": error}), 409
    try:
        response = requests.post(FAILURE_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
    except requests.RequestException as exc:
        return jsonify({"message": f"Could not trigger target failure: {exc}"}), 502
    add_log("Simulated application-level failure requested.")
    return jsonify({"message": "Application failure triggered.", "status": "DOWN"})


@app.route("/api/crash", methods=["POST"])
def api_crash():
    if not process_is_running():
        return jsonify({"message": "Target process is already stopped."}), 409
    stopped = stop_target_process()
    if not stopped:
        return jsonify({"message": "Could not stop the managed target process."}), 500
    add_log("PROCESS CRASH TEST: target process terminated intentionally.")
    return jsonify({"message": "Target process stopped. Automatic restart monitoring is active."})


@app.route("/api/manual-recover", methods=["POST"])
def api_manual_recover():
    recovery = execute_recovery()
    if recovery.startswith("Successful"):
        return jsonify({"message": "Target application recovered.", "status": "UP", "recovery": recovery})
    return jsonify({"message": "Recovery failed. Check the live agent logs.", "status": "DOWN"}), 502


# ==========================================================
# START
# ==========================================================

if __name__ == "__main__":
    start_monitor()
    print("\n" + "=" * 55)
    print("AI ON-CALL ENGINEER - LOCAL + WEBSITE MONITORING")
    print("=" * 55)
    print("Dashboard:", "http://127.0.0.1:5000")
    print("Managed target:", TARGET_SCRIPT)
    print("Health endpoint:", HEALTH_URL)
    print("Local monitor interval:", CHECK_INTERVAL, "seconds")
    print("External website monitor interval: 15 seconds")
    print("Gemini configured:", bool(API_KEY))
    print("Database:", DATABASE)
    print("=" * 55)
    try:
        app.run(
            host="127.0.0.1",
            port=5000,
            debug=False,
            use_reloader=False,
            threaded=True,
        )
    finally:
        # Keep the child process from being orphaned when the agent is stopped.
        stop_target_process()
