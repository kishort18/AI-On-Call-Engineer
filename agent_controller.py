
import time
import requests
from datetime import datetime

from ai_agent import analyze_incident
from recovery_engine import execute_recovery

TARGET_URL = "http://127.0.0.1:5001"
CHECK_INTERVAL = 5
MAX_AI_RETRIES = 3

incident_active = False


def check_application():
    try:
        response = requests.get(
            f"{TARGET_URL}/health",
            timeout=3
        )

        if response.status_code == 200:
            return "UP", response.json()

        return "DOWN", response.json()

    except requests.RequestException as error:
        return "DOWN", {"error": str(error)}


def collect_logs():
    try:
        response = requests.get(
            f"{TARGET_URL}/logs",
            timeout=3
        )
        return response.json()

    except requests.RequestException:
        return []


def is_temporary_ai_error(error):
    message = str(error).upper()

    temporary_errors = [
        "503",
        "UNAVAILABLE",
        "429",
        "RESOURCE_EXHAUSTED",
        "500",
        "502",
        "504",
        "INTERNAL"
    ]

    return any(code in message for code in temporary_errors)


def get_ai_diagnosis(incident):

    for attempt in range(1, MAX_AI_RETRIES + 1):

        print(
            f"\nGemini AI attempt {attempt}/{MAX_AI_RETRIES}"
        )

        try:
            return analyze_incident(incident)

        except Exception as error:

            print("Gemini error:", error)

            if not is_temporary_ai_error(error):
                print("Non-temporary error. Stopping retries.")
                return None

            if attempt < MAX_AI_RETRIES:

                wait_time = 2 ** attempt

                print(
                    f"Temporary error. Retrying in "
                    f"{wait_time} seconds..."
                )

                time.sleep(wait_time)

    print("\nGemini AI unavailable after all retries.")
    return None


def handle_failure(details):

    print("\n" + "=" * 60)
    print("APPLICATION FAILURE DETECTED")
    print("=" * 60)

    incident = {
        "application": "Demo Application",
        "status": "DOWN",
        "error": details.get(
            "error",
            "Application health check failed"
        ),
        "timestamp": datetime.now().isoformat(),
        "logs": collect_logs()
    }

    # Stage 1: AI diagnosis
    print("\n[1] Sending incident to Gemini AI...")

    diagnosis = get_ai_diagnosis(incident)

    if diagnosis is None:
        print("\nAI diagnosis unavailable.")
        print("Automatic recovery cancelled for safety.")
        return

    print("\nGEMINI AI DIAGNOSIS")
    print("-" * 60)
    print(diagnosis)

    # Stage 2: Controlled recovery
    print("\n[2] Applying predefined recovery policy...")

    result = execute_recovery(
        "restart_demo_application"
    )

    # Stage 3: Verification
    print("\n[3] RECOVERY VERIFICATION")
    print("-" * 60)

    if result.get("success"):
        print("SUCCESS: Application is UP.")
        print("Recovery details:", result)
    else:
        print("FAILED: Application recovery was unsuccessful.")
        print("Recovery details:", result)


def run_agent():

    global incident_active

    print("\n" + "=" * 60)
    print("AI ON-CALL ENGINEER - AUTONOMOUS AGENT")
    print("=" * 60)

    print("Target:", TARGET_URL)
    print("Monitoring interval:", CHECK_INTERVAL, "seconds")
    print("Maximum Gemini attempts:", MAX_AI_RETRIES)
    print("Press CTRL+C to stop.\n")

    while True:

        status, details = check_application()

        print(
            datetime.now().strftime("%H:%M:%S"),
            "| Application Status:",
            status
        )

        if status == "DOWN" and not incident_active:

            incident_active = True
            handle_failure(details)

        elif status == "UP" and incident_active:

            print("\nAPPLICATION IS HEALTHY AGAIN.")
            incident_active = False

        time.sleep(CHECK_INTERVAL)


if __name__ == "__main__":

    try:
        run_agent()

    except KeyboardInterrupt:
        print("\nAI On-Call Engineer stopped.")
