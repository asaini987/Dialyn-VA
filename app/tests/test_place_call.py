import subprocess
import time
import atexit
import requests
import sys

def start_server():
    proc = subprocess.Popen(
        ["uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", "8000"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    atexit.register(lambda: proc.terminate())
    
    # Wait until ready (poll /status)
    for _ in range(30):
        try:
            requests.get("http://127.0.0.1:8000/status", timeout=1)
            return proc
        except requests.exceptions.RequestException:
            time.sleep(0.5)
    raise RuntimeError("Server failed to start")


def test_place_call(to_number: str):
    # print("Starting server")
    # server = start_server()
    # print("Server Ready")

    print("Placing call...")

    try:
        response = requests.post(
            "http://localhost:80/api/calling/make-call",
            json={"to_number": to_number},
            timeout=10
        )
        response.raise_for_status()  # Raises for 4xx/5xx
        print("Call initiated successfully")
        # input("Call in progress. Press Enter when done to stop the server...") # to block while call in progress
    except requests.exceptions.ConnectionError:
        print("Could not connect. Is the server running?")
    except requests.exceptions.Timeout:
        print("Request timed out.")
    except requests.exceptions.HTTPError as e:
        print(f"HTTP error: {e.response.status_code} - {e.response.text}")
    except requests.exceptions.RequestException as e:
        print(f"Request failed: {e}")

    print("Call completed")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("USAGE: python -m app.tests.test_place_call [to_number]")
        sys.exit(1)
    
    to_number = sys.argv[1]

    try:
        test_place_call(to_number)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
        