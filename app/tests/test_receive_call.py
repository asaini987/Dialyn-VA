import subprocess
import time
import atexit
import requests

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

def test_receive_call():
    print("Starting server...")
    server = start_server()
    print("Server Ready!")
    
    print("Simulating incoming call webhook from Twilio...")
    try:
        # Simulate the payload Twilio sends when someone calls your Twilio number
        response = requests.post(
            "http://localhost:8000/api/calling/incoming-call",
            data={
                "CallSid": "CA1234567890abcdef1234567890abcdef",
                "From": "+15550001111",
                "To": "+14154495396",
                "Direction": "inbound"
            },
            timeout=5
        )
        response.raise_for_status()
        
        print("\nWebhook hit successfully! Checking response TwiML...")
        twiml = response.text
        print(f"Response:\n{twiml.strip()}\n")
        
        # Verify it has <Connect><Stream ...
        if "<Connect>" in twiml and "<Stream" in twiml:
            print("✅ Success: The endpoint returned proper TwiML to start the AI audio stream.")
        else:
            print("❌ Error: The endpoint did not return the expected TwiML <Connect><Stream> tags.")
            
    except requests.exceptions.RequestException as e:
        print(f"Request failed: {e}")
        
    print("\nTest complete. Shutting down server.")

if __name__ == "__main__":
    test_receive_call()
