import json
import os

DB_FILE = "appointments.json"

def db_init():
    if not os.path.exists(DB_FILE) or os.path.getsize(DB_FILE) == 0:
        with open(DB_FILE, "w") as f:
            json.dump([], f)

def db_book_appointment(patient_name: str, doctor_name: str, date: str, time: str) -> str:
    db_init()
    with open(DB_FILE, "r") as f:
        data = json.load(f)
    
    data.append({
        "patient_name": patient_name,
        "doctor_name": doctor_name,
        "date": date,
        "time": time
    })
    
    with open(DB_FILE, "w") as f:
        json.dump(data, f)
        
    return f"Success: Booked {doctor_name} on {date} at {time} for {patient_name}."

def db_check_appointment(patient_name: str) -> str:
    db_init()
    with open(DB_FILE, "r") as f:
        data = json.load(f)
    
    matches = [a for a in data if a["patient_name"].lower() == patient_name.lower()]
    
    if matches:
        return json.dumps(matches)
    return f"No appointments found for {patient_name}."

def db_get_all_appointments() -> list:
    db_init()
    with open(DB_FILE, "r") as f:
        return json.load(f)
