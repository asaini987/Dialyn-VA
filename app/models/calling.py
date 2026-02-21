from pydantic import BaseModel

class CallRequest(BaseModel):
    to_number: str # The phone number the call should go to (E.164 format like +1...)
    from_name: str = None # Optional name/ID of caller (for logging or AI context)
    context: str = None # metadata to guide the AI (e.g., “insurance claim”, “appointment booking”)
