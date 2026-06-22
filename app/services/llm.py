import asyncio
import json
from datetime import datetime
from openai import AsyncOpenAI
from app.services.db import db_book_appointment, db_check_appointment

# Shared schema for booking an appointment, used both as a live tool (so the
# agent can book mid-call) and for post-call extraction.
BOOK_APPOINTMENT_FUNCTION = {
    "name": "book_appointment",
    "description": "Book a new appointment for a patient. Only call this once the patient has confirmed their full name, the doctor, the date, and the time.",
    "parameters": {
        "type": "object",
        "properties": {
            "patient_name": {"type": "string", "description": "The first and last name of the patient."},
            "doctor_name": {"type": "string", "description": "The full name of the doctor."},
            "date": {"type": "string", "description": "The date of the appointment in YYYY-MM-DD format, e.g. '2026-02-25'."},
            "time": {"type": "string", "description": "The time of the appointment in 24-hour HH:MM format, e.g. '14:30'."},
        },
        "required": ["patient_name", "doctor_name", "date", "time"],
    },
}

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "check_appointment",
            "description": "Check existing appointments for a patient.",
            "parameters": {
                "type": "object",
                "properties": {
                    "patient_name": {"type": "string", "description": "The first and last name of the patient."}
                },
                "required": ["patient_name"]
            }
        }
    },
    {
        "type": "function",
        "function": BOOK_APPOINTMENT_FUNCTION,
    },
]

class LLMManager:
    def __init__(self, api_key: str):
        self._client = AsyncOpenAI(api_key=api_key)
        # Set True when the agent successfully books during the live call, so
        # the post-call extraction step can be skipped to avoid double-booking.
        self.made_booking = False
    
    async def extract_booking(self, conversation_history: list[dict]):
        """
        Runs after the call ends to extract any booking made during the call.

        Acts as a fallback for when the agent didn't book via the live tool. If
        a live booking already happened this call, we skip extraction entirely.
        """
        if self.made_booking:
            print("ℹ️  Skipping post-call extraction — already booked live during the call")
            return

        current_year = datetime.now().year
        extract_tool = {
            "type": "function",
            "function": {
                **BOOK_APPOINTMENT_FUNCTION,
                "description": "Book a new appointment for a patient based on the conversation.",
            },
        }
        try:
            # We don't want to pass system prompts meant for the live agent, just the conversation
            messages = [{"role": msg["role"], "content": msg["content"]} for msg in conversation_history if msg["role"] in ("user", "assistant")]
            messages.append({
                "role": "system",
                "content": (
                    "Extract the appointment booking details from the conversation. "
                    f"If a date is mentioned without a year, assume the current year is {current_year}. "
                    "If no booking was finalized, do not call the tool."
                ),
            })
            
            response = await self._client.chat.completions.create(
                model="gpt-3.5-turbo",
                messages=messages,
                tools=[extract_tool],
            )
            msg = response.choices[0].message
            if msg.tool_calls:
                for tc in msg.tool_calls:
                    if tc.function.name == "book_appointment":
                        args = json.loads(tc.function.arguments)
                        await asyncio.to_thread(
                            db_book_appointment,
                            args.get("patient_name"), args.get("doctor_name"), args.get("date"), args.get("time"),
                        )
                        print("✅ Post-call booking successful:", args)
        except Exception as e:
            print("❌ Post-call extraction failed:", e)

    async def stream_llm_response_messages(self, messages: list[dict]):
        """
        Asynchronously yields tokens from GPT-3.5-Turbo given a full message list.
        Executes local python functions if model selects a tool call.
        """
        try:
            response = await self._client.chat.completions.create(
                model="gpt-3.5-turbo",
                messages=messages,
                tools=TOOLS,
                stream=True,
            )

            tool_calls = []

            async for chunk in response:
                delta = chunk.choices[0].delta
                
                # Yield text tokens directly
                if delta.content:
                    yield delta.content
                
                # Accumulate tool calls being returned by the model
                if delta.tool_calls:
                    for tc in delta.tool_calls:
                        if len(tool_calls) <= tc.index:
                            tool_calls.append({"id": "", "name": "", "arguments": ""})
                        if tc.id:
                            tool_calls[tc.index]["id"] += tc.id
                        if tc.function.name:
                            tool_calls[tc.index]["name"] += tc.function.name
                        if tc.function.arguments:
                            tool_calls[tc.index]["arguments"] += tc.function.arguments

            # Execute tool queries and loop back for final answer
            if tool_calls:
                # Add the assistant's request to the messages array
                messages.append({
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": tc["id"],
                            "type": "function",
                            "function": {"name": tc["name"], "arguments": tc["arguments"]}
                        } for tc in tool_calls
                    ]
                })

                for tc in tool_calls:
                    try:
                        args = json.loads(tc["arguments"])
                        name = tc["name"]
                        if name == "check_appointment":
                            res = await asyncio.to_thread(db_check_appointment, args.get("patient_name"))
                        elif name == "book_appointment":
                            res = await asyncio.to_thread(
                                db_book_appointment,
                                args.get("patient_name"), args.get("doctor_name"), args.get("date"), args.get("time"),
                            )
                            self.made_booking = True
                        else:
                            res = "Unknown tool."
                    except Exception as e:
                        res = f"Error executing tool {tc['name']}: {e}"
                        
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tc["id"],
                        "name": tc["name"],
                        "content": str(res)
                    })
                
                # Recall the LLM recursively and stream its new output tokens
                async for token in self.stream_llm_response_messages(messages):
                    yield token

        except Exception as e:
            print("❌ GPT streaming failed:", e)
