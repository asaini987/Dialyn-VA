import json
from openai import AsyncOpenAI
from app.services.db import db_book_appointment, db_check_appointment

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
    }
]

class LLMManager:
    def __init__(self, api_key: str):
        self._client = AsyncOpenAI(api_key=api_key)
    
    async def extract_booking(self, conversation_history: list[dict]):
        """
        Runs after the call ends to extract any booking made during the call.
        """
        extract_tool = {
            "type": "function",
            "function": {
                "name": "book_appointment",
                "description": "Book a new appointment for a patient based on the conversation.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "patient_name": {"type": "string"},
                        "doctor_name": {"type": "string"},
                        "date": {"type": "string", "description": "The date of the appointment in YYYY-MM-DD format, e.g. '2025-02-25'. Assume current year is 2025."},
                        "time": {"type": "string", "description": "The time of the appointment in 24-hour HH:MM format, e.g. '14:30'"}
                    },
                    "required": ["patient_name", "doctor_name", "date", "time"]
                }
            }
        }
        try:
            # We don't want to pass system prompts meant for the live agent, just the conversation
            messages = [{"role": msg["role"], "content": msg["content"]} for msg in conversation_history if msg["role"] in ("user", "assistant")]
            messages.append({
                "role": "system", 
                "content": "Extract the appointment booking details from the conversation. If no booking was finalized, do not call the tool."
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
                        db_book_appointment(args.get("patient_name"), args.get("doctor_name"), args.get("date"), args.get("time"))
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
                            res = db_check_appointment(args.get("patient_name"))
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
