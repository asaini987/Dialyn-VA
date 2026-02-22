import asyncio
import os
from dotenv import load_dotenv
from app.services.llm import LLMManager
from app.services.call_orchestrator import DEFAULT_SYSTEM_MESSAGE

load_dotenv()
llm = LLMManager(os.getenv('OPENAI_API_KEY'))

async def main():
    messages = [
        {"role": "system", "content": DEFAULT_SYSTEM_MESSAGE},
        {"role": "user", "content": "Hi, I want to book a cardiologist appointment. My name is John Smith and I want the 9:00 AM slot."},
    ]
    print("User: Hi, I want to book a cardiologist appointment. My name is John Smith and I want the 9:00 AM slot.")
    print("AI: ", end="")
    async for token in llm.stream_llm_response_messages(messages):
        print(token, end="", flush=True)
    print("\n\nChecking DB:")
    os.system("cat appointments.json")

if __name__ == "__main__":
    asyncio.run(main())
