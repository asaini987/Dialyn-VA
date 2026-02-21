import asyncio
from app.services.llm import stream_llm_response


async def test_llm():
    prompt = "What is the capital of France?"
    async for token in stream_llm_response(prompt):
        print("🧠", token, end="", flush=True)

if __name__ == "__main__":
    asyncio.run(test_llm())
