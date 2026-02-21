"""
Test that the LLM receives full conversation history and can answer questions
about earlier turns. Requires OPENAI_API_KEY (integration test).

Run: python -m app.tests.test_llm_conversation_history
"""

import asyncio
import os
from pathlib import Path

def _load_env():
    try:
        from dotenv import load_dotenv
        for path in [Path.cwd() / ".env", Path(__file__).resolve().parent.parent.parent / ".env"]:
            if path.exists():
                load_dotenv(path)
                break
    except ImportError:
        pass
    # Fallback: read .env manually if OPENAI_API_KEY still not set
    if not os.getenv("OPENAI_API_KEY"):
        for path in [Path.cwd() / ".env", Path(__file__).resolve().parent.parent.parent / ".env"]:
            if path.exists():
                for line in path.read_text().splitlines():
                    line = line.strip()
                    if line.startswith("OPENAI_API_KEY=") and not line.startswith("#"):
                        value = line.split("=", 1)[1].strip().strip("'\"")
                        os.environ["OPENAI_API_KEY"] = value
                        break
                break

_load_env()


async def test_llm_conversation_history():
    """Verify that stream_llm_response_messages uses conversation history."""
    if not os.getenv("OPENAI_API_KEY"):
        print("SKIP: OPENAI_API_KEY not set (integration test)")
        return

    from app.services.llm import stream_llm_response_messages

    # Build a short conversation: user states a fact, assistant replies, user asks about it
    messages = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": "My name is Alice and I need an appointment on Tuesday at 3 PM."},
        {"role": "assistant", "content": "I'll book that for you."},
        {"role": "user", "content": "What day and time did I ask for?"},
    ]

    # Consume the stream and concatenate the response
    response_parts = []
    async for token in stream_llm_response_messages(messages):
        response_parts.append(token)

    full_response = "".join(response_parts).strip().lower()

    # Assert the model used history: response should mention Tuesday and 3 (or 3pm)
    assert "tuesday" in full_response, f"Expected 'tuesday' in response (uses history), got: {full_response[:200]}..."
    assert "3" in full_response, f"Expected '3' (time) in response (uses history), got: {full_response[:200]}..."

    print("PASS: LLM correctly used conversation history to answer the question.")
    print(f"Response (excerpt): {full_response[:150]}...")


if __name__ == "__main__":
    asyncio.run(test_llm_conversation_history())
