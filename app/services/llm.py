# import os
# from openai import OpenAI
# from dotenv import load_dotenv
# import asyncio

# load_dotenv()
# client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))


# async def stream_llm_response(prompt: str):
#     """Asynchronous generator that yields GPT tokens using a sync stream in a thread."""
#     queue = asyncio.Queue()
#     main_loop = asyncio.get_running_loop()

#     def blocking_gpt_stream():
#         try:
#             response = client.chat.completions.create(
#                 model="gpt-3.5-turbo",
#                 messages=[
#                     {"role": "system", "content": "You are a helpful assistant."},
#                     {"role": "user", "content": prompt}
#                 ],
#                 stream=True
#             )
#             for chunk in response:
#                 if chunk.choices[0].delta.content:
#                     token = chunk.choices[0].delta.content
#                     # Use thread-safe way to put token in async queue
#                     asyncio.run_coroutine_threadsafe(
#                         queue.put(token), main_loop)

#             # Signal end of stream
#             asyncio.run_coroutine_threadsafe(queue.put(None), main_loop)

#         except Exception as e:
#             print("❌ GPT stream error:", e)
#             asyncio.run_coroutine_threadsafe(queue.put(None), main_loop)

#     # Launch blocking stream in a thread
#     await asyncio.to_thread(blocking_gpt_stream)

#     while True:
#         token = await queue.get()
#         if token is None:
#             break
#         yield token

import asyncio
import os
from openai import AsyncOpenAI
from dotenv import load_dotenv

load_dotenv()

client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY"))


async def stream_llm_response(prompt: str):
    """
    Asynchronously yields tokens from GPT-3.5-Turbo using the OpenAI >=1.0.0 API.
    Single-turn: no conversation history.
    """
    messages = [
        {"role": "system", "content": "You are a helpful assistant."},
        {"role": "user", "content": prompt},
    ]
    async for token in stream_llm_response_messages(messages):
        yield token


async def stream_llm_response_messages(messages: list[dict]):
    """
    Asynchronously yields tokens from GPT-3.5-Turbo given a full message list
    (system + conversation history). Use this for multi-turn conversations.
    """
    try:
        response = await client.chat.completions.create(
            model="gpt-3.5-turbo",
            messages=messages,
            stream=True,
        )

        async for chunk in response:
            token = chunk.choices[0].delta.content
            if token:
                yield token

    except Exception as e:
        print("❌ GPT streaming failed:", e)
        return
