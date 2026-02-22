import asyncio
import aiohttp
import os
from dotenv import load_dotenv
from app.models.stt import DeepgramConfig
from app.services.deepgram_streamer import DeepgramStreamer

load_dotenv()
config = DeepgramConfig(api_key=os.getenv('DEEPGRAM_API_KEY'), ws_url='wss://api.deepgram.com/v1/listen', keepalive_interval=3.0)

async def dummy_cb(x):
    print("Transcript:", x)

streamer = DeepgramStreamer(config, dummy_cb)

async def dummy_audio():
    yield b''
    await asyncio.sleep(2)

asyncio.run(streamer.stream_audio(dummy_audio()))
