import asyncio
import os
from dotenv import load_dotenv
from app.models.tts import ElevenLabsConfig
from app.services.eleven_labs_streamer import ElevenLabsStreamer
from typing import AsyncGenerator

load_dotenv()

async def dummy_llm() -> AsyncGenerator[str, None]:
    yield "Hello. "
    await asyncio.sleep(0.1)
    yield "This is a "
    await asyncio.sleep(0.1)
    yield "test of the multi context "
    await asyncio.sleep(0.1)
    yield "ElevenLabs streamer."

async def main():
    config = ElevenLabsConfig(
        api_key=os.getenv("ELEVEN_LABS_API_KEY"),
        voice_id=os.getenv("ELEVEN_LABS_VOICE_ID", "21m00Tcm4TlvDq8ikWAM"),
        model_id=os.getenv("ELEVEN_LABS_MODEL_ID", "eleven_monolingual_v1"),
        output_format="ulaw_8000"
    )
    streamer = ElevenLabsStreamer(config)
    
    print("Connecting streamer...")
    await streamer._connect()
    print("Streamer connected.")
    
    # Run turn 1
    print("Starting turn 1...")
    async for chunk in streamer.stream_from_llm_tokens(dummy_llm()):
        print(f"Turn 1 received audio chunk of size: {len(chunk)}")
        
    print("Turn 1 complete. Wait a bit...")
    await asyncio.sleep(2)
    
    # Run turn 2
    print("Starting turn 2...")
    async for chunk in streamer.stream_from_llm_tokens(dummy_llm()):
        print(f"Turn 2 received audio chunk of size: {len(chunk)}")
        
    print("Turn 2 complete. Closing streamer...")
    await streamer.close()

if __name__ == "__main__":
    asyncio.run(main())
