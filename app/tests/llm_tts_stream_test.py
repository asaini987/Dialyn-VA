"""
Test Production Method: stream_from_llm_tokens()

Simulates LLM tokens streaming via SSE and tests the full pipeline.
This is what you'll actually use in production.

python -m llm_tts_stream_test
"""

import asyncio
import os
import sys
import base64
import subprocess
from dotenv import load_dotenv

from app.services.eleven_labs_streamer import ElevenLabsStreamer
from app.models.tts import ElevenLabsConfig


async def simulate_llm_tokens(text: str, delay_ms: int = 50):
    """
    Simulates OpenAI SSE token stream.
    
    In production, this would be:
        async for chunk in openai_response:
            yield chunk.choices[0].delta.content
    """
    words = text.split()
    for word in words:
        yield word + " "
        await asyncio.sleep(delay_ms / 1000.0)


async def test_production_streaming():
    """Test the actual production method"""
    
    print("=" * 60)
    print("PRODUCTION TEST: stream_from_llm_tokens()")
    print("=" * 60)
    print("\nSimulating LLM streaming tokens via SSE...")
    print("This is what your real code will do.\n")
    
    load_dotenv()
    
    config = ElevenLabsConfig(
        api_key=os.getenv("ELEVEN_LABS_API_KEY"),
        voice_id="21m00Tcm4TlvDq8ikWAM",
        model_id="eleven_flash_v2_5",
        output_format="ulaw_8000",
        concurrency_limit=4
    )
    
    streamer = ElevenLabsStreamer(config)
    
    # Simulated LLM response
    llm_response_text = "Hello! This is a test of the production streaming method. The LLM generates tokens one by one, and we immediately send them to ElevenLabs. The audio streams back in real-time, ready to send to Twilio."
    
    print(f"LLM will generate: \"{llm_response_text}\"\n")
    print("Streaming pipeline:")
    print("  LLM tokens → ElevenLabs → Audio chunks → (Ready for Twilio)\n")
    print("-" * 60)
    
    # Simulate LLM token stream
    llm_tokens = simulate_llm_tokens(llm_response_text, delay_ms=50)
    
    # Stream through the pipeline
    audio_chunks = []
    chunk_count = 0
    
    async for audio_chunk_b64 in streamer.stream_from_llm_tokens(llm_tokens):
        chunk_count += 1
        audio_chunks.append(audio_chunk_b64)
        
        # Decode to see audio size
        audio_bytes = base64.b64decode(audio_chunk_b64)
        
        print(f"Audio chunk {chunk_count}: {len(audio_chunk_b64)} chars base64 = {len(audio_bytes)} bytes audio")
        print(f"  → Would send to Twilio now (user hears this)")
    
    print("-" * 60)
    print(f"\nTotal audio chunks received: {chunk_count}")
    print(f"This is REAL-TIME STREAMING - audio arrives while LLM is still generating!\n")
    
    # Combine all chunks to play
    print("Combining chunks to play full audio...")
    all_audio_bytes = b"".join([base64.b64decode(chunk) for chunk in audio_chunks])
    
    # Save to file
    output_file = "production_test_output.raw"
    with open(output_file, "wb") as f:
        f.write(all_audio_bytes)
    
    print(f"Saved to {output_file}")
    print("\nPlaying audio...")
    
    try:
        subprocess.run(["afplay", output_file], check=True)
        print("Playback finished!")
    except Exception as e:
        print(f"Couldn't play: {e}")
        print(f"Play manually: afplay {output_file}")


async def test_with_sentence_breaks():
    """Test with natural sentence boundaries"""
    
    print("\n" + "=" * 60)
    print("TEST 2: Natural Sentence Boundaries")
    print("=" * 60)
    print("\nLLM generates sentences naturally...\n")
    
    load_dotenv()
    
    config = ElevenLabsConfig(
        api_key=os.getenv("ELEVEN_LABS_API_KEY"),
        voice_id="21m00Tcm4TlvDq8ikWAM",
        model_id="eleven_flash_v2_5",
        output_format="ulaw_8000",
        concurrency_limit=4
    )
    
    streamer = ElevenLabsStreamer(config)
    
    # Simulate LLM generating with sentence breaks
    async def llm_with_sentences():
        sentences = [
            "The weather today is sunny.",
            " Perfect for a walk outside.",
            " Don't forget your sunglasses!"
        ]
        for sentence in sentences:
            print(f"LLM generated: \"{sentence}\"")
            for word in sentence.split():
                yield word + " "
                await asyncio.sleep(0.03)
    
    print("-" * 60)
    
    audio_chunks = []
    chunk_count = 0
    
    async for audio_chunk_b64 in streamer.stream_from_llm_tokens(llm_with_sentences()):
        chunk_count += 1
        audio_chunks.append(audio_chunk_b64)
        audio_bytes = base64.b64decode(audio_chunk_b64)
        print(f"Audio chunk {chunk_count}: {len(audio_bytes)} bytes → Send to Twilio")
    
    print("-" * 60)
    print(f"\nReceived {chunk_count} audio chunks")
    
    # Play the result
    all_audio_bytes = b"".join([base64.b64decode(chunk) for chunk in audio_chunks])
    output_file = "sentence_test_output.raw"
    with open(output_file, "wb") as f:
        f.write(all_audio_bytes)
    
    print(f"Saved to {output_file}")
    print("Playing audio...")
    
    try:
        subprocess.run(["afplay", output_file], check=True)
        print("Playback finished!")
    except Exception as e:
        print(f"Play manually: afplay {output_file}")


async def main():
    print("\n" + "=" * 60)
    print("TESTING PRODUCTION METHOD")
    print("stream_from_llm_tokens()")
    print("=" * 60)
    print("\nThis is the method you'll use in production:")
    print("  LLM SSE tokens → ElevenLabs → Audio → Twilio\n")
    
    # Test 1: Basic streaming
    await test_production_streaming()
    
    await asyncio.sleep(1)
    
    # Test 2: Natural sentences
    await test_with_sentence_breaks()

if __name__ == "__main__":
    asyncio.run(main())
