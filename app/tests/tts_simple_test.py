import asyncio
import base64
import audioop
import pyaudio
from dotenv import load_dotenv
import os
from app.services.eleven_labs_streamer import ElevenLabsStreamer
from app.models.tts import ElevenLabsConfig

async def test_eleven_labs():
    """Test ElevenLabs audio output directly"""
    
    load_dotenv()
    # Setup config
    config = ElevenLabsConfig(
        api_key=os.getenv("ELEVEN_LABS_API_KEY"),
        voice_id="pNInz6obpgDQGcFmaJgB",
        model_id="eleven_multilingual_v2",
        output_format="ulaw_8000"
    )
    
    # Setup PyAudio for playback
    p = pyaudio.PyAudio()
    stream = p.open(
        format=pyaudio.paInt16,
        channels=1,
        rate=8000,
        output=True
    )
    
    # Mock LLM token stream
    async def mock_llm_tokens():
        test_text = "Hello, this is a test of the ElevenLabs audio streaming system."
        for word in test_text.split():
            yield word + " "
            await asyncio.sleep(0.05)
    
    try:
        streamer = ElevenLabsStreamer(config)
        
        async for audio_chunk_b64 in streamer.stream_from_llm_tokens(mock_llm_tokens()):
            # Decode base64
            audio_mulaw = base64.b64decode(audio_chunk_b64)
            
            # Convert µ-law to PCM so PyAudio can play it
            audio_pcm = audioop.ulaw2lin(audio_mulaw, 2)
            
            # Play audio
            stream.write(audio_pcm)
            print(f"Played {len(audio_pcm)} bytes")
        
        await streamer.close()
        
    finally:
        stream.stop_stream()
        stream.close()
        p.terminate()

if __name__ == "__main__":
    asyncio.run(test_eleven_labs())
