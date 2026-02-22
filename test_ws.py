import asyncio
import websockets
import json
import os
from dotenv import load_dotenv

load_dotenv()
api_key = os.getenv("ELEVEN_LABS_API_KEY")
    # print(f"Key loaded: {bool(api_key)}")

async def test():
    uri = "wss://api.elevenlabs.io/v1/text-to-speech/21m00Tcm4TlvDq8ikWAM/multi-stream-input?model_id=eleven_monolingual_v1"
    async with websockets.connect(uri, additional_headers={"xi-api-key": api_key}) as ws:
        # What happens if we send standard init?
        msg = {
            "type": "InitialiseContext",
            "context_id": "ctx_123",
            "voice_settings": {"stability": 0.5, "similarity_boost": 0.8},
            "generation_config": {"chunk_length_schedule": [50]}
        }
        await ws.send(json.dumps(msg))
        
        # Then send some text
        text_msg = {
            "type": "SendTextMulti",
            "context_id": "ctx_123",
            "text": "Hello world!"
        }
        await ws.send(json.dumps(text_msg))
        
        # Then close context
        close_msg = {
            "type": "CloseContext",
            "context_id": "ctx_123"
        }
        await ws.send(json.dumps(close_msg))
        
        try:
            while True:
                res = await ws.recv()
                data = json.loads(res)
                if data.get("audio") is not None:
                    print(f"Received audio chunk of length {len(data['audio'])}")
                elif "isFinal" in data:
                    print(f"Received isFinal")
                    break
                else:
                    print("Received:", str(res)[:100])
        except Exception as e:
            print("Error recv:", e)

if __name__ == "__main__":
    asyncio.run(test())
