# import asyncio
# import websockets
# import sounddevice as sd
# import numpy as np
# import base64
# import json

# """
# Test script to simulate Twilio-style audio streaming via WebSocket using your computer microphone.

# This script connects to a local WebSocket endpoint (e.g., FastAPI route mimicking Twilio <Stream>),
# captures real-time audio from your microphone, and sends it in base64-encoded 16-bit PCM format
# using 'start', 'media', and 'stop' events that follow Twilio's Media Streams protocol.

# Purpose:
# - Test the STT pipeline (WebSocket → server handler → Deepgram)
# - No Twilio setup required — uses local mic input
# - Transcribed text will be printed in the server process's terminal

# Usage:
# 1. Ensure your FastAPI server is running locally (see main.py).
# 2. Run this script from root folder to stream microphone audio to the `/api/streaming/call-audio-stt` 
#    WebSocket endpoint.

#    Command:
#    python -m app.tests.mic_stt_test
# """

# WEBSOCKET_URL = "ws://localhost:8000/api/calling/media-stream"

# SAMPLE_RATE = 16000
# CHANNELS = 1
# CHUNK_DURATION = 0.02  # 20 ms
# CHUNK_SIZE = int(SAMPLE_RATE * CHUNK_DURATION)

# async def stream_microphone():
#     """
#     Handles bidirectional audio streaming from a Twilio call over WebSocket.

#     This function listens for Twilio-style WebSocket events such as 'start',
#     'media', and 'stop'. Audio data in base64 format is decoded and streamed
#     to Deepgram for real-time transcription.

#     Args:
#         websocket (WebSocket): The FastAPI WebSocket connection from Twilio.

#     Raises:
#         WebSocketDisconnect: If the client disconnects unexpectedly.
#     """
#     loop = asyncio.get_running_loop()

#     async with websockets.connect(WEBSOCKET_URL) as ws:
#         print("Connected to WebSocket")

#         # Send Twilio-style "start" event
#         await ws.send(json.dumps({
#             "event": "start",
#             "streamSid": "TEST_STREAM"
#         }))

#         def callback(indata, frames, time, status):
#             if status:
#                 print(f"Status: {status}", flush=True)

#             # Convert to 16-bit PCM
#             audio_data = (indata * 32767).astype(np.int16).tobytes()
#             b64_audio = base64.b64encode(audio_data).decode("utf-8")

#             twilio_payload = {
#                 "event": "media",
#                 "media": {
#                     "payload": b64_audio
#                 }
#             }

#             # Schedule the send using the main loop
#             asyncio.run_coroutine_threadsafe(ws.send(json.dumps(twilio_payload)), loop)

#         with sd.InputStream(samplerate=SAMPLE_RATE,
#                             channels=CHANNELS,
#                             dtype='float32',
#                             blocksize=CHUNK_SIZE,
#                             callback=callback):
#             print("Recording... press Ctrl+C to stop.")
#             try:
#                 while True:
#                     await asyncio.sleep(1)
#             except KeyboardInterrupt:
#                 print("Stopping...")

#                 # Send Twilio-style "stop" event
#                 await ws.send(json.dumps({
#                     "event": "stop"
#                 }))
#                 await ws.close()

# if __name__ == "__main__":
#     asyncio.run(stream_microphone())

import asyncio
import websockets
import sounddevice as sd
import numpy as np
import base64
import json
import queue
import audioop

WEBSOCKET_URL = "ws://localhost:8000/api/calling/media-stream"

SAMPLE_RATE = 8000  # Changed to 8kHz for mulaw
CHANNELS = 1
CHUNK_DURATION = 0.02
CHUNK_SIZE = int(SAMPLE_RATE * CHUNK_DURATION)

async def stream_microphone():
    loop = asyncio.get_running_loop()
    
    # Queue for outgoing audio playback
    playback_queue = queue.Queue()

    async with websockets.connect(WEBSOCKET_URL) as ws:
        print("Connected to WebSocket")

        # Send start event
        await ws.send(json.dumps({
            "event": "start",
            "streamSid": "TEST_STREAM",
            "callSid": "TEST_CALL"
        }))

        # Microphone input callback
        def input_callback(indata, frames, time, status):
            if status:
                print(f"Input status: {status}", flush=True)

            # Convert to 16-bit PCM
            audio_data = (indata * 32767).astype(np.int16).tobytes()
            
            # Convert to mulaw (to match Twilio)
            mulaw_data = audioop.lin2ulaw(audio_data, 2)
            
            b64_audio = base64.b64encode(mulaw_data).decode("utf-8")

            twilio_payload = {
                "event": "media",
                "streamSid": "TEST_STREAM",
                "media": {
                    "payload": b64_audio
                }
            }
            asyncio.run_coroutine_threadsafe(ws.send(json.dumps(twilio_payload)), loop)

        # Speaker output callback
        def output_callback(outdata, frames, time, status):
            if status:
                print(f"Output status: {status}", flush=True)
            
            try:
                data = playback_queue.get_nowait()
                # Ensure correct shape
                if len(data) < frames:
                    padded = np.zeros(frames, dtype=np.float32)
                    padded[:len(data)] = data
                    outdata[:] = padded.reshape(-1, 1)
                else:
                    outdata[:] = data[:frames].reshape(-1, 1)
            except queue.Empty:
                outdata.fill(0)

        # Task to receive audio from server
        async def receive_audio():
            try:
                async for message in ws:
                    data = json.loads(message)
                    
                    if data.get("event") == "media":
                        # Decode base64 audio
                        audio_b64 = data["media"]["payload"]
                        mulaw_bytes = base64.b64decode(audio_b64)
                        
                        # Convert mulaw to linear PCM (16-bit)
                        pcm_bytes = audioop.ulaw2lin(mulaw_bytes, 2)
                        
                        # Convert to numpy array for playback
                        audio_array = np.frombuffer(pcm_bytes, dtype=np.int16).astype(np.float32) / 32767.0
                        
                        # Add to playback queue
                        playback_queue.put(audio_array)
                        print(f"Received {len(audio_array)} audio samples")
                        
            except websockets.exceptions.ConnectionClosed:
                print("Connection closed")

        # Start receiving audio
        receive_task = asyncio.create_task(receive_audio())

        # Start input and output streams at 8kHz
        with sd.InputStream(samplerate=SAMPLE_RATE,
                           channels=CHANNELS,
                           dtype='float32',
                           blocksize=CHUNK_SIZE,
                           callback=input_callback):
            with sd.OutputStream(samplerate=SAMPLE_RATE,
                                channels=CHANNELS,
                                dtype='float32',
                                blocksize=CHUNK_SIZE,
                                callback=output_callback):
                print("Recording and playing at 8kHz (mulaw)... press Ctrl+C to stop.")
                try:
                    await receive_task
                except KeyboardInterrupt:
                    print("\nStopping...")
                    await ws.send(json.dumps({"event": "stop"}))
                    receive_task.cancel()
                    await ws.close()

if __name__ == "__main__":
    asyncio.run(stream_microphone())
