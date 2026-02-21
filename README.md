# Dialyn Voice Agent

A real-time voice AI agent that places outbound phone calls. Uses Twilio for telephony, Deepgram for speech-to-text, OpenAI for the LLM, and ElevenLabs for text-to-speech.

## Architecture

```
Phone call ↔ Twilio ↔ Server
                         ├── Deepgram (STT)
                         ├── LLM (OpenAI)
                         └── ElevenLabs (TTS)
```

**Flow:**
1. Outbound call initiated via API → Twilio connects the call
2. Twilio streams call audio to the server over WebSocket
3. Deepgram transcribes user speech in real time
4. On utterance end, transcript → LLM → ElevenLabs → audio back to Twilio
5. User hears the AI response through the phone

## Prerequisites

- Python 3.11+
- [Twilio](https://www.twilio.com/) account (phone number, Account SID, Auth Token)
- [Deepgram](https://deepgram.com/) API key
- [ElevenLabs](https://elevenlabs.io/) API key
- [OpenAI](https://platform.openai.com/) API key
- Public URL for WebSocket (e.g. [ngrok](https://ngrok.com/)) so Twilio can reach your server

## Setup

1. **Clone and install dependencies**

   ```bash
   cd Dialyn-VA
   pip install -r requirements.txt
   ```

2. **Configure environment**

   Create a `.env` file in the project root:

   ```env
   # Twilio
   TWILIO_ACCOUNT_SID=your_account_sid
   TWILIO_AUTH_TOKEN=your_auth_token
   TWILIO_PHONE_NUMBER=+15551234567

   # Deepgram
   DEEPGRAM_API_KEY=your_deepgram_key
   DEEPGRAM_STT_BASE_WS_URL=wss://api.deepgram.com/v1/listen
   DEEPGRAM_KEEPALIVE_INTERVAL=3.0

   # ElevenLabs
   ELEVEN_LABS_API_KEY=your_elevenlabs_key
   ELEVEN_LABS_VOICE_ID=21m00Tcm4TlvDq8ikWAM
   ELEVEN_LABS_MODEL_ID=eleven_flash_v2_5
   ELEVEN_LABS_OUTPUT_FORMAT=ulaw_8000

   # OpenAI (for LLM)
   OPENAI_API_KEY=your_openai_key

   # Server
   CALL_AUDIO_STT_WS_URL=wss://your-ngrok-url.ngrok.io/api/calling/media-stream
   MAX_CONCURRENT_CALLS=5
   ```

   **Important:** `CALL_AUDIO_STT_WS_URL` must be publicly reachable. For local development, run ngrok and point it at your server (e.g. `ngrok http 8000`), then use the ngrok WebSocket URL.

## Running the Server

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

Endpoints:
- `GET /` — Health check
- `GET /status` — Active calls and capacity
- `POST /api/calling/make-call` — Initiate outbound call (body: `{"to_number": "+15551234567"}`)
- `WebSocket /api/calling/media-stream` — Twilio media stream (used internally)

## Placing a Test Call

**Option 1: Test script (starts server, places call, keeps running during call)**

```bash
python -m app.tests.test_place_call +15551234567
```

The script starts the server, POSTs to `/make-call`, and blocks until you press Enter. Answer the phone and talk.

**Option 2: Manual**

1. Start the server (see above)
2. Ensure ngrok is running and `CALL_AUDIO_STT_WS_URL` points to it
3. POST to place a call:

   ```bash
   curl -X POST http://localhost:8000/api/calling/make-call \
     -H "Content-Type: application/json" \
     -d '{"to_number": "+15551234567"}'
   ```

4. Answer the call on your phone

## Project Structure

```
app/
├── main.py              # FastAPI app entry point
├── core/
│   └── settings.py      # Configuration from .env
├── models/              # Pydantic models
├── routes/
│   └── call_router.py   # /make-call, /media-stream
├── services/
│   ├── call_orchestrator.py   # Orchestrates full call pipeline
│   ├── deepgram_streamer.py   # STT via Deepgram WebSocket
│   ├── eleven_labs_streamer.py # TTS via ElevenLabs WebSocket
│   ├── llm.py                 # OpenAI token streaming
│   ├── twilio_audio_receiver.py
│   ├── twilio_audio_sender.py
│   └── twilio_caller.py       # Outbound call initiation
└── tests/
    ├── test_place_call.py     # Outbound call test
    ├── mic_stt_test.py        # Simulate Twilio with mic (local)
    └── llm_tts_stream_test.py # LLM → ElevenLabs streaming test
```

## License

MIT
