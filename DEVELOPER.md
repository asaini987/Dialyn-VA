# Dialyn — Developer Guide

This guide is for engineers joining the project. It explains the full system architecture, how every piece works, how to run it locally, and how to extend it.

---

## Table of Contents

1. [What is Dialyn?](#1-what-is-dialyn)
2. [System Architecture](#2-system-architecture)
3. [Repo Structure](#3-repo-structure)
4. [Local Setup](#4-local-setup)
5. [The Live Call Pipeline — Step by Step](#5-the-live-call-pipeline--step-by-step)
6. [Service Deep Dives](#6-service-deep-dives)
7. [API Reference](#7-api-reference)
8. [The AI Persona & Prompt](#8-the-ai-persona--prompt)
9. [Data Layer](#9-data-layer)
10. [Configuration Reference](#10-configuration-reference)
11. [Testing](#11-testing)
12. [Known Limitations & TODOs](#12-known-limitations--todos)

---

## 1. What is Dialyn?

Dialyn is a **real-time AI voice agent** built for healthcare appointment scheduling. It handles the full telephone call loop autonomously:

1. A patient calls a phone number (or gets an outbound call)
2. They speak naturally with an AI receptionist
3. The AI books their appointment verbally
4. The booking is automatically extracted and persisted after the call ends

There are two repos:
- **`Dialyn-VA`** (this repo) — Python/FastAPI backend, all call logic
- **`Dialyn-frontend`** — Next.js marketing site and ops dashboard

---

## 2. System Architecture

### High-Level

```
                        ┌──────────────────────────────────────────┐
                        │              Dialyn-VA (FastAPI)          │
                        │                                           │
Phone ◄──── Twilio ────►│  TwilioAudioReceiver                      │
                        │        │                                  │
                        │        ▼                                  │
                        │  DeepgramStreamer ──WSS──► Deepgram API   │
                        │        │ (on transcript)                  │
                        │        ▼                                  │
                        │  LLMManager ──HTTPS──► OpenAI GPT-3.5    │
                        │        │ (streaming tokens)               │
                        │        ▼                                  │
                        │  ElevenLabsStreamer ──WSS──► ElevenLabs   │
                        │        │ (streaming audio)                │
                        │        ▼                                  │
                        │  TwilioAudioSender ────────────────────── │
                        │                                           │
                        └──────────────────────────────────────────┘
                                            ▲
                                            │  REST (2 endpoints)
                                            │
                              Dialyn-frontend (Next.js)
```

### Key Design Principles

**Everything is streamed end-to-end.** LLM tokens are piped directly to ElevenLabs as they arrive. ElevenLabs audio chunks are sent to Twilio as they arrive. This means the caller starts hearing the AI response before the LLM has even finished generating it — minimizing perceived latency.

**One `CallOrchestrator` per call.** When Twilio opens a WebSocket, the router creates a fresh `CallOrchestrator` instance. It owns all the per-call state (conversation history, stream_sid, tasks). This keeps calls fully isolated.

**Post-call extraction, not inline booking.** The AI never writes to the database during the call — it only confirms verbally. After the WebSocket closes, a second LLM pass reads the transcript and extracts structured booking data. This decouples real-time latency from DB writes.

**Concurrent call limiting via `asyncio.Semaphore`.** `MAX_CONCURRENT_CALLS` (default 4) is enforced before any call processing begins. Callers beyond capacity are rejected immediately.

---

## 3. Repo Structure

```
Dialyn-VA/
├── app/
│   ├── main.py                     # FastAPI app entry point + lifespan setup
│   ├── core/
│   │   └── settings.py             # All config loaded from .env via pydantic-settings
│   ├── models/
│   │   ├── calling.py              # CallRequest (Pydantic model for POST /make-call)
│   │   ├── stt.py                  # DeepgramConfig dataclass
│   │   └── tts.py                  # ElevenLabsConfig dataclass + TextToSpeechReq
│   ├── routes/
│   │   └── call_router.py          # All HTTP + WebSocket route definitions
│   ├── services/
│   │   ├── call_orchestrator.py    # ★ Core: wires all services together per call
│   │   ├── deepgram_streamer.py    # STT: streams audio to Deepgram, fires transcript callback
│   │   ├── eleven_labs_streamer.py # TTS: streams LLM tokens → ElevenLabs → audio chunks
│   │   ├── llm.py                  # OpenAI: streaming completions + tool calling
│   │   ├── twilio_audio_receiver.py# Parses Twilio WS events, yields raw audio bytes
│   │   ├── twilio_audio_sender.py  # Sends base64 audio back to Twilio WS
│   │   ├── twilio_caller.py        # Initiates outbound calls via Twilio REST
│   │   └── db.py                   # Flat-file JSON database helpers
│   ├── tests/
│   │   ├── test_place_call.py      # End-to-end outbound call test
│   │   ├── test_receive_call.py    # Inbound call test
│   │   ├── test_llm.py             # LLM tool calling test
│   │   ├── mic_stt_test.py         # Use local microphone as Twilio substitute
│   │   └── llm_tts_stream_test.py  # LLM → ElevenLabs streaming benchmark
│   └── utils/
│       └── prompt.txt              # System prompt defining the Dialyn AI persona
├── appointments.json               # Flat-file database (auto-created on first run)
├── requirements.txt                # Pinned Python dependencies
├── .env                            # Secrets (never commit this)
└── README.md                       # Quick-start guide
```

The single most important file to understand is `app/services/call_orchestrator.py`. Everything else supports it.

---

## 4. Local Setup

### Prerequisites

- Python 3.11+
- A Twilio account (phone number + Account SID + Auth Token)
- API keys for: Deepgram, OpenAI, ElevenLabs
- [ngrok](https://ngrok.com/) for tunneling (Twilio must reach your local server)

### Steps

**1. Clone and install**
```bash
cd Dialyn-VA
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**2. Create `.env`**
```env
# Twilio
TWILIO_ACCOUNT_SID=ACxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
TWILIO_AUTH_TOKEN=your_auth_token
TWILIO_PHONE_NUMBER=+14154495396

# The public WebSocket URL that Twilio will stream audio to.
# During local dev, this is your ngrok URL.
CALL_AUDIO_STT_WS_URL=wss://your-ngrok-subdomain.ngrok.io/api/calling/media-stream

# OpenAI
OPENAI_API_KEY=sk-proj-...

# Deepgram
DEEPGRAM_API_KEY=...
DEEPGRAM_STT_BASE_WS_URL=wss://api.deepgram.com/v1/listen
DEEPGRAM_KEEPALIVE_INTERVAL=3.0

# ElevenLabs
ELEVEN_LABS_API_KEY=sk_...
ELEVEN_LABS_VOICE_ID=MF3mGyEYCl7XYWbV9V6O
ELEVEN_LABS_MODEL_ID=eleven_flash_v2_5
ELEVEN_LABS_OUTPUT_FORMAT=ulaw_8000

# Capacity
MAX_CONCURRENT_CALLS=4
```

**3. Start ngrok**
```bash
ngrok http 8000
```
Copy the `wss://` URL it gives you and paste it into `CALL_AUDIO_STT_WS_URL` in `.env`. This URL also needs to be set as the webhook URL in your Twilio phone number settings for inbound calls.

**4. Start the server**
```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

**5. Place a test call**
```bash
# Option A: test script (starts server + call + waits)
python -m app.tests.test_place_call +15551234567

# Option B: curl
curl -X POST http://localhost:8000/api/calling/make-call \
  -H "Content-Type: application/json" \
  -d '{"to_number": "+15551234567"}'
```

Answer your phone and talk to Dialyn.

---

## 5. The Live Call Pipeline — Step by Step

Here is exactly what happens from the moment a call connects to when audio plays back to the caller.

### Step 0: Call Initiation

**Outbound:** `POST /api/calling/make-call` is called with a phone number. `TwilioCaller.start_outbound_call()` hits the Twilio REST API and creates a call with inline TwiML. The TwiML instructs Twilio to open a `<Stream>` to `CALL_AUDIO_STT_WS_URL`.

**Inbound:** The caller dials the Twilio number. Twilio hits `POST /api/calling/incoming-call`. The route returns TwiML pointing the stream at the same WebSocket URL.

Either way, within seconds Twilio opens a WebSocket to `/api/calling/media-stream`.

### Step 1: WebSocket Accepted → Orchestrator Created

`handle_media_stream()` in `call_router.py` accepts the WebSocket, checks the concurrency semaphore, and calls `_handle_call()`, which creates a `CallOrchestrator` and calls `.run()` on it.

```python
# call_router.py
orchestrator = CallOrchestrator(
    websocket=websocket,
    deepgram_config=deepgram_config,
    eleven_labs_config=elevenlabs_config,
    llm_api_key=llm_api_key
)
await orchestrator.run()
```

### Step 2: Audio Flows from Twilio → Deepgram

`orchestrator.run()` immediately starts streaming:

```python
# call_orchestrator.py
call_task = asyncio.create_task(
    self.deepgram_streamer.stream_audio(self.twilio_receiver.audio_stream())
)
```

`TwilioAudioReceiver.audio_stream()` is an async generator. It reads Twilio WebSocket messages and yields raw mulaw audio bytes (decoded from base64) for every `media` event. It also extracts `stream_sid` from the `start` event.

`DeepgramStreamer.stream_audio()` opens a persistent WebSocket to Deepgram and runs two concurrent tasks:
- `_send_audio()`: forwards every audio byte from the Twilio stream to Deepgram
- `_receive_transcripts()`: listens for Deepgram transcript events

A keepalive task sends `{"type": "KeepAlive"}` to Deepgram every 3 seconds to prevent connection timeout.

### Step 3: Deepgram Fires the Transcript Callback

Deepgram sends two types of events:

- **`Results`** with `speech_final=True`: The user has finished a complete utterance. Deepgram is confident this is a sentence boundary.
- **`UtteranceEnd`**: Fallback — fired after 1500ms of silence if `speech_final` was never seen.

On either trigger, the assembled transcript is passed to `orchestrator.handle_transcript()` via `asyncio.create_task()`.

### Step 4: LLM Generates a Response (Streaming)

`handle_transcript()` appends the user's message to `self._conversation`, then builds a full message list (system prompt + conversation history) and calls `LLMManager.stream_llm_response_messages()`.

This is an async generator that streams tokens from GPT-3.5-Turbo. If the model decides to call a tool (e.g., `check_appointment`), it:
1. Accumulates the tool call arguments from the stream
2. Executes the tool locally (queries `appointments.json`)
3. Appends the result to messages and **recursively calls itself** to get the final spoken response

### Step 5: Tokens Flow to ElevenLabs (Streaming)

The LLM token stream is fed directly into `ElevenLabsStreamer.stream_from_llm_tokens()`. This method:

1. Creates a new `context_id` (UUID hex) for this response
2. Buffers tokens until a sentence boundary (`.`, `!`, `?`) or every 10 words, then sends to ElevenLabs via `SendTextMulti`
3. A background `_receive_loop` task listens on the ElevenLabs WebSocket and puts incoming audio chunks into a per-context `asyncio.Queue`
4. Audio chunks are yielded from the queue as they arrive

The ElevenLabs connection is **persistent across turns** (one connection per call, multiple contexts). This avoids reconnection latency on every exchange.

### Step 6: Audio Plays Back to the Caller

Each base64 audio chunk yielded by `ElevenLabsStreamer` is decoded and sent to Twilio via `TwilioAudioSender.send_audio()`:

```python
# call_orchestrator.py
async for audio_chunk_b64 in self.eleven_labs_streamer.stream_from_llm_tokens(...):
    audio_bytes = base64.b64decode(audio_chunk_b64)
    await self.twilio_sender.send_audio(audio_bytes)
```

`TwilioAudioSender` re-encodes the bytes as base64 and sends `{"event": "media", "media": {"payload": "..."}}` to Twilio. Twilio plays it back over the phone.

### Step 7: Post-Call Booking Extraction

When the Twilio WebSocket closes (caller hangs up), `orchestrator.run()` exits and `_cleanup()` is called. If there is a conversation history, `LLMManager.extract_booking()` runs:

1. Sends the full transcript to GPT-3.5-Turbo (non-streaming) with a `book_appointment` tool
2. If the model fires the tool, `db_book_appointment()` writes the structured record to `appointments.json`
3. The record becomes visible on the frontend dashboard immediately via the polling endpoint

`asyncio.shield()` is used so this post-call task completes even if the WebSocket task is already cleaned up.

---

## 6. Service Deep Dives

### `CallOrchestrator` (`services/call_orchestrator.py`)

The central coordinator. One instance per live call. Key state:
- `_conversation: list[dict]` — full user/assistant turn history for this call
- `_response_lock: asyncio.Lock` — prevents concurrent LLM responses if two transcripts fire close together
- `_current_response_task` — reference to the active response task (used for future interrupt support)
- `_system_prompt` — loaded once from `app/utils/prompt.txt`

**Interrupt handling is implemented but disabled.** The commented-out block in `handle_transcript()` would cancel the current response task and clear Twilio's audio buffer if the user speaks while the AI is mid-sentence. To enable it, uncomment the block and test for edge cases.

---

### `DeepgramStreamer` (`services/deepgram_streamer.py`)

Manages a single persistent WebSocket to Deepgram per call. The Deepgram URL (built in `settings.py`) includes these query params:
- `encoding=mulaw&sample_rate=8000` — matches Twilio's audio format exactly
- `punctuate=true` — adds sentence punctuation
- `diarize=true` — speaker identification (useful for future multi-party calls)
- `interim_results=true` — enables streaming interim transcripts (shown in logs but not acted on)
- `utterance_end_ms=1500` — fires `UtteranceEnd` after 1.5s of silence

The two-trigger approach (`speech_final` + `UtteranceEnd` fallback) is important: `speech_final` is faster and more accurate, but `UtteranceEnd` catches edge cases where the model doesn't set it.

---

### `ElevenLabsStreamer` (`services/eleven_labs_streamer.py`)

Uses the ElevenLabs **multi-stream-input** WebSocket API, which supports multiple simultaneous "contexts" over a single connection. Each AI response turn gets its own `context_id`.

The `chunk_length_schedule: [50, 90, 120, 250]` in `_get_generation_config()` controls the latency/quality tradeoff. Lower numbers = faster first audio chunk, slightly more robotic. You can tune this.

The `_receive_loop` runs as a background asyncio task for the duration of the call. It reads all incoming WebSocket messages and routes audio chunks to the correct context queue by matching `contextId`.

A 10-second timeout on the audio queue prevents the call from hanging if ElevenLabs drops the connection mid-response.

---

### `LLMManager` (`services/llm.py`)

Two methods:

**`stream_llm_response_messages(messages)`** — Live call path. Streams GPT-3.5-Turbo with tool calling enabled. The only live tool is `check_appointment`. Tool calls are accumulated across stream chunks (OpenAI sends them in fragments), then executed, then the LLM is called again recursively to get the final spoken answer.

**`extract_booking(conversation_history)`** — Post-call path. Non-streaming. Only the `book_appointment` tool is available. The system message explicitly says "if no booking was finalized, do not call the tool" to avoid phantom bookings.

**To add a new live tool:**
1. Add the tool definition to the `TOOLS` list in `llm.py`
2. Add a handler branch in the `if name == "check_appointment"` block
3. Implement the underlying function (in `db.py` or a new service file)

---

### `TwilioAudioReceiver` (`services/twilio_audio_receiver.py`)

Parses the Twilio WebSocket message protocol:
- `start` — call metadata, contains `stream_sid` (stored for use by sender)
- `media` — base64-encoded mulaw audio payload (yielded as bytes)
- `mark` — acknowledgment events (used for interrupt flow)
- `stop` — call ended, generator exits

---

### `TwilioAudioSender` (`services/twilio_audio_sender.py`)

Wraps outgoing Twilio WebSocket messages. Key methods:
- `send_audio(bytes)` — encodes audio as base64, sends `media` event
- `send_mark(label)` — sends a named mark; Twilio fires a `mark` event back when the audio before the mark has finished playing (useful for interrupt detection)
- `clear_audio()` — sends a `clear` event to flush Twilio's audio queue mid-playback (currently unused)

---

### `db.py` (`services/db.py`)

A thin wrapper around `appointments.json`. Three operations: init (create file if missing), book (append record), check (name lookup), get all (return full list).

**Important:** This is not concurrent-write safe. Two calls ending at the exact same millisecond could corrupt the file. Replace with a real database before production.

---

## 7. API Reference

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Health check |
| `GET` | `/status` | Active calls, max capacity, available slots |
| `GET` | `/api/calling/appointments` | All booked appointments (polled by frontend) |
| `POST` | `/api/calling/make-call` | Initiate outbound call. Body: `{"to_number": "+1..."}` |
| `POST` | `/api/calling/incoming-call` | Twilio webhook for inbound calls. Returns TwiML. |
| `WebSocket` | `/api/calling/media-stream` | Twilio bidirectional audio stream (internal) |

---

## 8. The AI Persona & Prompt

The system prompt lives at `app/utils/prompt.txt`. It defines:

- **Persona**: "Dialyn" — calm, direct, optimized for spoken voice (no markdown, no bullet points, short sentences)
- **Doctors and schedules**: 3 hardcoded doctors with fixed time slots
- **Booking flow**: Ask for name + date → verbally confirm → say goodbye with a specific phrase
- **Appointment lookup**: Use `check_appointment` tool, relay the result

**The goodbye phrase is important.** The prompt ends with: *"Please let me know if you need any other help, or feel free to hang up the call. Goodbye!"* This is intentional — it signals to the caller that the conversation is complete. The post-call extraction fires when they actually hang up.

**To change the clinic setup** (doctors, slots, specialties): edit `prompt.txt`. No code changes needed.

**To change the voice**: update `ELEVEN_LABS_VOICE_ID` in `.env`. Browse voices at [elevenlabs.io/voice-library](https://elevenlabs.io/voice-library).

---

## 9. Data Layer

### Current: Flat-file JSON

`appointments.json` stores an array of records:
```json
[
  {
    "patient_name": "Jane Smith",
    "doctor_name": "Dr. Aisha Patel",
    "date": "2025-03-15",
    "time": "14:15"
  }
]
```

All reads and writes go through `app/services/db.py`. To swap in a real database, only that file needs to change.

### Migrating to a Real Database

The `db.py` interface has three functions (`db_book_appointment`, `db_check_appointment`, `db_get_all_appointments`). Replace their implementations with your ORM/client of choice. The rest of the codebase does not need to change.

Recommended: [Supabase](https://supabase.com/) (hosted Postgres, free tier, Python client available as `supabase-py`).

---

## 10. Configuration Reference

All config is loaded via `app/core/settings.py` using `pydantic-settings`. Every value maps to a `.env` variable.

| Variable | Required | Default | Description |
|---|---|---|---|
| `TWILIO_ACCOUNT_SID` | ✅ | — | Twilio account identifier |
| `TWILIO_AUTH_TOKEN` | ✅ | — | Twilio auth token |
| `TWILIO_PHONE_NUMBER` | ✅ | — | Your Twilio phone number in E.164 format |
| `CALL_AUDIO_STT_WS_URL` | ✅ | — | Public WebSocket URL for Twilio to stream audio to. Use ngrok locally. |
| `OPENAI_API_KEY` | ✅ | — | OpenAI API key |
| `DEEPGRAM_API_KEY` | ✅ | — | Deepgram API key |
| `DEEPGRAM_STT_BASE_WS_URL` | ✅ | — | `wss://api.deepgram.com/v1/listen` |
| `DEEPGRAM_KEEPALIVE_INTERVAL` | ❌ | `3.0` | Seconds between keepalive pings to Deepgram |
| `ELEVEN_LABS_API_KEY` | ✅ | — | ElevenLabs API key |
| `ELEVEN_LABS_VOICE_ID` | ✅ | — | ElevenLabs voice ID |
| `ELEVEN_LABS_MODEL_ID` | ✅ | — | e.g. `eleven_flash_v2_5` |
| `ELEVEN_LABS_OUTPUT_FORMAT` | ✅ | — | Must be `ulaw_8000` for Twilio compatibility |
| `MAX_CONCURRENT_CALLS` | ❌ | `4` | Maximum simultaneous active calls |

---

## 11. Testing

### End-to-end call test
```bash
python -m app.tests.test_place_call +15551234567
```
This starts the server, places an outbound call, and keeps the process alive until you press Enter. Answer your phone and interact with Dialyn.

### Test without a phone (local mic simulation)
```bash
python -m app.tests.mic_stt_test
```
Streams your microphone audio directly to Deepgram. Good for testing STT without using Twilio minutes.

### LLM tool calling test
```bash
python -m app.tests.test_llm
```
Runs a scripted conversation through the LLM locally and verifies tool calls fire correctly.

### LLM → ElevenLabs streaming benchmark
```bash
python -m app.tests.llm_tts_stream_test
```
Measures time-to-first-audio-chunk across the LLM + TTS pipeline. Useful for tuning `chunk_length_schedule`.

---

## 12. Known Limitations & TODOs

| Area | Issue | Fix |
|---|---|---|
| **Database** | `appointments.json` is not concurrent-write safe and resets if the process crashes | Migrate to Postgres via Supabase |
| **Interrupt handling** | Code exists in `call_orchestrator.py` but is commented out | Uncomment, test edge cases around very fast speakers |
| **LLM model** | GPT-3.5-Turbo has lower tool-calling reliability than GPT-4o | Upgrade to `gpt-4o-mini` or `gpt-4o` when budget allows |
| **Deployment** | Requires ngrok for local dev; no production deployment config | Deploy to Railway (supports WebSocket + long-lived async); set permanent `CALL_AUDIO_STT_WS_URL` |
| **Call logging** | No structured log of completed calls | Add a `calls` table/collection, write a record in `_cleanup()` |
| **Multi-clinic** | Doctors and schedules are hardcoded in `prompt.txt` | Move to a config file or DB table; make the prompt a template |
| **Inbound calls** | Implemented on the `IncomingCalls` branch, not yet merged to main | Merge branch, test, update Twilio webhook URL |
| **CORS** | `allow_origins=["*"]` in `main.py` | Restrict to frontend domain in production |
