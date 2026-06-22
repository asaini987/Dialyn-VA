# Architecture

Dialyn is a real-time conversational voice agent. It places (and receives) phone
calls, listens to the caller, and responds with a synthesized voice in near
real time. Everything is streamed end-to-end to keep latency low.

## High-level pipeline

```
                         ┌───────────────────────────────────────────┐
   Caller's phone        │              FastAPI server                │
        │                │                                            │
        │  PSTN          │   TwilioAudioReceiver ──► DeepgramStreamer │
        ▼                │          ▲                     │ (STT)     │
   ┌─────────┐  media    │          │                     ▼           │
   │ Twilio  │◄─────────►│   WebSocket (/media-stream)  transcript    │
   └─────────┘  stream   │          │                     │           │
        ▲                │          │                     ▼           │
        │                │   TwilioAudioSender ◄── ElevenLabsStreamer │
        │                │          (μ-law audio)   ▲  (TTS)          │
        │                │                          │                 │
        │                │                     LLMManager (OpenAI)    │
        └────────────────┴─────────────────────────────────────────-─┘
```

Audio is **μ-law 8 kHz** throughout (Twilio's phone-call format), so no
resampling/transcoding is needed between Twilio and ElevenLabs.

## Per-turn data flow

1. Twilio streams inbound caller audio over a WebSocket as base64 μ-law frames.
2. `TwilioAudioReceiver.audio_stream()` decodes frames and yields raw bytes.
3. `DeepgramStreamer` forwards bytes to Deepgram's streaming STT WebSocket and
   receives transcripts:
   - **interim** results → `on_interim` callback (drives barge-in, see below).
   - **final** results (`speech_final` / `UtteranceEnd`) → `on_transcript`.
4. `CallOrchestrator.handle_transcript()` builds the LLM message list
   (system prompt + memory context + recent history) and streams tokens from
   `LLMManager`.
5. Tokens are piped into `ElevenLabsStreamer.stream_from_llm_tokens()`, which
   chunks text and streams synthesized μ-law audio back.
6. `TwilioAudioSender.send_audio()` base64-encodes each audio chunk and sends it
   to Twilio, which plays it to the caller.

LLM tokens, TTS audio, and playback all happen concurrently — the caller starts
hearing the beginning of a response while the model is still generating the end.

## Components

| File | Responsibility |
|------|----------------|
| [`app/main.py`](../app/main.py) | App bootstrap: settings, logging, CORS, builds configs/services, mounts the router, concurrency semaphore. |
| [`app/routes/call_router.py`](../app/routes/call_router.py) | HTTP + WebSocket endpoints; capacity limiting; constructs a `CallOrchestrator` per call. |
| [`app/services/call_orchestrator.py`](../app/services/call_orchestrator.py) | The brain. Wires receiver→STT→LLM→TTS→sender, handles barge-in, conversation history, memory recall/store, post-call booking. |
| [`app/services/twilio_audio_receiver.py`](../app/services/twilio_audio_receiver.py) | Parses Twilio media-stream events; yields audio; extracts `stream_sid` + caller phone from the `start` event. |
| [`app/services/twilio_audio_sender.py`](../app/services/twilio_audio_sender.py) | Sends `media`, `mark`, and `clear` events to Twilio. |
| [`app/services/deepgram_streamer.py`](../app/services/deepgram_streamer.py) | Streaming STT client; interim + final transcript callbacks; keepalive. |
| [`app/services/eleven_labs_streamer.py`](../app/services/eleven_labs_streamer.py) | Streaming TTS client (multi-context WebSocket); token-chunking; pre-warm. |
| [`app/services/llm.py`](../app/services/llm.py) | OpenAI streaming + tool calls (`check_appointment`, `book_appointment`) + post-call booking extraction. |
| [`app/services/memory.py`](../app/services/memory.py) | Cross-call caller memory: ChromaDB vector store + JSON profiles. |
| [`app/services/db.py`](../app/services/db.py) | Appointment storage (flat JSON file) with dedupe. |
| [`app/services/twilio_caller.py`](../app/services/twilio_caller.py) | Initiates outbound calls + returns TwiML to connect the stream. |
| [`app/core/settings.py`](../app/core/settings.py) | Env-driven config (pydantic-settings); builds the Deepgram WS URL. |
| [`app/core/logging_config.py`](../app/core/logging_config.py) | Central logging setup; per-turn latency metrics format. |

## Call lifecycle

```
POST /api/calling/make-call            (outbound)         or   inbound call → POST /incoming-call
        │                                                            │
        ▼                                                            ▼
Twilio dials the number, returns TwiML <Connect><Stream> pointing at the WS URL
        │
        ▼
WebSocket /api/calling/media-stream opens
        │
        ├─ capacity check (semaphore, MAX_CONCURRENT_CALLS)
        ├─ CallOrchestrator.run():
        │     ├─ start Deepgram streaming task
        │     ├─ pre-warm ElevenLabs WS
        │     ├─ recall caller memory (by phone) → inject into system prompt
        │     └─ loop: transcript → LLM → TTS → caller   (with barge-in)
        │
        └─ on hangup / stop:
              ├─ post-call booking extraction (fallback if not booked live)
              └─ store call memory (summary + profile update)
```

## Barge-in (interruption)

Barge-in lets the caller cut the agent off mid-sentence. It is driven by
**interim** transcripts so it reacts to speech *onset*, not after the ~1s
endpointing delay.

- While the AI is speaking (`_ai_speaking == True`), each interim transcript
  hits `handle_interim()`.
- A **debounce** ignores anything under `_interrupt_min_words` (default 3) so a
  cough or "uh-huh" doesn't kill the response.
- On a real interruption, `_interrupt_current_response()`:
  1. bumps a monotonic `_response_epoch` so any in-flight audio chunks are dropped,
  2. sends Twilio a `clear` event to flush queued playback immediately,
  3. cancels the response task (which closes the ElevenLabs context via the
     generator's `finally`).
- Partial assistant text generated before the interruption is preserved in the
  conversation history so context stays coherent.

Covered by `app/tests/test_barge_in.py` (offline).

## Conversation history

The full per-call conversation is kept in `CallOrchestrator._conversation` and
used for end-of-call memory. Each turn, only the most recent
`_max_history_messages` (default 20) are sent to the LLM via
`_build_llm_messages()`, so prompt size/latency/cost don't grow with call
length. Covered by `app/tests/test_history_window.py`.

## Memory (cross-call)

`MemoryService` gives callers continuity across calls:

- **Recall** (call start): looks up a `CallerProfile` (JSON) by phone number and
  the top-K past call summaries (ChromaDB vector store), injects a context block
  into the system prompt.
- **Remember** (call end): LLM-summarizes the call, embeds the summary, stores it
  in ChromaDB, and updates the structured profile.

All blocking ChromaDB/file I/O is run via `asyncio.to_thread` so it never stalls
live call audio. The backends are intended to be swapped for pgvector + Postgres
(see [roadmap.md](./roadmap.md)).

## Latency design notes

- Streaming at every stage (STT, LLM, TTS, playback).
- Deepgram endpointing tuned low (`endpointing=300ms`) for snappy turn-taking.
- ElevenLabs WebSocket is **pre-warmed** at call start so the TLS/WS handshake is
  off the first-response critical path.
- The **first** TTS chunk is flushed early (on a clause break or ~3 words) to
  minimize time-to-first-audio; later chunks batch larger for prosody.
- Per-turn latency is logged as `turn_metrics ttft_ms=… ttfb_ms=… total_ms=…`
  (`ttft` = time to first LLM token, `ttfb` = time to first audio byte).
