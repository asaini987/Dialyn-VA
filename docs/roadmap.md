# State & Roadmap

A snapshot of what works today, the known gaps, and the phased plan. Keep this
file current as things land.

_Last updated: 2026-06-18._

## Where we are

The core real-time voice loop works end-to-end: outbound/inbound calls, streaming
STT → LLM → TTS, cross-call memory, appointment booking, and a dashboard that
shows live bookings. Recent work focused on Phase 1 (performance) plus making the
agent book appointments live.

### What works now

- **Real-time call pipeline** — Twilio ⇄ Deepgram ⇄ OpenAI ⇄ ElevenLabs, fully
  streamed, μ-law 8 kHz throughout.
- **Outbound calls** — `POST /api/calling/make-call`.
- **Inbound calls** — `POST /api/calling/incoming-call` returns TwiML and passes
  the caller's number through as a custom parameter for memory lookup.
- **Barge-in / interruption** — interim-driven, with a 3-word debounce, epoch
  guard for stale audio, Twilio buffer clear, and task cancellation. Tested
  offline.
- **Live appointment booking** — the agent calls the `book_appointment` tool
  mid-call; writes to `appointments.json`, deduped. Post-call extraction is a
  fallback and is skipped if a live booking already happened.
- **Appointment lookup** — `check_appointment` tool.
- **Cross-call memory** — caller profiles (JSON) + semantic past-call summaries
  (ChromaDB), injected into the system prompt on recall.
- **Concurrency limiting** — semaphore caps simultaneous calls
  (`MAX_CONCURRENT_CALLS`).
- **Telemetry** — central logging + per-turn latency metrics
  (`turn_metrics ttft_ms/ttfb_ms/total_ms`).
- **Bounded prompt** — sliding-window conversation context (last ~20 messages).
- **Dashboard (frontend)** — live appointments feed; see
  [frontend-integration.md](./frontend-integration.md).

### Performance work already applied

- Deepgram endpointing 1500 → 300 ms; `utterance_end_ms` → 1000 ms;
  `nova-2-phonecall`; dropped unused diarization.
- ElevenLabs WebSocket pre-warm at call start.
- Early first-TTS-chunk flush.
- ChromaDB + profile JSON I/O moved off the event loop (`asyncio.to_thread`).

## Known gaps / tech debt

- **Persistence is flat files + local ChromaDB.** `db.py` does
  read-modify-write on a JSON file with no locking — not safe across concurrent
  writers, not horizontally scalable, and stores PHI (patient names) in
  plaintext. This is the biggest production blocker.
- **No call records.** Nothing about a call (transcript, outcome, duration,
  errors) is persisted, so the dashboard's call log + KPIs are still mock data.
- **`/make-call` is unauthenticated** and CORS is `*`. Anyone who can reach the
  server can trigger outbound calls.
- **Single LLM model + English-only prompt.** `gpt-3.5-turbo` for the live
  agent; no language detection/propagation for multilingual.
- **Booking targets a demo store.** `book_appointment` writes to a local JSON
  file to demonstrate capability; a real deployment points it at the customer's
  scheduling system (Calendar/Cal.com/EHR). The tool schema stays the same — only
  `db_book_appointment` swaps out.
- **No marks-based playback tracking** — we approximate "what the caller heard"
  on interrupt with partial text rather than Twilio `mark` acknowledgements.

## Roadmap

### Phase 1 — Performance (mostly done)
- [x] Re-enable + redesign barge-in (interim-driven, debounce, epoch guard).
- [x] Lower STT endpointing / tune Deepgram.
- [x] Pre-warm TTS, early first-chunk flush.
- [x] Move blocking memory I/O off the event loop.
- [x] Sliding-window conversation context.
- [x] Per-turn latency telemetry.
- [ ] (Skipped for now) Groq/Llama swap — no Groq credits.
- [ ] Live-call tuning pass (endpointing + debounce thresholds) once testable.

### Phase 2 — Operations dashboard & database
- [ ] **Supabase/Postgres + pgvector** behind a repository interface; replace
  `db.py` JSON + ChromaDB. Use an async driver; transactional, concurrency-safe
  writes. Alembic migrations + backfill of existing JSON/Chroma data.
- [ ] **Persist call records** (transcript, outcome, duration, latencies, errors)
  and expose an endpoint — prerequisite for de-mocking the dashboard call log.
- [ ] **Frontend**: replace `MOCK_CALLS` with live call records; keep the live
  appointments feed.
- [ ] **Auth** (Supabase Auth preferred) to gate the dashboard; lock down
  `/make-call` and tighten CORS.

### Phase 3 — Multilingual
- [ ] Detect caller language at call start; propagate to Deepgram
  (`language=multi`/detect), the LLM system prompt, and ElevenLabs
  `language_code`.
- [ ] Localize the scheduling prompt block.

### Later / nice-to-have
- [ ] Marks-based playback tracking for precise interrupt accounting.
- [ ] Supabase Realtime instead of dashboard polling.
- [ ] Structured/JSON logs + OpenTelemetry traces (call → turn → stt/llm/tts).

## Tests

Offline, no network/keys/ChromaDB required:

```bash
python -m app.tests.test_barge_in
python -m app.tests.test_history_window
```

Integration tests under `app/tests/` (e.g. `test_place_call.py`,
`test_llm_conversation_history.py`) require real API keys / a phone.
