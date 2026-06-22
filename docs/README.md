# Dialyn Voice Agent — Docs

Documentation for the Dialyn outbound/inbound voice AI agent. Written for both
humans and AI coding agents working in this repo.

## Contents

- **[architecture.md](./architecture.md)** — how the system is built: the
  real-time pipeline, every service/component, data flow, and the request
  lifecycle of a call.
- **[roadmap.md](./roadmap.md)** — where we are now, what works, known gaps, and
  the phased plan for what's next.
- **[frontend-integration.md](./frontend-integration.md)** — exactly what the
  `Dialyn-frontend` dashboard talks to today, what's live vs. mocked, and the
  API contract between the two repos.

## TL;DR for a new agent

- This is a **Python / FastAPI** app that runs a real-time voice agent over the
  phone: `Twilio ⇄ Deepgram (STT) → LLM (OpenAI) → ElevenLabs (TTS) ⇄ Twilio`.
- The orchestration entry point is
  [`app/services/call_orchestrator.py`](../app/services/call_orchestrator.py).
- Run it with `uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload` and a
  public tunnel (ngrok) so Twilio can reach the WebSocket. See the
  [root README](../README.md) for full setup.
- Offline tests (no network/keys/ChromaDB) live in `app/tests/test_barge_in.py`
  and `app/tests/test_history_window.py`. Run with
  `python -m app.tests.test_barge_in`.
- Persistence today is **flat files** (`appointments.json`, `caller_profiles.json`)
  plus **local ChromaDB** — slated to move to Supabase/Postgres + pgvector
  (see roadmap).
