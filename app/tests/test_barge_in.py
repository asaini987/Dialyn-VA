"""
Offline unit tests for barge-in / interruption in CallOrchestrator.

These use fake Deepgram/LLM/ElevenLabs/Twilio components so they run with no
network, no API keys, and no ChromaDB. They assert the interruption contract:
  - speech onset (>= N words) while the AI is speaking interrupts it
  - short interims (< N words) do NOT interrupt (debounce)
  - interims while the AI is silent are a no-op
  - on interrupt: Twilio audio is cleared, the response epoch is bumped, the
    response task is cancelled, and no further audio is sent

Run: python -m app.tests.test_barge_in
"""

import asyncio
import base64

from app.services.call_orchestrator import CallOrchestrator
from app.models.stt import DeepgramConfig
from app.models.tts import ElevenLabsConfig


# --------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------

class FakeSender:
    def __init__(self):
        self.sent = []
        self.cleared = 0
        self.stream_sid = "TESTSID"

    def set_stream_sid(self, sid):
        self.stream_sid = sid

    async def send_audio(self, audio_bytes):
        self.sent.append(audio_bytes)

    async def clear_audio(self):
        self.cleared += 1

    def close(self):
        pass


class FakeReceiver:
    def __init__(self):
        self.stream_sid = "TESTSID"
        self.caller_phone = None

    def close(self):
        pass


class FakeLLM:
    """Yields a few text tokens instantly."""
    def __init__(self):
        self.made_booking = False

    async def stream_llm_response_messages(self, messages):
        for tok in ["Hello ", "there, ", "how ", "are ", "you ", "today?"]:
            yield tok


class FakeElevenLabs:
    """
    Drains the token stream, then yields paced base64 audio chunks so a test
    can interrupt mid-stream.
    """
    def __init__(self, num_chunks=8, chunk_delay=0.05):
        self.num_chunks = num_chunks
        self.chunk_delay = chunk_delay
        self.connected = 0

    async def connect(self):
        self.connected += 1

    async def stream_from_llm_tokens(self, token_stream):
        async for _ in token_stream:
            pass
        for i in range(self.num_chunks):
            yield base64.b64encode(f"chunk-{i}".encode()).decode()
            await asyncio.sleep(self.chunk_delay)

    async def close(self):
        pass


def make_orchestrator():
    dg = DeepgramConfig(api_key="x", ws_url="ws://localhost/none", keepalive_interval=3.0)
    el = ElevenLabsConfig(api_key="x", voice_id="v", model_id="m", output_format="ulaw_8000")
    orch = CallOrchestrator(
        websocket=object(),
        deepgram_config=dg,
        eleven_labs_config=el,
        llm_api_key="x",
    )
    # Swap in fakes
    orch.twilio_sender = FakeSender()
    orch.twilio_receiver = FakeReceiver()
    orch.llm_manager = FakeLLM()
    orch.eleven_labs_streamer = FakeElevenLabs()
    return orch


async def _wait_until(predicate, timeout=2.0, interval=0.01):
    elapsed = 0.0
    while elapsed < timeout:
        if predicate():
            return True
        await asyncio.sleep(interval)
        elapsed += interval
    return False


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------

async def test_interrupt_on_speech():
    orch = make_orchestrator()
    task = asyncio.create_task(orch.handle_transcript("tell me something"))

    started = await _wait_until(lambda: orch._ai_speaking and len(orch.twilio_sender.sent) >= 1)
    assert started, "AI never started speaking"
    epoch_before = orch._response_epoch
    sent_at_interrupt = len(orch.twilio_sender.sent)

    # Real barge-in: enough words to pass the 3-word debounce.
    await orch.handle_interim("wait stop I have a question")

    assert orch.twilio_sender.cleared == 1, "Twilio audio buffer was not cleared on interrupt"
    assert orch._ai_speaking is False, "AI still marked as speaking after interrupt"
    assert orch._response_epoch == epoch_before + 1, "Response epoch was not bumped"
    assert task.cancelled() or task.done(), "Response task was not cancelled"

    # No audio should be sent after the interrupt settles.
    await asyncio.sleep(0.2)
    assert len(orch.twilio_sender.sent) == sent_at_interrupt, "Audio kept streaming after interrupt"
    print("PASS test_interrupt_on_speech")


async def test_debounce_short_interim():
    orch = make_orchestrator()
    task = asyncio.create_task(orch.handle_transcript("tell me something"))
    started = await _wait_until(lambda: orch._ai_speaking and len(orch.twilio_sender.sent) >= 1)
    assert started, "AI never started speaking"

    # Below the 3-word threshold — should be ignored.
    await orch.handle_interim("uh")
    await orch.handle_interim("yeah okay")

    assert orch.twilio_sender.cleared == 0, "Short interim wrongly triggered an interrupt"
    assert orch._ai_speaking is True, "AI was interrupted by a short backchannel"

    # Clean up the still-running response.
    await orch._interrupt_current_response(reason="test cleanup")
    assert task.cancelled() or task.done()
    print("PASS test_debounce_short_interim")


async def test_no_interrupt_when_silent():
    orch = make_orchestrator()
    # AI is not speaking; a long interim must be a no-op.
    assert orch._ai_speaking is False
    await orch.handle_interim("this is a long sentence that should do nothing")
    assert orch.twilio_sender.cleared == 0
    assert orch._response_epoch == 0
    print("PASS test_no_interrupt_when_silent")


async def test_idempotent_interrupt():
    orch = make_orchestrator()
    task = asyncio.create_task(orch.handle_transcript("tell me something"))
    assert await _wait_until(lambda: orch._ai_speaking and len(orch.twilio_sender.sent) >= 1)

    await orch.handle_interim("please stop talking right now")
    # A second interrupt (e.g. another interim) must not clear again or re-bump.
    await orch.handle_interim("seriously stop talking right now")

    assert orch.twilio_sender.cleared == 1, "Interrupt was not idempotent (cleared twice)"
    assert orch._response_epoch == 1, "Epoch bumped more than once for a single interruption"
    assert task.cancelled() or task.done()
    print("PASS test_idempotent_interrupt")


async def _main():
    await test_interrupt_on_speech()
    await test_debounce_short_interim()
    await test_no_interrupt_when_silent()
    await test_idempotent_interrupt()
    print("\nAll barge-in tests passed.")


if __name__ == "__main__":
    asyncio.run(_main())
