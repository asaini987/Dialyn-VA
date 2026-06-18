"""
Offline unit tests for the sliding-window conversation context.

Verifies that _build_llm_messages always includes the system prompt (and memory
context when present) and only sends the most recent N conversation messages,
so the live LLM prompt stays bounded as a call gets longer.

Run: python -m app.tests.test_history_window
"""

from app.services.call_orchestrator import CallOrchestrator
from app.models.stt import DeepgramConfig
from app.models.tts import ElevenLabsConfig


def make_orchestrator():
    dg = DeepgramConfig(api_key="x", ws_url="ws://localhost/none", keepalive_interval=3.0)
    el = ElevenLabsConfig(api_key="x", voice_id="v", model_id="m", output_format="ulaw_8000")
    return CallOrchestrator(
        websocket=object(),
        deepgram_config=dg,
        eleven_labs_config=el,
        llm_api_key="x",
    )


def test_window_trims_to_recent_messages():
    orch = make_orchestrator()
    orch._max_history_messages = 4
    # 10 alternating messages
    for i in range(5):
        orch._conversation.append({"role": "user", "content": f"u{i}"})
        orch._conversation.append({"role": "assistant", "content": f"a{i}"})

    messages = orch._build_llm_messages()

    assert messages[0]["role"] == "system", "First message must be the system prompt"
    # system + 4 most recent
    assert len(messages) == 5, f"Expected system + 4 messages, got {len(messages)}"
    contents = [m["content"] for m in messages[1:]]
    assert contents == ["u3", "a3", "u4", "a4"], f"Unexpected window contents: {contents}"
    print("PASS test_window_trims_to_recent_messages")


def test_window_keeps_full_history_intact():
    orch = make_orchestrator()
    orch._max_history_messages = 2
    for i in range(6):
        orch._conversation.append({"role": "user", "content": f"u{i}"})

    _ = orch._build_llm_messages()
    # The full conversation is preserved for end-of-call memory.
    assert len(orch._conversation) == 6, "Building messages must not mutate full history"
    print("PASS test_window_keeps_full_history_intact")


def test_memory_context_injected_into_system_prompt():
    orch = make_orchestrator()
    orch._memory_context = "KNOWN CALLER: Jane (prefers mornings)."
    orch._conversation.append({"role": "user", "content": "hi"})

    messages = orch._build_llm_messages()
    assert messages[0]["role"] == "system"
    assert "KNOWN CALLER" in messages[0]["content"], "Memory context not injected into system prompt"
    assert orch._system_prompt in messages[0]["content"], "Base system prompt missing"
    print("PASS test_memory_context_injected_into_system_prompt")


def test_short_history_not_padded():
    orch = make_orchestrator()
    orch._max_history_messages = 20
    orch._conversation.append({"role": "user", "content": "only one"})

    messages = orch._build_llm_messages()
    assert len(messages) == 2, "Short history should yield system + the single message"
    print("PASS test_short_history_not_padded")


def _main():
    test_window_trims_to_recent_messages()
    test_window_keeps_full_history_intact()
    test_memory_context_injected_into_system_prompt()
    test_short_history_not_padded()
    print("\nAll history-window tests passed.")


if __name__ == "__main__":
    _main()
