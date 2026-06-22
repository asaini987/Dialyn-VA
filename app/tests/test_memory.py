"""
Test: Persistent Caller Memory

Verifies that the MemoryService can:
1. Store a call interaction (remember)
2. Recall a caller's context on a subsequent call (recall)
3. Extract caller name and generate summaries
4. Return empty context for unknown callers

Usage:
    source testenv/bin/activate
    python -m app.tests.test_memory
"""

import asyncio
import os
import shutil
from app.services.memory import MemoryService

# Use a test-specific directory to avoid polluting real data
TEST_CHROMA_DIR = "./test_chroma_data"
TEST_PROFILES_FILE = "caller_profiles.json"


async def run_tests():
    # Get API key from environment
    api_key = os.getenv("OPENAI_API_KEY")
    if not api_key:
        # Try loading from .env
        try:
            from dotenv import load_dotenv
            load_dotenv()
            api_key = os.getenv("OPENAI_API_KEY")
        except ImportError:
            pass

    if not api_key:
        print("❌ OPENAI_API_KEY not set. Skipping LLM-dependent tests.")
        print("   Running offline tests only...\n")
        await run_offline_tests()
        return

    print("=" * 60)
    print("DIALYN MEMORY SERVICE — Integration Tests")
    print("=" * 60)

    # Clean up from previous test runs
    if os.path.exists(TEST_CHROMA_DIR):
        shutil.rmtree(TEST_CHROMA_DIR)
    if os.path.exists(TEST_PROFILES_FILE):
        os.remove(TEST_PROFILES_FILE)

    # Create memory service
    memory = MemoryService(
        openai_api_key=api_key,
        chroma_persist_dir=TEST_CHROMA_DIR,
    )

    test_phone = "+15551234567"

    # ---- Test 1: New caller ----
    print("\n📞 Test 1: New caller (no history)")
    context = await memory.recall(test_phone)
    assert not context.is_returning_caller, "Should NOT be a returning caller"
    assert context.profile is None, "Profile should be None for new caller"
    assert context.to_prompt_block() == "", "Prompt block should be empty"
    print("   ✅ New caller returns empty context")

    # ---- Test 2: Store a call ----
    print("\n💾 Test 2: Store first call interaction")
    conversation_1 = [
        {"role": "user", "content": "Hi, I'd like to book an appointment."},
        {"role": "assistant", "content": "Of course! Which doctor would you like to see?"},
        {"role": "user", "content": "Dr. Jenkins please. My name is Jane Smith."},
        {"role": "assistant", "content": "I have Dr. Jenkins available at 9 AM, 1:30 PM, and 4 PM. What date works for you?"},
        {"role": "user", "content": "March 15th at 9 AM would be great."},
        {"role": "assistant", "content": "I've booked Dr. Jenkins for March 15th at 9 AM for Jane Smith. Please let me know if you need any other help, or feel free to hang up the call. Goodbye!"},
    ]
    await memory.remember(test_phone, conversation_1)
    print("   ✅ First call stored")

    # ---- Test 3: Recall returning caller ----
    print("\n🔍 Test 3: Recall returning caller")
    context = await memory.recall(test_phone)
    assert context.is_returning_caller, "Should be a returning caller"
    assert context.profile is not None, "Profile should exist"
    assert context.profile.total_calls == 1, f"Should have 1 call, got {context.profile.total_calls}"
    assert len(context.relevant_memories) > 0, "Should have at least one memory"
    print(f"   Name: {context.profile.name}")
    print(f"   Total calls: {context.profile.total_calls}")
    print(f"   Memories: {len(context.relevant_memories)}")
    print(f"   Memory[0]: {context.relevant_memories[0][:100]}...")
    prompt_block = context.to_prompt_block()
    assert len(prompt_block) > 0, "Prompt block should not be empty"
    print(f"   ✅ Returning caller recognized")

    # ---- Test 4: Store second call ----
    print("\n💾 Test 4: Store second call interaction")
    conversation_2 = [
        {"role": "user", "content": "Hey, I need to reschedule my appointment."},
        {"role": "assistant", "content": "Of course! Let me check your existing appointment. What's your name?"},
        {"role": "user", "content": "Jane Smith."},
        {"role": "assistant", "content": "I see your appointment with Dr. Jenkins on March 15th at 9 AM. When would you like to reschedule?"},
        {"role": "user", "content": "Can I move it to March 18th at 1:30 PM?"},
        {"role": "assistant", "content": "Done! I've rescheduled you with Dr. Jenkins to March 18th at 1:30 PM. Goodbye!"},
    ]
    await memory.remember(test_phone, conversation_2)
    print("   ✅ Second call stored")

    # ---- Test 5: Verify accumulated history ----
    print("\n🔍 Test 5: Verify accumulated history (2 calls)")
    context = await memory.recall(test_phone)
    assert context.profile.total_calls == 2, f"Should have 2 calls, got {context.profile.total_calls}"
    assert len(context.relevant_memories) == 2, f"Should have 2 memories, got {len(context.relevant_memories)}"
    print(f"   Total calls: {context.profile.total_calls}")
    print(f"   Memories: {len(context.relevant_memories)}")
    for i, mem in enumerate(context.relevant_memories):
        print(f"   Memory[{i}]: {mem[:100]}...")
    print(f"   ✅ Call history accumulated correctly")

    # ---- Test 6: Unknown caller ----
    print("\n📞 Test 6: Different phone number (unknown caller)")
    context = await memory.recall("+19999999999")
    assert not context.is_returning_caller
    assert context.profile is None
    print("   ✅ Unknown caller returns empty context")

    # ---- Test 7: Print the prompt block ----
    print("\n📋 Test 7: Generated prompt block for returning caller")
    context = await memory.recall(test_phone)
    print("   --- Prompt Block ---")
    print(context.to_prompt_block())
    print("   --- End ---")

    # ---- Cleanup ----
    print("\n🧹 Cleaning up test data...")
    if os.path.exists(TEST_CHROMA_DIR):
        shutil.rmtree(TEST_CHROMA_DIR)
    if os.path.exists(TEST_PROFILES_FILE):
        os.remove(TEST_PROFILES_FILE)

    print("\n" + "=" * 60)
    print("✅ ALL TESTS PASSED")
    print("=" * 60)


async def run_offline_tests():
    """Tests that don't require an API key."""
    from app.models.memory import CallerProfile, CallerContext

    # Test CallerContext with no data
    ctx = CallerContext()
    assert ctx.to_prompt_block() == ""
    print("✅ Empty CallerContext produces empty prompt block")

    # Test CallerContext with data
    profile = CallerProfile(
        phone_number="+15551234567",
        name="Jane Smith",
        total_calls=3,
        last_call_date="2025-03-10 14:30",
        known_preferences={"preferred_doctor": "Dr. Jenkins", "preferred_time": "morning"},
        past_appointments=[
            {"doctor": "Dr. Jenkins", "date": "2025-03-15", "time": "09:00"},
        ],
    )
    ctx = CallerContext(
        profile=profile,
        relevant_memories=[
            "Called to book Dr. Jenkins for March 15 at 9 AM. Prefers morning slots.",
            "Called to reschedule to March 18 at 1:30 PM.",
        ],
        is_returning_caller=True,
    )
    prompt = ctx.to_prompt_block()
    assert "Jane Smith" in prompt
    assert "3 time(s)" in prompt
    assert "Dr. Jenkins" in prompt
    print("✅ CallerContext produces correct prompt block")
    print("\n--- Sample Prompt Block ---")
    print(prompt)
    print("--- End ---")


if __name__ == "__main__":
    asyncio.run(run_tests())
