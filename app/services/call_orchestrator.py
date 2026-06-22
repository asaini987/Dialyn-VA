"""
Call Orchestrator

Orchestrates the ENTIRE call pipeline:
1. Twilio → Deepgram (listening to user)
2. Deepgram → LLM → ElevenLabs → Twilio (AI responding)

Uses STREAMS throughout for consistency with LLM and ElevenLabs.
"""

import asyncio
import base64
import logging
import time
from fastapi import WebSocket
from typing import Optional

from app.services.deepgram_streamer import DeepgramStreamer
from app.services.twilio_audio_receiver import TwilioAudioReceiver
from app.services.twilio_audio_sender import TwilioAudioSender
from app.services.eleven_labs_streamer import ElevenLabsStreamer
from app.services.llm import LLMManager
from app.models.stt import DeepgramConfig
from app.models.tts import ElevenLabsConfig

logger = logging.getLogger(__name__)


class CallOrchestrator:
    """
    Orchestrates an entire phone call:
    - Receives audio from Twilio
    - Sends to Deepgram for transcription
    - Gets LLM response
    - Converts to speech with ElevenLabs
    - Sends audio back to Twilio
    - Recalls and stores caller memory across calls
    """

    def __init__(
        self,
        websocket: WebSocket,
        deepgram_config: DeepgramConfig,
        eleven_labs_config: ElevenLabsConfig,
        llm_api_key: str,
        context: Optional[str] = None,
        memory_service=None,
    ):
        # Create Twilio components
        self.twilio_receiver = TwilioAudioReceiver(websocket)
        self.twilio_sender = TwilioAudioSender(websocket)

        # Create Deepgram streamer (interim callback enables barge-in)
        self.deepgram_streamer = DeepgramStreamer(
            deepgram_config,
            self.handle_transcript,
            on_interim=self.handle_interim,
        )

        # Create ElevenLabs streamer
        self.eleven_labs_streamer = ElevenLabsStreamer(eleven_labs_config)

        # Create LLM Manager
        self.llm_manager = LLMManager(llm_api_key)

        # Memory service (optional — gracefully disabled if None)
        self._memory_service = memory_service

        self._response_lock = asyncio.Lock()
        self._current_response_task: Optional[asyncio.Task] = None
        # In-memory conversation history for this call (user/assistant turns only)
        self._conversation: list[dict] = []

        # --- Barge-in / interruption state ---
        # True while the AI is actively streaming audio to the caller.
        self._ai_speaking = False
        # Monotonic id for the current response. Bumped on every interrupt so
        # any in-flight audio chunks from a cancelled turn are dropped.
        self._response_epoch = 0
        # Serializes interrupt handling so overlapping interims don't race.
        self._interrupt_lock = asyncio.Lock()
        # Minimum words in an interim transcript before we treat it as a real
        # barge-in (debounce against coughs / "uh" / "yeah" backchannels).
        self._interrupt_min_words = 3

        # Sliding window: how many of the most recent conversation messages to
        # send to the LLM each turn. The full history is still kept in
        # self._conversation for post-call memory; this only bounds the live
        # prompt so latency/cost don't grow with call length. (Calls are short,
        # so 20 messages ~= 10 turns is generous.)
        self._max_history_messages = 20

        with open("app/utils/prompt.txt", "r") as f:
            self._system_prompt = f.read()

        # Memory context injected at call start (empty string if no memory)
        self._memory_context = ""
            
    async def run(self):
        """Main orchestration loop - handles the entire call."""
        # Stream audio from Twilio → Deepgram for entire call duration
        # (receiver will extract stream_sid + caller_phone from 'start' event)
        call_task = asyncio.create_task(
            self.deepgram_streamer.stream_audio(self.twilio_receiver.audio_stream())
        )

        # Pre-warm the ElevenLabs WebSocket so the handshake isn't on the
        # critical path for the caller's first response.
        try:
            await self.eleven_labs_streamer.connect()
        except Exception as e:
            logger.warning(f"ElevenLabs pre-warm failed (will retry on first response): {e}")
        
        # Wait for call to end
        try:
            # After the stream starts, the receiver processes the 'start' event
            # which contains both stream_sid and caller_phone.
            # We give it a moment to process, then recall memory.
            await self._recall_caller_memory()

            await call_task
            
            # After receiver processes 'start' event, set stream_sid in sender
            if self.twilio_receiver.stream_sid:
                self.twilio_sender.set_stream_sid(self.twilio_receiver.stream_sid)
        except Exception as e:
            stream_sid = self.twilio_receiver.stream_sid or "unknown"
            print(f"[{stream_sid}] Error in orchestrator: {e}")
            raise
        finally:
            await self._cleanup(call_task)

    async def _recall_caller_memory(self):
        """
        Wait for the caller's phone number from Twilio's start event,
        then look up their memory and inject context into the system prompt.
        """
        if not self._memory_service:
            return

        # Wait briefly for the Twilio 'start' event to be processed
        # (it arrives within the first ~100ms of the WebSocket connection)
        for _ in range(20):  # Up to 2 seconds
            if self.twilio_receiver.caller_phone:
                break
            await asyncio.sleep(0.1)

        phone = self.twilio_receiver.caller_phone
        if not phone:
            print("[Memory] No caller phone available — skipping memory recall")
            return

        try:
            context = await self._memory_service.recall(phone)
            self._memory_context = context.to_prompt_block()
            if self._memory_context:
                print(f"[Memory] Injected context for {phone} into system prompt")
        except Exception as e:
            print(f"[Memory] Recall failed for {phone}: {e}")
            self._memory_context = ""
    
    def _build_llm_messages(self) -> list[dict]:
        """
        Build the message list for the LLM: system prompt (+ memory context if
        any) followed by the most recent conversation messages.

        Only the tail of the conversation is sent so the prompt stays bounded as
        the call gets longer; the full history is preserved in self._conversation
        for end-of-call memory storage.
        """
        full_system_prompt = self._system_prompt
        if self._memory_context:
            full_system_prompt = f"{self._system_prompt}\n\n{self._memory_context}"

        recent = self._conversation[-self._max_history_messages:]
        return [
            {"role": "system", "content": full_system_prompt},
            *[{"role": m["role"], "content": m["content"]} for m in recent],
        ]

    def _log_turn_metrics(
        self,
        stream_sid: str,
        turn_start: float,
        first_token_at: Optional[float],
        first_audio_at: Optional[float],
        reply_text: str,
    ):
        """Emit a structured per-turn latency line for offline analysis."""
        now = time.perf_counter()
        ttft_ms = (first_token_at - turn_start) * 1000 if first_token_at else -1
        ttfb_ms = (first_audio_at - turn_start) * 1000 if first_audio_at else -1
        total_ms = (now - turn_start) * 1000
        logger.info(
            "turn_metrics stream_sid=%s ttft_ms=%.0f ttfb_ms=%.0f total_ms=%.0f reply_chars=%d",
            stream_sid, ttft_ms, ttfb_ms, total_ms, len(reply_text or ""),
        )

    async def handle_interim(self, interim_transcript: str):
        """
        Called by Deepgram on partial (interim) transcripts.

        This is the barge-in trigger: if the AI is currently speaking and the
        caller has said enough words to look like a genuine interruption (not a
        cough or backchannel), we immediately stop the AI's response.
        """
        if not self._ai_speaking:
            return

        # Debounce: require a minimum number of words before barging in.
        if len(interim_transcript.split()) < self._interrupt_min_words:
            return

        await self._interrupt_current_response(reason="caller speech")

    async def _interrupt_current_response(self, reason: str = "interrupt"):
        """
        Stop the AI's in-progress response immediately:
        1. Bump the response epoch so any in-flight audio chunks are dropped.
        2. Clear Twilio's playback buffer so queued audio stops at once.
        3. Cancel the response task (closes the ElevenLabs context via its
           generator's finally block).
        """
        async with self._interrupt_lock:
            if not self._ai_speaking:
                return

            stream_sid = self.twilio_receiver.stream_sid or "unknown"
            print(f"[{stream_sid}] Barge-in detected ({reason}) — interrupting AI")

            # Mark not-speaking first so the streaming loop's epoch check and any
            # concurrent interims short-circuit immediately.
            self._ai_speaking = False
            self._response_epoch += 1

            # Stop playback on Twilio's side right away.
            try:
                await self.twilio_sender.clear_audio()
            except Exception as e:
                print(f"[{stream_sid}] Error clearing audio on interrupt: {e}")

            # Cancel the in-flight response (triggers ElevenLabs context cleanup).
            task = self._current_response_task
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    print(f"[{stream_sid}] Error awaiting cancelled response: {e}")

    async def handle_transcript(self, transcript: str):
        """
        Called by Deepgram when user finishes speaking.
        Orchestrates: Deepgram → LLM → ElevenLabs → Twilio
        """
        if not transcript.strip():
            return
        
        stream_sid = self.twilio_receiver.stream_sid or "unknown"

        # Safety net: if a final transcript arrives while the AI is still
        # speaking (e.g. the interim debounce never tripped), interrupt now so
        # the new turn doesn't block waiting on the old response's lock.
        if self._ai_speaking:
            await self._interrupt_current_response(reason="final transcript")
        
        # Start new response (or first response if not interrupted)
        async with self._response_lock:
            print(f"[{stream_sid}] User: {transcript}")

            # Append user message to conversation history
            self._conversation.append({"role": "user", "content": transcript})

            # Ensure sender has stream_sid
            if self.twilio_receiver.stream_sid and not self.twilio_sender.stream_sid:
                self.twilio_sender.set_stream_sid(self.twilio_receiver.stream_sid)

            try:
                # Store current task so it can be cancelled if interrupted
                self._current_response_task = asyncio.current_task()

                # System prompt + memory context (if any) + recent history
                messages = self._build_llm_messages()

                # Accumulate assistant reply so we can append it to history after streaming
                accumulated_tokens: list[str] = []

                # Per-turn latency telemetry.
                turn_start = time.perf_counter()
                first_token_at: Optional[float] = None
                first_audio_at: Optional[float] = None

                async def llm_tokens_with_accumulator():
                    nonlocal first_token_at
                    async for token in self.llm_manager.stream_llm_response_messages(messages):
                        if first_token_at is None:
                            first_token_at = time.perf_counter()
                        accumulated_tokens.append(token)
                        yield token

                # Mark the AI as speaking and tag this turn with an epoch so a
                # barge-in can invalidate any chunks still in flight.
                self._ai_speaking = True
                my_epoch = self._response_epoch

                # Stream: LLM tokens → ElevenLabs → Twilio
                async for audio_chunk_b64 in self.eleven_labs_streamer.stream_from_llm_tokens(llm_tokens_with_accumulator()):
                    # Drop stale audio if this turn was interrupted.
                    if my_epoch != self._response_epoch:
                        break
                    if first_audio_at is None:
                        first_audio_at = time.perf_counter()
                    audio_bytes = base64.b64decode(audio_chunk_b64)
                    await self.twilio_sender.send_audio(audio_bytes)

                # Append assistant reply to conversation history. If interrupted,
                # we still keep what was generated so the LLM knows what it said.
                assistant_content = "".join(accumulated_tokens).strip()
                if assistant_content:
                    self._conversation.append({"role": "assistant", "content": assistant_content})

                self._log_turn_metrics(
                    stream_sid, turn_start, first_token_at, first_audio_at, assistant_content
                )

            except asyncio.CancelledError:
                print(f"[{stream_sid}] Response cancelled (user interrupted)")
                # Preserve whatever the assistant managed to say before the
                # interruption so conversation history stays coherent.
                partial = "".join(accumulated_tokens).strip()
                if partial:
                    self._conversation.append({"role": "assistant", "content": partial})
                raise  # Re-raise so cleanup happens properly
            except Exception as e:
                print(f"[{stream_sid}] Error generating response: {e}")
            finally:
                self._ai_speaking = False
                self._current_response_task = None
    
    async def _cleanup(self, call_task: asyncio.Task[None]):
        """Clean up resources when call ends."""
        stream_sid = self.twilio_receiver.stream_sid or "unknown"
        print(f"[{stream_sid}] Cleaning up orchestrator...")
        
        if call_task and not call_task.done():
            print(f"[{stream_sid}] Cancelling call task...")
            call_task.cancel()
            try:
                await call_task
            except asyncio.CancelledError:
                pass
        
        # Close all streamers
        await self.deepgram_streamer.close()
        await self.eleven_labs_streamer.close()
        
        # Close Twilio components
        self.twilio_receiver.close()
        self.twilio_sender.close()
        
        # Post-call transcript extraction for bookings
        if self._conversation:
            print(f"[{stream_sid}] Extracting post-call booking details...")
            await asyncio.shield(self.llm_manager.extract_booking(self._conversation))
        
        # Post-call memory storage
        if self._memory_service and self._conversation:
            phone = self.twilio_receiver.caller_phone
            if phone:
                print(f"[{stream_sid}] Storing call memory for {phone}...")
                try:
                    await asyncio.shield(
                        self._memory_service.remember(phone, self._conversation)
                    )
                except Exception as e:
                    print(f"[{stream_sid}] Memory storage failed: {e}")
        
        print(f"[{stream_sid}] Cleanup complete")

