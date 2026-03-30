"""
Call Orchestrator

Orchestrates the ENTIRE call pipeline:
1. Twilio → Deepgram (listening to user)
2. Deepgram → LLM → ElevenLabs → Twilio (AI responding)

Uses STREAMS throughout for consistency with LLM and ElevenLabs.
"""

import asyncio
import base64
from fastapi import WebSocket
from typing import Optional

from app.services.deepgram_streamer import DeepgramStreamer
from app.services.twilio_audio_receiver import TwilioAudioReceiver
from app.services.twilio_audio_sender import TwilioAudioSender
from app.services.eleven_labs_streamer import ElevenLabsStreamer
from app.services.llm import LLMManager
from app.models.stt import DeepgramConfig
from app.models.tts import ElevenLabsConfig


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

        # Create Deepgram streamer
        self.deepgram_streamer = DeepgramStreamer(deepgram_config, self.handle_transcript)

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
    
    async def handle_transcript(self, transcript: str):
        """
        Called by Deepgram when user finishes speaking.
        Orchestrates: Deepgram → LLM → ElevenLabs → Twilio
        """
        if not transcript.strip():
            return
        
        stream_sid = self.twilio_receiver.stream_sid or "unknown"
        
        # # Check if AI is currently responding (user interrupted)
        # if self._response_lock.locked():
        #     print(f"[{stream_sid}] User interrupted! New input: {transcript}")
            
        #     # Cancel the ongoing response task
        #     if self._current_response_task and not self._current_response_task.done():
        #         print(f"[{stream_sid}] Cancelling current response task...")
        #         self._current_response_task.cancel()
        #         try:
        #             await self._current_response_task
        #         except asyncio.CancelledError:
        #             print(f"[{stream_sid}] Current response cancelled successfully")
            
        #     # Clear Twilio's audio queue (stops playback immediately)
        #     try:
        #         await self.twilio_sender.clear_audio()
        #         print(f"[{stream_sid}] Cleared Twilio audio queue")
        #     except Exception as e:
        #         print(f"[{stream_sid}] Error clearing audio: {e}")
        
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

                # Build full message list for LLM
                # System prompt + memory context (if any) + conversation history
                full_system_prompt = self._system_prompt
                if self._memory_context:
                    full_system_prompt = f"{self._system_prompt}\n\n{self._memory_context}"

                messages = [
                    {"role": "system", "content": full_system_prompt},
                    *[{"role": m["role"], "content": m["content"]} for m in self._conversation],
                ]

                # Accumulate assistant reply so we can append it to history after streaming
                accumulated_tokens: list[str] = []

                async def llm_tokens_with_accumulator():
                    async for token in self.llm_manager.stream_llm_response_messages(messages):
                        accumulated_tokens.append(token)
                        yield token

                # Stream: LLM tokens → ElevenLabs → Twilio
                async for audio_chunk_b64 in self.eleven_labs_streamer.stream_from_llm_tokens(llm_tokens_with_accumulator()):
                    audio_bytes = base64.b64decode(audio_chunk_b64)
                    await self.twilio_sender.send_audio(audio_bytes)

                # Append assistant reply to conversation history
                assistant_content = "".join(accumulated_tokens).strip()
                if assistant_content:
                    self._conversation.append({"role": "assistant", "content": assistant_content})

                print(f"[{stream_sid}] AI: Response sent to user")

            except asyncio.CancelledError:
                print(f"[{stream_sid}] Response cancelled (user interrupted)")
                raise  # Re-raise so cleanup happens properly
            except Exception as e:
                print(f"[{stream_sid}] Error generating response: {e}")
            finally:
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

