import aiohttp
import asyncio
import json
from typing import AsyncGenerator, Callable, Awaitable
from app.models.stt import DeepgramConfig

class DeepgramStreamer:
    def __init__(
        self, 
        deepgram_config: DeepgramConfig,
        on_transcript: Callable[[str], Awaitable[None]],
        on_interim: Callable[[str], Awaitable[None]] | None = None,
    ):
        self._api_key = deepgram_config.api_key
        self._ws_url = deepgram_config.ws_url
        self._keepalive_interval = deepgram_config.keepalive_interval

        self._last_final_transcript = []
        self._saw_speech_final = False
        self._keepalive_task = None

        self._ws: aiohttp.ClientWebSocketResponse | None = None
        
        # Callback fired when the user finishes an utterance (final transcript)
        self.on_transcript = on_transcript
        # Callback fired on interim (partial) transcripts, used for barge-in
        # detection so the orchestrator can react to speech onset immediately
        # instead of waiting for endpointing/utterance-end.
        self.on_interim = on_interim

    async def stream_audio(self, audio_stream: AsyncGenerator[bytes, None]) -> None:
        try:
            import ssl
            import certifi
            ssl_context = ssl.create_default_context(cafile=certifi.where())
            
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(self._ws_url, headers={
                    "Authorization": f"Token {self._api_key}"
                }, ssl=ssl_context) as ws:
                    self._ws = ws
                    print("Connected to Deepgram")
                    # Start keep-alive task
                    self._keepalive_task = asyncio.create_task(self._send_keepalive())

                    send_task = asyncio.create_task(self._send_audio(audio_stream))
                    receive_task = asyncio.create_task(self._receive_transcripts())

                    await asyncio.gather(send_task, receive_task)
        except Exception as e:
            print(e)
        finally:
            if self._keepalive_task:
                self._keepalive_task.cancel()

    async def _send_audio(self, audio_stream: AsyncGenerator[bytes, None]) -> None:
        try:
            async for chunk in audio_stream:
                await self._ws.send_bytes(chunk)
        except Exception as e:
            print("Send audio error:", e)
        finally:
            try:
                await self._ws.send_str(json.dumps({"type": "CloseStream"}))
                await self._ws.close()
                print("WebSocket closed")
            except Exception as e:
                print("Error closing WebSocket:", e)

    async def _receive_transcripts(self) -> None:
        try:
            async for msg in self._ws:
                try:
                    response = json.loads(msg.data)
                    msg_type = response.get("type")

                    if msg_type == "Results":
                        self._handle_results(response)
                    elif msg_type == "UtteranceEnd":
                        self._handle_utterance_end(response)
                except Exception as e:
                    print("Transcript processing error:", e)
        except Exception as e:
            print(f"WebSocket error: {e}")

    async def _send_keepalive(self) -> None:
        """Send KeepAlive messages at regular intervals."""
        try:
            while True:
                if not self._ws.closed:
                    await self._ws.send_str(json.dumps({"type": "KeepAlive"}))
                    # print("Sent KeepAlive message")
                await asyncio.sleep(self._keepalive_interval)
        except asyncio.CancelledError:
            # Task cancelled, exit cleanly
            pass
        except Exception as e:
            print("KeepAlive error:", e)

    def _handle_results(self, response: dict) -> None:
        result = response["channel"]["alternatives"][0]
        transcript_text = result.get("transcript", "")
        is_final = response.get("is_final", False)
        speech_final = response.get("speech_final", False)

        if not is_final:
            if transcript_text:
                print(f"[Interim]: {transcript_text}")
                if self.on_interim:
                    asyncio.create_task(self.on_interim(transcript_text))
            return

        if transcript_text:
            self._last_final_transcript.append(transcript_text)
            print(f"[Final]: {' '.join(self._last_final_transcript)}")

        if speech_final:
            full_transcript = ' '.join(self._last_final_transcript).strip()
            if full_transcript:
                print(f"[TRIGGER from speech_final] {full_transcript}")

                if self.on_transcript:
                    asyncio.create_task(self.on_transcript(full_transcript))

            self._last_final_transcript = []
            self._saw_speech_final = True

    def _handle_utterance_end(self, response: dict) -> None:
        last_word_end = response.get("last_word_end", 0.0)
        print(f"[UtteranceEnd]: last word ended at {last_word_end:.2f}s")

        if not self._saw_speech_final:
            full_transcript = ' '.join(self._last_final_transcript).strip()
            if full_transcript:
                print(f"[TRIGGER from utterance_end] {full_transcript}")

                if self.on_transcript:
                    asyncio.create_task(self.on_transcript(full_transcript))

            self._last_final_transcript = []
        
        self._saw_speech_final = False
    
    async def close(self):
        # Cancel keepalive task
        if self._keepalive_task:
            self._keepalive_task.cancel()
        
        # WebSocket already closed by context manager
