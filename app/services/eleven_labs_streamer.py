"""
ElevenLabs WebSocket TTS Streamer

Uses the Multi-Context WebSocket API for connection reuse across turns.
https://elevenlabs.io/docs/developers/guides/cookbooks/multi-context-web-socket
"""

import asyncio
import json
import uuid
from typing import Optional, AsyncGenerator
import websockets
from websockets.client import WebSocketClientProtocol

from app.models.tts import ElevenLabsConfig


class ElevenLabsStreamer:
    """
    ElevenLabs real-time TTS using Multi-Context WebSocket.
    
    Connection stays open across turns; each turn uses a unique context_id.
    """
    
    def __init__(self, config: ElevenLabsConfig):
        self.config = config
        self.ws_url = (
            f"wss://api.elevenlabs.io/v1/text-to-speech/{config.voice_id}/multi-stream-input"
            f"?model_id={config.model_id}"
            f"&output_format={config.output_format}"
            f"&inactivity_timeout=180"
        )
        
        self._ws: Optional[WebSocketClientProtocol] = None
        self._connected = False
        self._context_queues: dict[str, asyncio.Queue] = {}
        self._receive_loop_task: Optional[asyncio.Task] = None
        self._keepalive_task: Optional[asyncio.Task] = None
        self._keepalive_interval = 60
        self._last_context_id: Optional[str] = None
    
    def _get_voice_settings(self) -> dict:
        """Voice settings for ElevenLabs"""
        return {
            "stability": 0.5,
            "similarity_boost": 0.8,
            "use_speaker_boost": False
        }
    
    def _get_generation_config(self) -> dict:
        """
        Generation config for controlling latency vs quality.
        
        chunk_length_schedule: characters to buffer before generating audio
        - [120, 160, 250, 290] = default (good quality)
        - [50, 120, 160, 290] = lower latency
        - [250, 290] = higher quality, more latency
        """
        return {
            "chunk_length_schedule": [120, 160, 250, 290]
        }
    
    async def _connect(self):
        """Establish WebSocket connection and start receive loop."""
        if self._connected:
            return
        
        try:
            self._ws = await websockets.connect(
                self.ws_url,
                additional_headers={"xi-api-key": self.config.api_key},
            )
            self._connected = True
            print("Connected to ElevenLabs WebSocket")
            
            self._receive_loop_task = asyncio.create_task(self._receive_loop())
            self._keepalive_task = asyncio.create_task(self._send_keepalive())
            
        except Exception as e:
            print(f"Failed to connect to ElevenLabs: {e}")
            raise
    
    async def _receive_loop(self):
        """
        Shared receive loop - reads all messages and routes by contextId.
        Only one consumer can read from _ws; this multiplexes to per-context queues.
        """
        try:
            async for message in self._ws:
                try:
                    data = json.loads(message)
                    context_id = data.get("contextId", "default")
                    
                    if context_id not in self._context_queues:
                        continue
                    
                    queue = self._context_queues[context_id]
                    
                    if data.get("audio"):
                        await queue.put(data["audio"])
                    
                    if data.get("is_final") or data.get("isFinal"):
                        await queue.put(None)
                        print(f"Context '{context_id}' completed")
                        
                except json.JSONDecodeError as e:
                    print(f"Receive loop JSON error: {e}")
        except websockets.exceptions.ConnectionClosed as e:
            print(f"WebSocket connection closed: {e}")
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"Receive loop error: {e}")
        finally:
            self._connected = False
            for q in self._context_queues.values():
                try:
                    q.put_nowait(None)
                except asyncio.QueueFull:
                    pass
            self._context_queues.clear()
    
    async def _send_keepalive(self):
        """Reset inactivity timeout for last active context."""
        try:
            while self._connected:
                await asyncio.sleep(self._keepalive_interval)
                if self._ws and self._connected and self._last_context_id:
                    try:
                        await self._ws.send(json.dumps({
                            "context_id": self._last_context_id,
                            "text": ""
                        }))
                    except Exception as e:
                        print(f"Keepalive error: {e}")
        except asyncio.CancelledError:
            pass
    
    async def _send_text_in_context(
        self, text: str, context_id: str, *, voice_settings: bool = False
    ):
        """Send text to a context. Include voice_settings and generation_config for first message."""
        message = {"text": text, "context_id": context_id}
        if voice_settings:
            message["voice_settings"] = self._get_voice_settings()
            message["generation_config"] = self._get_generation_config()
        await self._ws.send(json.dumps(message))

    async def _flush_context(self, context_id: str):
        """Force generation of buffered audio in context."""
        await self._ws.send(json.dumps({
            "context_id": context_id,
            "flush": True
        }))

    async def _close_context(self, context_id: str):
        """Close context; connection stays open."""
        await self._ws.send(json.dumps({
            "context_id": context_id,
            "close_context": True
        }))
    
    async def close(self):
        """Close the WebSocket connection."""
        if self._keepalive_task:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass
            self._keepalive_task = None
        
        if self._receive_loop_task:
            self._receive_loop_task.cancel()
            try:
                await self._receive_loop_task
            except asyncio.CancelledError:
                pass
            self._receive_loop_task = None
        
        if self._ws:
            try:
                await self._ws.send(json.dumps({"close_socket": True}))
                await self._ws.close()
            except Exception as e:
                print(f"Error closing WebSocket: {e}")
            finally:
                self._connected = False
                self._ws = None
                print("ElevenLabs WebSocket closed")
    
    async def stream_from_llm_tokens(
        self,
        token_stream: AsyncGenerator[str, None]
    ) -> AsyncGenerator[str, None]:
        """
        Stream LLM tokens to ElevenLabs and yield audio chunks in real-time.
        
        Stream flow:
        - LLM generates tokens (SSE) → send to ElevenLabs immediately
        - ElevenLabs generates audio → yield chunks immediately
        - Audio plays while LLM is still thinking
        
        Args:
            token_stream: Async generator of text tokens from LLM (SSE)
            
        Yields:
            Base64 audio chunks (ready for Twilio) as they're generated
            
        Example:
            # LLM streaming tokens via SSE
            async for token in openai_stream:
                # token = "Hello", " world", "!", etc.
            
            # Stream tokens → audio
            async for audio_chunk_b64 in streamer.stream_from_llm_tokens(llm_tokens):
                # Send to Twilio immediately (user hears while LLM thinking!)
                await twilio_sender.send_audio(audio_chunk_b64)
        """
        if self.config.output_format != "ulaw_8000":
            raise ValueError(
                f"This method requires output_format='ulaw_8000' for Twilio compatibility. "
                f"Current format: {self.config.output_format}."
            )
        
        try:
            if not self._connected:
                await self._connect()
            
            context_id = uuid.uuid4().hex
            self._context_queues[context_id] = asyncio.Queue()
            self._last_context_id = context_id
            queue = self._context_queues[context_id]
            
            try:
                text_buffer = ""
                first_chunk = True
                
                async for token in token_stream:
                    text_buffer += token
                    
                    should_send = (
                        token.strip().endswith(('.', '!', '?', '\n')) or
                        len(text_buffer.split()) >= 20
                    )
                    
                    if should_send and text_buffer.strip():
                        if first_chunk:
                            await self._send_text_in_context(
                                text_buffer.strip(), context_id, voice_settings=True
                            )
                            first_chunk = False
                        else:
                            await self._send_text_in_context(
                                text_buffer.strip(), context_id
                            )
                        await self._flush_context(context_id)
                        text_buffer = ""
                        
                        while not queue.empty():
                            chunk = queue.get_nowait()
                            if chunk is None:
                                return
                            yield chunk
                
                if text_buffer.strip():
                    if first_chunk:
                        await self._send_text_in_context(
                            text_buffer.strip(), context_id, voice_settings=True
                        )
                    else:
                        await self._send_text_in_context(
                            text_buffer.strip(), context_id
                        )
                
                await self._close_context(context_id)
                
                while True:
                    chunk = await queue.get()
                    if chunk is None:
                        break
                    yield chunk
            finally:
                self._context_queues.pop(context_id, None)
                if self._last_context_id == context_id:
                    self._last_context_id = None
        except Exception as e:
            print(f"Error in stream_from_llm_tokens: {e}")
            raise
    
    # Context manager support
    async def __aenter__(self):
        """
        Support async with statement for automatic cleanup.
        
        Usage:
            async with ElevenLabsWebSocketStreamer(config) as streamer:
                audio = await streamer.convert_text_to_speech("Hello")
            # Automatically closes connection here
        """
        await self._connect()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Cleanup when exiting async with block"""
        await self.close()
