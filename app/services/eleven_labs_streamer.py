"""
ElevenLabs WebSocket TTS Streamer

Based on official ElevenLabs WebSocket documentation:
https://elevenlabs.io/docs/api-reference/websockets

This is the CORRECT implementation for real-time TTS with low latency.
"""

import asyncio
import json
import base64
import uuid
from typing import Optional, AsyncGenerator
import websockets
from websockets.client import WebSocketClientProtocol

from app.models.tts import ElevenLabsConfig


class ElevenLabsStreamer:
    """
    ElevenLabs real-time TTS using WebSocket.
    
    Official WebSocket protocol:
    1. Connect to wss://api.elevenlabs.io/v1/text-to-speech/{voice_id}/stream-input
    2. Send initial message with voice_settings and generation_config
    3. Send text chunks as they arrive
    4. Send empty string to flush and close
    5. Receive base64-encoded audio chunks
    """
    
    def __init__(self, config: ElevenLabsConfig):
        self.config = config
        self.ws_url = (
            f"wss://api.elevenlabs.io/v1/text-to-speech/{config.voice_id}/multi-stream-input"
            f"?model_id={config.model_id}&output_format={config.output_format}"
        )
        
        # WebSocket connection
        self._ws: Optional[WebSocketClientProtocol] = None
        
        # Connection state
        self._connected = False
        self._context_queues = {}
        self._receive_task = None

        self._keepalive_task = None
        self._keepalive_interval = 5  # Send keepalive every 5 seconds
    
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
            "chunk_length_schedule": [50, 90, 120, 250]
        }
    
    async def connect(self):
        """
        Public pre-warm hook. Open the WebSocket ahead of the first response so
        the TLS + WS handshake (often 200-500ms) isn't paid on the caller's
        first turn. Safe to call repeatedly.
        """
        await self._connect()

    async def _connect(self):
        """Establish WebSocket connection"""
        if self._connected:
            return
        
        try:
            import ssl
            import certifi
            ssl_context = ssl.create_default_context(cafile=certifi.where())
            
            # Connect to ElevenLabs WebSocket
            self._ws = await websockets.connect(
                self.ws_url,
                additional_headers={"xi-api-key": self.config.api_key},
                ssl=ssl_context
            )
            self._connected = True
            print(f"Connected to ElevenLabs WebSocket")
            
            # Start the background receive loop
            self._receive_task = asyncio.create_task(self._receive_loop())
            
            self._keepalive_task = asyncio.create_task(self._send_keepalive())
            print(f"Started ElevenLabs keepalive")
            
        except Exception as e:
            print(f" Failed to connect to ElevenLabs: {e}")
            raise
    
    async def _send_keepalive(self):
        """
        Send keepalive messages to prevent connection timeout.
        Multi-context does not allow arbitrary text without a context_id,
        so we rely on websockets library's built in ping interval.
        """
        try:
            while self._connected:
                await asyncio.sleep(self._keepalive_interval)
        except asyncio.CancelledError:
            # Task cancelled, exit cleanly
            print("Keepalive task cancelled")
        except Exception as e:
            print(f"Keepalive error: {e}") # error
    
    async def _initialise_context(self, context_id: str):
        """
        Send initial configuration message for a new context.
        """
        init_message = {
            "type": "InitialiseContext",
            "context_id": context_id,
            "voice_settings": self._get_voice_settings(),
            "generation_config": self._get_generation_config()
        }
        
        await self._ws.send(json.dumps(init_message))
        print(f"Sent initialization message for context {context_id}")
    
    async def send_text_multi(self, context_id: str, text: str, flush: bool = False):
        """
        Send text to be converted to speech within a specific context.
        """
        if not self._connected:
            await self._connect()
        
        message = {
            "type": "SendTextMulti",
            "context_id": context_id,
            "text": text
        }
        
        if flush:
            message["flush"] = True
        
        await self._ws.send(json.dumps(message))
        
    async def close_context(self, context_id: str):
        """Close a specific speech generation context."""
        if not self._connected:
            return
            
        close_message = {
            "type": "CloseContext",
            "context_id": context_id
        }
        await self._ws.send(json.dumps(close_message))
        print(f"Closed context {context_id}")
    
    async def close(self):
        """Close the WebSocket connection"""
        if self._keepalive_task:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass
            self._keepalive_task = None
            
        if self._receive_task:
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
            self._receive_task = None
        
        if self._ws:
            try:
                await self._ws.close()
            except Exception as e:
                print(f"Error closing WebSocket: {e}")
            finally:
                self._connected = False
                self._ws = None
                print("ElevenLabs WebSocket closed")
    
    async def _receive_loop(self):
        """
        Background task that continually receives messages from the WebSocket
        and dispatches them to the appropriate context_queue.
        """
        print("Starting _receive_loop...")
        try:
            async for message in self._ws:
                # print(f"Received message length: {len(message)}")
                data = json.loads(message)
                # print(f"ElevenLabs data: {data}")
                # Responses include `contextId`
                ctx_id = data.get("contextId") or data.get("context_id")
                
                if ctx_id and ctx_id in self._context_queues:
                    # Audio chunk received - keep as base64!
                    if data.get("audio") is not None:
                        await self._context_queues[ctx_id].put(data["audio"])
                    
                    # Final message
                    elif data.get("isFinal"):
                        await self._context_queues[ctx_id].put(None)
                elif data.get("error"):
                    print(f"ElevenLabs Error: {data}")
                    
        except websockets.exceptions.ConnectionClosed:
            print("WebSocket connection closed")
            for q in self._context_queues.values():
                q.put_nowait(None)
        except Exception as e:
            print(f"Error in _receive_loop: {e}")
            for q in self._context_queues.values():
                q.put_nowait(None)
    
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
        
        context_id = uuid.uuid4().hex
        
        try:
            # Connect
            if not self._connected:
                await self._connect()
            
            # Queue for audio chunks
            self._context_queues[context_id] = asyncio.Queue()
            
            # Initialize this turn's context
            await self._initialise_context(context_id)
            
            # Buffer for sentence detection
            
            async def push_tokens():
                try:
                    text_buffer = ""
                    # Flush the very first chunk aggressively (on a clause break
                    # or ~3 words) so the caller hears audio sooner. Subsequent
                    # chunks use larger batches for better prosody/throughput.
                    first_chunk = True
                    async for token in token_stream:
                        print(token, end="", flush=True)
                        text_buffer += token

                        if first_chunk:
                            should_send = (
                                token.strip().endswith(('.', '!', '?', ',', ';', ':', '\n')) or
                                len(text_buffer.split()) >= 3
                            )
                        else:
                            should_send = (
                                token.strip().endswith(('.', '!', '?', '\n')) or
                                len(text_buffer.split()) >= 10
                            )
                        
                        if should_send and text_buffer.strip():
                            await self.send_text_multi(context_id, text_buffer.strip(), flush=False)
                            text_buffer = ""
                            first_chunk = False
                    
                    if text_buffer.strip():
                        await self.send_text_multi(context_id, text_buffer.strip(), flush=False)
                    
                    # Send explicit flush, telling ElevenLabs this is the end of the text stream
                    await self.send_text_multi(context_id, "", flush=True)
                    print(f"\\n[ElevenLabs] Finished pushing LLM tokens for {context_id}")
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    print(f"Error in push_tokens: {e}")

            # Start sending tokens in the background
            push_task = asyncio.create_task(push_tokens())
            
            # Immediately begin yielding audio chunks as they arrive in the queue
            try:
                while True:
                    # 10s timeout to prevent infinite blocking on network failure/dropping
                    chunk = await asyncio.wait_for(self._context_queues[context_id].get(), timeout=10.0)
                    if chunk is None:
                        break
                    yield chunk
            except asyncio.TimeoutError:
                print(f"[ElevenLabs] Timeout waiting for audio for context {context_id}")
            finally:
                push_task.cancel()
                try:
                    await push_task
                except asyncio.CancelledError:
                    pass
                # Safely terminate context only AFTER audio is consumed
                await self.close_context(context_id)
            
        except Exception as e:
            print(f"Error in stream_from_llm_tokens: {e}")
            raise
        finally:
            if context_id in self._context_queues:
                del self._context_queues[context_id]
    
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
