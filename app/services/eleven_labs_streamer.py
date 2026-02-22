"""
ElevenLabs WebSocket TTS Streamer

Based on official ElevenLabs WebSocket documentation:
https://elevenlabs.io/docs/api-reference/websockets

This is the CORRECT implementation for real-time TTS with low latency.
"""

import asyncio
import json
import base64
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
            f"wss://api.elevenlabs.io/v1/text-to-speech/{config.voice_id}/stream-input"
            f"?model_id={config.model_id}"
        )
        
        # WebSocket connection
        self._ws: Optional[WebSocketClientProtocol] = None
        
        # Connection state
        self._connected = False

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
            "chunk_length_schedule": [120, 160, 250, 290]
        }
    
    async def _connect(self):
        """Establish WebSocket connection"""
        if self._connected:
            return
        
        try:
            # Connect to ElevenLabs WebSocket
            self._ws = await websockets.connect(
                self.ws_url,
                additional_headers={"xi-api-key": self.config.api_key},
            )
            self._connected = True
            print(f"Connected to ElevenLabs WebSocket")
            
            # Send initial configuration message
            await self._send_init_message()

            self._keepalive_task = asyncio.create_task(self._send_keepalive())
            print(f"Started ElevenLabs keepalive")
            
        except Exception as e:
            print(f" Failed to connect to ElevenLabs: {e}")
            raise
    
    async def _send_keepalive(self):
        """
        Send keepalive messages to prevent connection timeout.
        
        Sends a small text message periodically to keep connection alive.
        """
        try:
            while self._connected:
                await asyncio.sleep(self._keepalive_interval)
                
                if self._ws and self._connected:
                    # Send a space to keep connection alive
                    await self._ws.send(json.dumps({"text": " "}))
        except asyncio.CancelledError:
            # Task cancelled, exit cleanly
            print("Keepalive task cancelled")
        except Exception as e:
            print(f"Keepalive error: {e}") # error
    
    async def _send_init_message(self):
        """
        Send initial configuration message.
        
        This MUST be the first message sent after connecting.
        """
        init_message = {
            "text": " ",  # Single space to initialize
            "voice_settings": self._get_voice_settings(),
            "generation_config": self._get_generation_config(),
            "xi_api_key": self.config.api_key,
        }
        
        await self._ws.send(json.dumps(init_message))
        print("Sent initialization message to ElevenLabs")
    
    async def send_text(self, text: str, flush: bool = False):
        """
        Send text to be converted to speech.
        
        Args:
            text: Text to convert
            flush: If True, forces immediate generation (ignores buffering)
        """
        if not self._connected:
            await self._connect()
        
        message = {"text": text}
        
        if flush:
            message["flush"] = True
        
        await self._ws.send(json.dumps(message))
    
    async def close(self):
        """Close the WebSocket connection"""
        if self._keepalive_task:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass
            self._keepalive_task = None
        
        if self._ws:
            try:
                # Send empty string to close gracefully
                await self._ws.send(json.dumps({"text": ""}))
                await self._ws.close()
            except Exception as e:
                print(f"Error closing WebSocket: {e}")
            finally:
                self._connected = False
                self._ws = None
                print("ElevenLabs WebSocket closed")
    
    async def _receive_audio_base64(self) -> AsyncGenerator[str, None]:
        """
        Receive audio chunks as base64 strings (no decoding).
        
        Use this when output_format is ulaw_8000 - already Twilio-compatible!
        Skips the decode/encode cycle for efficiency.
        """
        if not self._connected:
            raise Exception("WebSocket not connected")
        
        try:
            async for message in self._ws:
                data = json.loads(message)
                
                # Audio chunk received - keep as base64!
                if data.get("audio"):
                    yield data["audio"]
                
                # Final message
                elif data.get("isFinal"):
                    print("Received isFinal from ElevenLabs")
                    break
                
        except websockets.exceptions.ConnectionClosed:
            print("WebSocket connection closed")
    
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
            # Connect
            if not self._connected:
                await self._connect()
            
            # Queue for audio chunks
            audio_queue = asyncio.Queue()
            
            # Task to receive audio in background
            async def receive_audio_background():
                try:
                    async for chunk_b64 in self._receive_audio_base64():
                        await audio_queue.put(chunk_b64)
                except Exception as e:
                    print(f"Error receiving audio: {e}") # error
                finally:
                    await audio_queue.put(None)  # Signal done
            
            receive_task = asyncio.create_task(receive_audio_background())
            
            # Buffer for sentence detection
            text_buffer = ""
            
            # Track if we've sent any text yet
            has_sent_text = False
            
            # Process LLM tokens as they arrive
            async for token in token_stream:
                text_buffer += token
                
                # Send on sentence boundaries (or every ~20 words for long sentences)
                should_send = (
                    token.strip().endswith(('.', '!', '?', '\n')) or
                    len(text_buffer.split()) >= 20
                )
                
                if should_send and text_buffer.strip():
                    # Send text to ElevenLabs
                    await self.send_text(text_buffer.strip(), flush=False)
                    has_sent_text = True
                    text_buffer = ""
                    
                    # Yield any audio chunks that have arrived
                    while not audio_queue.empty():
                        chunk = audio_queue.get_nowait()
                        if chunk is None:
                            break
                        yield chunk
            
            # Send any remaining text
            if text_buffer.strip():
                await self.send_text(text_buffer.strip(), flush=False)
                has_sent_text = True
            
            # Signal end of text to ElevenLabs
            if has_sent_text:
                await self._ws.send(json.dumps({"text": ""}))
            
            # Yield all remaining audio chunks
            while True:
                chunk = await audio_queue.get()
                if chunk is None:
                    break
                yield chunk
            
            # Wait for receive task to complete
            await receive_task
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
