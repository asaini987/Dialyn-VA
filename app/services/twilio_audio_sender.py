import asyncio
import base64
import logging
from typing import Optional
from fastapi import WebSocket

logger = logging.getLogger(__name__)


class TwilioAudioSender:
    """
    Handles sending audio data to Twilio via WebSocket.
    Formats audio chunks as Twilio media messages and manages the output stream.
    """
    
    def __init__(self, websocket: WebSocket):
        """
        Initialize the Twilio audio sender.
        
        Args:
            websocket: FastAPI WebSocket connection to Twilio
        """
        self.websocket = websocket
        self.stream_sid: Optional[str] = None
        self._closed = False
    
    def set_stream_sid(self, stream_sid: str):
        """
        Set the stream SID (called by orchestrator after receiver extracts it).
        
        Args:
            stream_sid: Twilio stream SID for this call
        """
        self.stream_sid = stream_sid
        
    async def send_audio(self, audio_chunk: bytes) -> None:
        """
        Send an audio chunk to Twilio.
        
        Args:
            audio_chunk: Raw audio bytes (mulaw format expected by Twilio)
        
        Raises:
            RuntimeError: If sender is closed or stream_sid not set
        """
        if self._closed:
            raise RuntimeError("TwilioAudioSender is closed")
        
        if not self.stream_sid:
            raise RuntimeError("stream_sid not set - call set_stream_sid() first")
            
        # Encode audio as base64
        audio_base64 = base64.b64encode(audio_chunk).decode('utf-8')
        
        # Create Twilio media message
        media_message = {
            "event": "media",
            "streamSid": self.stream_sid,
            "media": {
                "payload": audio_base64
            }
        }
        
        try:
            await self.websocket.send_json(media_message)
        except Exception as e:
            logger.error(f"[{self.stream_sid}] Error sending audio to Twilio: {e}")
            raise
    
    async def send_mark(self, mark_name: str) -> None:
        """
        Send a mark event to Twilio. Useful for tracking when audio playback completes.
        
        Args:
            mark_name: Identifier for this mark event
        """
        if self._closed:
            raise RuntimeError("TwilioAudioSender is closed")
        
        if not self.stream_sid:
            raise RuntimeError("stream_sid not set - call set_stream_sid() first")
            
        mark_message = {
            "event": "mark",
            "streamSid": self.stream_sid,
            "mark": {
                "name": mark_name
            }
        }
        
        try:
            await self.websocket.send_json(mark_message)
        except Exception as e:
            logger.error(f"[{self.stream_sid}] Error sending mark to Twilio: {e}")
            raise
    
    async def clear_audio(self) -> None:
        """
        Clear any queued audio on Twilio's side. Useful for interruptions.
        """
        if self._closed:
            raise RuntimeError("TwilioAudioSender is closed")
        
        if not self.stream_sid:
            raise RuntimeError("stream_sid not set - call set_stream_sid() first")
            
        clear_message = {
            "event": "clear",
            "streamSid": self.stream_sid
        }
        
        try:
            await self.websocket.send_json(clear_message)
            logger.debug(f"[{self.stream_sid}] Cleared Twilio audio queue")
        except Exception as e:
            logger.error(f"[{self.stream_sid}] Error clearing Twilio audio: {e}")
            raise
    
    def close(self) -> None:
        """Mark this sender as closed. Prevents further sends."""
        self._closed = True
        logger.debug(f"[{self.stream_sid}] TwilioAudioSender closed")
    
    @property
    def is_closed(self) -> bool:
        """Check if sender is closed."""
        return self._closed
    
    def __repr__(self) -> str:
        return f"TwilioAudioSender(stream_sid={self.stream_sid}, closed={self._closed})"
    