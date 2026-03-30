import asyncio
import base64
import json
import logging
from typing import AsyncGenerator, Optional, Callable
from fastapi import WebSocket

logger = logging.getLogger(__name__)


class TwilioAudioReceiver:
    """
    Handles receiving audio data from Twilio via WebSocket.
    Parses Twilio media messages and yields audio chunks as a stream.
    """
    
    def __init__(self, websocket: WebSocket):
        """
        Initialize the Twilio audio receiver.
        
        Args:
            websocket: FastAPI WebSocket connection from Twilio
        """
        self.websocket = websocket
        self.stream_sid: Optional[str] = None
        self.caller_phone: Optional[str] = None
        self._closed = False
        self.on_mark: Optional[Callable[[str], None]] = None
        self.on_stop: Optional[Callable[[], None]] = None
        
    async def audio_stream(self) -> AsyncGenerator[bytes, None]:
        """
        Stream audio chunks from Twilio WebSocket.
        
        Yields:
            bytes: Raw audio data (mulaw format from Twilio)
            
        This generator runs continuously until the call ends or an error occurs.
        """
        try:
            while not self._closed:
                msg = await self.websocket.receive_text()
                data = json.loads(msg)
                
                event = data.get("event")
                
                if event == "start":
                    # Extract stream_sid and caller phone from start event
                    self.stream_sid = data.get("streamSid")
                    call_sid = data.get("callSid", "unknown")
                    # Extract caller phone from custom parameters (set in TwiML)
                    start_data = data.get("start", {})
                    custom_params = start_data.get("customParameters", {})
                    self.caller_phone = custom_params.get("callerPhone")
                    logger.info(
                        f"[{self.stream_sid}] Stream started "
                        f"(Call SID: {call_sid}, Caller: {self.caller_phone or 'unknown'})"
                    )
                
                elif event == "media":
                    # Audio chunk from Twilio
                    audio_b64 = data["media"]["payload"]
                    audio_bytes = base64.b64decode(audio_b64)
                    yield audio_bytes
                
                elif event == "mark":
                    # Mark event (audio playback completion)
                    mark_name = data.get("mark", {}).get("name")
                    logger.debug(f"[{self.stream_sid}] Mark received: {mark_name}")
                    if self.on_mark:
                        self.on_mark(mark_name)
                
                elif event == "stop":
                    # Call ended by Twilio
                    logger.info(f"[{self.stream_sid}] Call ended")
                    if self.on_stop:
                        self.on_stop()
                    break
                
                else:
                    logger.debug(f"[{self.stream_sid}] Unhandled Twilio event: {event}")
        
        except asyncio.CancelledError:
            logger.info(f"[{self.stream_sid}] Audio stream cancelled")
            raise
        except Exception as e:
            logger.error(f"[{self.stream_sid}] Error in audio stream: {e}")
            raise
        finally:
            self._closed = True
    
    def close(self) -> None:
        """Mark this receiver as closed."""
        self._closed = True
        logger.debug(f"[{self.stream_sid}] TwilioAudioReceiver closed")
    
    @property
    def is_closed(self) -> bool:
        """Check if receiver is closed."""
        return self._closed
    
    def __repr__(self) -> str:
        return f"TwilioAudioReceiver(stream_sid={self.stream_sid}, closed={self._closed})"
    