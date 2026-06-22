"""
Call Router

Handles both outbound call initiation and incoming Twilio media streams.
"""

from typing import Optional
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Request, Response

from app.services.call_orchestrator import CallOrchestrator
from app.services.memory import MemoryService
from app.models.stt import DeepgramConfig
from app.models.tts import ElevenLabsConfig
from app.models.calling import CallRequest
from app.services.db import db_get_all_appointments

def create_call_router(
    twilio_service,
    deepgram_config: DeepgramConfig,
    elevenlabs_config: ElevenLabsConfig,
    llm_api_key: str,
    memory_service: Optional[MemoryService] = None,
):
    router = APIRouter()

    @router.get("/appointments")
    async def get_appointments():
        """Fetch all booked appointments from the JSON database for frontend dashboards."""
        return db_get_all_appointments()

    @router.post("/make-call")
    async def make_call(request: CallRequest):
        """Initiate an outbound call via Twilio"""
        twilio_service.start_outbound_call(request.to_number)

    @router.post("/incoming-call")
    async def handle_incoming_call(request: Request):
        """
        Webhook that Twilio will hit when a call comes in.
        Returns TwiML telling Twilio to connect the call to our WebSocket.
        
        We pass the caller's phone number ({{From}}) as a custom parameter
        so the WebSocket handler can identify the caller for memory lookup.
        """
        # Read form data from Twilio's POST request to get the caller's number
        form_data = await request.form()
        caller_phone = form_data.get("From", "")

        twiml_response = f"""<?xml version="1.0" encoding="UTF-8"?>
            <Response>
                <Connect>
                    <Stream url="{twilio_service._call_audio_stt_ws_url}">
                        <Parameter name="callerPhone" value="{caller_phone}" />
                    </Stream>
                </Connect>
            </Response>
        """
        return Response(content=twiml_response, media_type="application/xml")
    
    @router.websocket("/media-stream")
    async def handle_media_stream(websocket: WebSocket):
        """
        Handle incoming Twilio Media Stream with call limiting.
        
        Flow:
        1. Check if at capacity → reject if full
        2. Acquire semaphore → limit concurrent calls
        3. Handle call with orchestrator
        4. Release semaphore on completion
        """
        await websocket.accept()
        
        # Check capacity BEFORE processing
        if websocket.app.state.active_calls >= websocket.app.state.max_concurrent_calls:
            print(f"REJECTED: Server at capacity ({websocket.app.state.active_calls}/{websocket.app.state.max_concurrent_calls})")
            
            # Send error message to Twilio
            await websocket.send_json({
                "event": "error",
                "message": "All agents are busy. Please try again in a few moments."
            })
            
            await websocket.close()
            return
        
        # Acquire semaphore - limits total concurrent calls
        async with websocket.app.state.call_semaphore:
            websocket.app.state.active_calls += 1
            print(f"CALL STARTED: {websocket.app.state.active_calls}/{websocket.app.state.max_concurrent_calls} active")
            
            try:
                await _handle_call(websocket, deepgram_config, elevenlabs_config, llm_api_key, memory_service)
            finally:
                websocket.app.state.active_calls -= 1
                print(f"CALL ENDED: {websocket.app.state.active_calls}/{websocket.app.state.max_concurrent_calls} active")
    
    return router


async def _handle_call(
    websocket: WebSocket,
    deepgram_config: DeepgramConfig,
    elevenlabs_config: ElevenLabsConfig,
    llm_api_key: str,
    memory_service: Optional[MemoryService] = None,
):
    """
    Handle the actual call logic using CallOrchestrator.
    
    Creates orchestrator and runs it. The orchestrator's TwilioAudioReceiver
    will handle extracting the stream_sid and caller phone from Twilio's 'start' event.
    """
    orchestrator: CallOrchestrator | None = None
    
    try:
        # Create orchestrator for this call
        orchestrator = CallOrchestrator(
            websocket=websocket,
            deepgram_config=deepgram_config,
            eleven_labs_config=elevenlabs_config,
            llm_api_key=llm_api_key,
            memory_service=memory_service,
        )
        
        # Run the orchestrator (handles entire call lifecycle)
        # Receiver will extract stream_sid + caller phone from 'start' event
        await orchestrator.run()
    
    except WebSocketDisconnect:
        stream_sid = orchestrator.twilio_receiver.stream_sid if orchestrator else "unknown"
        print(f"[{stream_sid}] WebSocket disconnected")
    
    except Exception as e:
        stream_sid = orchestrator.twilio_receiver.stream_sid if orchestrator else "unknown"
        print(f"[{stream_sid}] Error in call handler: {e}")
        raise
    
    finally:
        stream_sid = orchestrator.twilio_receiver.stream_sid if orchestrator else "unknown"
        print(f"[{stream_sid}] Call handler cleanup complete")
