import asyncio
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.core.logging_config import setup_logging
from app.core.settings import Settings

# Configure logging before anything else so all startup logs are captured.
setup_logging()
from app.models.stt import DeepgramConfig
from app.models.tts import ElevenLabsConfig
from app.routes import call_router
from app.services.twilio_caller import TwilioCaller
from app.services.memory import MemoryService

# Load environment variables
app_settings = Settings()

# ---- Lifespan context ----
@asynccontextmanager
async def lifespan(app: FastAPI):    
    app.state.max_concurrent_calls = app_settings.max_concurrent_calls
    app.state.active_calls = 0
    app.state.call_semaphore = asyncio.Semaphore(app.state.max_concurrent_calls)
    
    print(f"Max concurrent calls: {app.state.max_concurrent_calls}")
    
    yield  # app runs here
    
    # Cleanup on shutdown
    print("Shutdown complete")

app = FastAPI(lifespan=lifespan)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # For development; restrict in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Create Twilio caller
twilio_service = TwilioCaller(
    account_sid=app_settings.twilio_account_sid,
    auth_token=app_settings.twilio_auth_token,
    phone_number=app_settings.twilio_phone_number,
    call_audio_stt_ws_url=app_settings.call_audio_stt_ws_url,
)

# Create Deepgram config
deepgram_config = DeepgramConfig(
    api_key=app_settings.deepgram_api_key,
    ws_url=app_settings.deepgram_stt_ws_url,
    keepalive_interval=app_settings.deepgram_keepalive_interval
)

# Create ElevenLabs config
eleven_labs_config = ElevenLabsConfig(
    api_key=app_settings.eleven_labs_api_key,
    voice_id=app_settings.eleven_labs_voice_id,
    model_id=app_settings.eleven_labs_model_id,
    output_format=app_settings.eleven_labs_output_format,
)

# Create Memory Service (persistent cross-call caller memory)
memory_service = None
if app_settings.memory_enabled:
    memory_service = MemoryService(
        openai_api_key=app_settings.openai_api_key,
        chroma_persist_dir=app_settings.chroma_persist_dir,
        embedding_model=app_settings.embedding_model,
    )
    print(f"✅ Memory service enabled (ChromaDB: {app_settings.chroma_persist_dir})")
else:
    print("⚠️  Memory service disabled")

# Include call router with all dependencies
app.include_router(
    call_router.create_call_router(
        twilio_service=twilio_service,
        deepgram_config=deepgram_config,
        elevenlabs_config=eleven_labs_config,
        llm_api_key=app_settings.openai_api_key,
        memory_service=memory_service,
    ),
    prefix="/api/calling"
)

# Status endpoint to check capacity
@app.get("/status")
async def get_status():
    """Check server capacity and active calls."""
    return {
        "active_calls": app.state.active_calls,
        "max_calls": app.state.max_concurrent_calls,
        "available_slots": app.state.max_concurrent_calls - app.state.active_calls,
        "at_capacity": app.state.active_calls >= app.state.max_concurrent_calls,
        "memory_enabled": app_settings.memory_enabled,
    }

# Run the server with this command from root folder
# uvicorn app.main:app --reload
@app.get("/")
async def root():
    return {"message": "Hello World"}

if __name__ == "__main__":
    # https://working-piglet-similarly.ngrok-free.app/api/calling/incoming-call
    import uvicorn
    uvicorn.run("app.main:app", host="0.0.0.0", port=80, reload=True)