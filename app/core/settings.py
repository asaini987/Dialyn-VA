from pydantic_settings import BaseSettings
from urllib.parse import urlencode

class Settings(BaseSettings):
    # Twilio
    twilio_account_sid: str
    twilio_auth_token: str
    twilio_phone_number: str

    # Deepgram
    deepgram_api_key: str
    deepgram_stt_base_ws_url: str
    deepgram_keepalive_interval: float = 3.0

    # Eleven Labs
    eleven_labs_api_key: str
    eleven_labs_model_id: str
    eleven_labs_voice_id: str
    eleven_labs_output_format: str

    # LLM
    openai_api_key: str

    # Server
    call_audio_stt_ws_url: str
    max_concurrent_calls: int

    # Memory (persistent cross-call caller memory)
    memory_enabled: bool = True
    chroma_persist_dir: str = "./chroma_data"
    embedding_model: str = "text-embedding-3-small"

    # Derived properties
    @property
    def deepgram_stt_ws_url(self) -> str:
        params = {
            "encoding": "mulaw",
            "sample_rate": "8000",
            "channels": "1",
            "punctuate": "true",
            "diarize": "true",
            "interim_results": "true",
            "endpointing": "1500",
            "utterance_end_ms": "1500"
        }

        return f"{self.deepgram_stt_base_ws_url}?{urlencode(params)}"

    class Config:
        env_file = ".env"
        case_sensitive = False
        populate_by_name = True
        