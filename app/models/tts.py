from pydantic import BaseModel
from io import BytesIO
from dataclasses import dataclass

class TextToSpeechReq(BaseModel):
    text_chunk:str

@dataclass
class ElevenLabsReq:
    text_chunk: str
    buffer: BytesIO
    
@dataclass
class ElevenLabsConfig:
    api_key: str
    voice_id: str 
    model_id: str
    output_format: str 
    