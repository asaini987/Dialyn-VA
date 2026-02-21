from dataclasses import dataclass

@dataclass
class DeepgramConfig:
    api_key: str
    ws_url: str
    keepalive_interval: float
    