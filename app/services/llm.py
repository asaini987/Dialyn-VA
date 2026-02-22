from openai import AsyncOpenAI

class LLMManager:
    def __init__(self, api_key: str):
        self._client = AsyncOpenAI(api_key=api_key)
    
    async def stream_llm_response_messages(self, messages: list[dict]):
        """
        Asynchronously yields tokens from GPT-3.5-Turbo given a full message list
        (system + conversation history). Use this for multi-turn conversations.
        """
        try:
            response = await self._client.chat.completions.create(
                model="gpt-3.5-turbo",
                messages=messages,
                stream=True,
            )

            async for chunk in response:
                token = chunk.choices[0].delta.content
                if token:
                    yield token

        except Exception as e:
            print("❌ GPT streaming failed:", e)
