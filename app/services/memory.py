"""
Memory Service

Persistent cross-call memory for Dialyn.
Stores and retrieves caller profiles and vectorized call summaries.

Two storage backends:
1. ChromaDB (local vector store) — for semantic search over past call summaries
2. JSON file — for structured caller profiles (same pattern as appointments.json)

Designed so the backends can be swapped to pgvector/Pinecone + Postgres
by changing only this file.
"""

import asyncio
import json
import os
import logging
from datetime import datetime, timezone
from typing import Optional

import chromadb
from chromadb.config import Settings as ChromaSettings
from openai import AsyncOpenAI

from app.models.memory import CallerProfile, CallMemoryRecord, CallerContext

logger = logging.getLogger(__name__)

PROFILES_FILE = "caller_profiles.json"


class MemoryService:
    """
    Manages persistent caller memory across calls.
    
    Usage:
        memory = MemoryService(openai_api_key="sk-...", chroma_dir="./chroma_data")
        
        # At call start — recall who's calling
        context = await memory.recall("+15551234567")
        # → CallerContext with profile + relevant past interaction summaries
        
        # At call end — store what happened
        await memory.remember("+15551234567", conversation_history)
        # → Generates a summary, embeds it, updates the caller profile
    """

    def __init__(
        self,
        openai_api_key: str,
        chroma_persist_dir: str = "./chroma_data",
        embedding_model: str = "text-embedding-3-small",
    ):
        self._openai = AsyncOpenAI(api_key=openai_api_key)
        self._embedding_model = embedding_model

        # Initialize ChromaDB (persistent local storage)
        self._chroma_client = chromadb.PersistentClient(
            path=chroma_persist_dir,
            settings=ChromaSettings(anonymized_telemetry=False),
        )
        self._collection = self._chroma_client.get_or_create_collection(
            name="dialyn_call_memories",
            metadata={"hnsw:space": "cosine"},
        )

        # Initialize profiles file
        self._profiles_file = PROFILES_FILE
        self._init_profiles_file()

        logger.info(
            f"MemoryService initialized (ChromaDB: {chroma_persist_dir}, "
            f"Profiles: {self._profiles_file}, "
            f"Existing memories: {self._collection.count()})"
        )

    # ---------------------------------------------------------------
    # Public API
    # ---------------------------------------------------------------

    async def recall(self, phone_number: str) -> CallerContext:
        """
        Recall everything we know about a caller.
        Called at the start of a new call.
        
        Returns a CallerContext with:
        - The caller's profile (name, preferences, past appointments)
        - Top-K semantically relevant past call summaries
        - Whether this is a returning caller
        """
        if not phone_number:
            return CallerContext()

        # Profile + vector lookups touch disk/ChromaDB synchronously, so run
        # them off the event loop to avoid stalling live call audio.
        profile = await asyncio.to_thread(self._load_profile, phone_number)

        if profile is None:
            logger.info(f"[Memory] New caller: {phone_number}")
            return CallerContext(is_returning_caller=False)

        # Retrieve past call summaries from the vector store
        relevant_memories = await asyncio.to_thread(self._retrieve_memories, phone_number, 3)

        context = CallerContext(
            profile=profile,
            relevant_memories=relevant_memories,
            is_returning_caller=True,
        )

        logger.info(
            f"[Memory] Returning caller: {phone_number} "
            f"(name={profile.name}, calls={profile.total_calls}, "
            f"memories={len(relevant_memories)})"
        )
        return context

    async def remember(
        self,
        phone_number: str,
        conversation_history: list[dict],
    ) -> None:
        """
        Store memories from a completed call.
        Called at the end of a call (in _cleanup).
        
        1. Generates a concise summary of the call using the LLM
        2. Embeds the summary and stores it in ChromaDB
        3. Updates the caller's structured profile
        """
        if not phone_number or not conversation_history:
            return

        try:
            # Generate call summary using LLM
            summary = await self._generate_call_summary(conversation_history)
            if not summary:
                logger.warning(f"[Memory] Failed to generate summary for {phone_number}")
                return

            # Extract caller name if mentioned
            caller_name = await self._extract_caller_info(conversation_history)

            # Embed and store the summary in ChromaDB
            await self._store_memory(phone_number, summary, conversation_history)

            # Update the structured profile (file I/O off the event loop)
            await asyncio.to_thread(
                self._update_profile,
                phone_number,
                caller_name,
                summary,
            )

            logger.info(f"[Memory] Stored memory for {phone_number}: {summary[:80]}...")

        except Exception as e:
            logger.error(f"[Memory] Error storing memory for {phone_number}: {e}")

    # ---------------------------------------------------------------
    # LLM Helpers — Summary Generation
    # ---------------------------------------------------------------

    async def _generate_call_summary(self, conversation: list[dict]) -> Optional[str]:
        """
        Use GPT to generate a concise 1-2 sentence summary of the call.
        This summary gets embedded and stored for future semantic retrieval.
        """
        # Build a transcript from the conversation
        transcript_lines = []
        for msg in conversation:
            role = msg.get("role", "unknown")
            content = msg.get("content", "")
            if role in ("user", "assistant") and content:
                speaker = "Caller" if role == "user" else "Dialyn"
                transcript_lines.append(f"{speaker}: {content}")

        if not transcript_lines:
            return None

        transcript = "\n".join(transcript_lines)

        try:
            response = await self._openai.chat.completions.create(
                model="gpt-4o-mini",
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "Summarize this phone call in 1-2 concise sentences. "
                            "Focus on: what the caller wanted, what was the outcome, "
                            "and any personal details or preferences they mentioned. "
                            "Write in past tense from a third-person perspective. "
                            "Example: 'Called to book an appointment with Dr. Jenkins for March 15 at 9 AM. "
                            "Mentioned they prefer morning slots and are a new patient.'"
                        ),
                    },
                    {"role": "user", "content": transcript},
                ],
                max_tokens=150,
                temperature=0.3,
            )
            return response.choices[0].message.content.strip()
        except Exception as e:
            logger.error(f"[Memory] Summary generation failed: {e}")
            return None

    async def _extract_caller_info(self, conversation: list[dict]) -> Optional[str]:
        """
        Extract the caller's name from the conversation if they provided it.
        Returns just the name string, or None.
        """
        transcript_lines = []
        for msg in conversation:
            if msg.get("role") == "user" and msg.get("content"):
                transcript_lines.append(msg["content"])

        if not transcript_lines:
            return None

        caller_text = "\n".join(transcript_lines)

        try:
            response = await self._openai.chat.completions.create(
                model="gpt-4o-mini",
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "Extract the caller's full name from this conversation text. "
                            "Return ONLY the name (e.g., 'Jane Smith'). "
                            "If no name was provided, return exactly 'NONE'."
                        ),
                    },
                    {"role": "user", "content": caller_text},
                ],
                max_tokens=30,
                temperature=0,
            )
            name = response.choices[0].message.content.strip()
            return name if name.upper() != "NONE" else None
        except Exception as e:
            logger.error(f"[Memory] Name extraction failed: {e}")
            return None

    # ---------------------------------------------------------------
    # Vector Store — ChromaDB
    # ---------------------------------------------------------------

    async def _store_memory(
        self,
        phone_number: str,
        summary: str,
        conversation: list[dict],
    ) -> None:
        """Embed a call summary and store it in ChromaDB."""
        # Generate embedding via OpenAI
        embedding = await self._embed(summary)
        if embedding is None:
            return

        timestamp = datetime.now(timezone.utc).isoformat()
        doc_id = f"{phone_number}_{timestamp}"

        await asyncio.to_thread(
            self._collection.add,
            ids=[doc_id],
            embeddings=[embedding],
            documents=[summary],
            metadatas=[
                {
                    "phone_number": phone_number,
                    "timestamp": timestamp,
                    "conversation_turns": len(
                        [m for m in conversation if m.get("role") in ("user", "assistant")]
                    ),
                }
            ],
        )

    def _retrieve_memories(
        self,
        phone_number: str,
        top_k: int = 3,
    ) -> list[str]:
        """
        Retrieve past call summaries for a given phone number.
        Returns the top-K most recent summaries (filtered by phone number).
        """
        try:
            # Query ChromaDB for all memories from this caller
            results = self._collection.get(
                where={"phone_number": phone_number},
                include=["documents", "metadatas"],
            )

            if not results["documents"]:
                return []

            # Sort by timestamp (most recent first) and return top K
            paired = list(zip(results["documents"], results["metadatas"]))
            paired.sort(key=lambda x: x[1].get("timestamp", ""), reverse=True)
            return [doc for doc, _ in paired[:top_k]]

        except Exception as e:
            logger.error(f"[Memory] Retrieval failed for {phone_number}: {e}")
            return []

    async def _embed(self, text: str) -> Optional[list[float]]:
        """Generate an embedding vector for the given text."""
        try:
            response = await self._openai.embeddings.create(
                model=self._embedding_model,
                input=text,
            )
            return response.data[0].embedding
        except Exception as e:
            logger.error(f"[Memory] Embedding failed: {e}")
            return None

    # ---------------------------------------------------------------
    # Structured Profiles — JSON File
    # ---------------------------------------------------------------

    def _init_profiles_file(self) -> None:
        """Create profiles file if it doesn't exist."""
        if not os.path.exists(self._profiles_file) or os.path.getsize(self._profiles_file) == 0:
            with open(self._profiles_file, "w") as f:
                json.dump({}, f)

    def _load_profile(self, phone_number: str) -> Optional[CallerProfile]:
        """Load a caller profile by phone number."""
        try:
            with open(self._profiles_file, "r") as f:
                profiles = json.load(f)
            if phone_number in profiles:
                return CallerProfile(**profiles[phone_number])
            return None
        except Exception as e:
            logger.error(f"[Memory] Profile load error: {e}")
            return None

    def _update_profile(
        self,
        phone_number: str,
        caller_name: Optional[str] = None,
        call_summary: Optional[str] = None,
    ) -> None:
        """
        Update or create a caller profile.
        Called after each call ends.
        """
        try:
            with open(self._profiles_file, "r") as f:
                profiles = json.load(f)

            now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")

            if phone_number in profiles:
                profile = profiles[phone_number]
                profile["total_calls"] = profile.get("total_calls", 0) + 1
                profile["last_call_date"] = now

                # Update name if we learned it and don't already have one
                if caller_name and not profile.get("name"):
                    profile["name"] = caller_name

                # Add call summary to notes
                if call_summary:
                    notes = profile.get("notes", [])
                    notes.append(f"[{now}] {call_summary}")
                    # Keep last 20 notes to prevent unbounded growth
                    profile["notes"] = notes[-20:]
            else:
                # New caller
                profiles[phone_number] = {
                    "phone_number": phone_number,
                    "name": caller_name,
                    "total_calls": 1,
                    "first_call_date": now,
                    "last_call_date": now,
                    "known_preferences": {},
                    "past_appointments": [],
                    "notes": [f"[{now}] {call_summary}"] if call_summary else [],
                }

            with open(self._profiles_file, "w") as f:
                json.dump(profiles, f, indent=2)

        except Exception as e:
            logger.error(f"[Memory] Profile update error: {e}")

    def _save_profiles(self, profiles: dict) -> None:
        """Write profiles dict to disk."""
        with open(self._profiles_file, "w") as f:
            json.dump(profiles, f, indent=2)
