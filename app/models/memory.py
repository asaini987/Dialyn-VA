"""
Memory Models

Data models for Dialyn's persistent caller memory system.
Stores caller profiles (structured) and call memories (semantic/vectorized).
"""

from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime


class CallerProfile(BaseModel):
    """
    Structured profile for a known caller.
    Identified by phone number (E.164 format).
    """
    phone_number: str
    name: Optional[str] = None
    total_calls: int = 0
    first_call_date: Optional[str] = None
    last_call_date: Optional[str] = None
    known_preferences: dict = Field(default_factory=dict)
    # e.g., {"preferred_doctor": "Dr. Patel", "preferred_time": "morning"}
    past_appointments: list[dict] = Field(default_factory=list)
    # e.g., [{"doctor": "Dr. Jenkins", "date": "2025-03-15", "time": "09:00"}]
    notes: list[str] = Field(default_factory=list)
    # Free-form notes extracted from calls, e.g., "Mentioned they have a dog allergy"


class CallMemoryRecord(BaseModel):
    """
    A single call interaction stored as a memory.
    The summary is embedded and stored in the vector store for semantic retrieval.
    """
    phone_number: str
    timestamp: str  # ISO 8601
    summary: str
    # e.g., "Called to book appointment with Dr. Jenkins for March 15 at 9 AM. 
    #         Caller preferred morning slots and mentioned they are a new patient."
    conversation_turns: int
    outcome: Optional[str] = None  # "booked", "inquiry", "cancelled", "rescheduled", "other"


class CallerContext(BaseModel):
    """
    Context bundle injected into the system prompt at the start of a call.
    Contains the caller's profile + semantically relevant past interaction summaries.
    """
    profile: Optional[CallerProfile] = None
    relevant_memories: list[str] = Field(default_factory=list)
    is_returning_caller: bool = False

    def to_prompt_block(self) -> str:
        """
        Format this context as a text block to inject into the system prompt.
        Returns empty string if there's no useful context.
        """
        if not self.is_returning_caller or self.profile is None:
            return ""

        lines = []
        lines.append("---")
        lines.append("CALLER CONTEXT (from previous interactions)")
        lines.append(f"This is a returning caller. They have called {self.profile.total_calls} time(s) before.")

        if self.profile.name:
            lines.append(f"Their name is {self.profile.name}.")

        if self.profile.last_call_date:
            lines.append(f"Their last call was on {self.profile.last_call_date}.")

        if self.profile.known_preferences:
            prefs = ", ".join(f"{k}: {v}" for k, v in self.profile.known_preferences.items())
            lines.append(f"Known preferences: {prefs}")

        if self.profile.past_appointments:
            recent = self.profile.past_appointments[-3:]  # Last 3 appointments
            appts_str = "; ".join(
                f"{a.get('doctor', 'unknown')} on {a.get('date', '?')} at {a.get('time', '?')}"
                for a in recent
            )
            lines.append(f"Recent appointments: {appts_str}")

        if self.relevant_memories:
            lines.append("")
            lines.append("Relevant notes from past calls:")
            for mem in self.relevant_memories[:3]:  # Top 3 most relevant
                lines.append(f"- {mem}")

        lines.append("")
        lines.append("Use this context naturally. Don't say you 'remember' them from a database.")
        lines.append("If you know their name, greet them warmly by name.")
        lines.append("---")
        return "\n".join(lines)
