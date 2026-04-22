# src/domain/models.py
from enum import Enum
from typing import Any
from pydantic import BaseModel


class Role(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class LogEntry(BaseModel):
    term: int
    index: int
    command: dict[str, Any]


class PersistentState(BaseModel):
    current_term: int = 0
    voted_for: str | None = None
    log: list[LogEntry] = []


class VoteRequest(BaseModel):
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


class VoteResponse(BaseModel):
    term: int
    vote_granted: bool


class AppendRequest(BaseModel):
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry]
    leader_commit: int


class AppendResponse(BaseModel):
    term: int
    success: bool
    reset_timer: bool = False
