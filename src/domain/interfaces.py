# src/domain/interfaces.py
from abc import ABC, abstractmethod
from typing import Any
from .models import PersistentState, VoteRequest, VoteResponse, AppendRequest, AppendResponse


class ILogRepository(ABC):
    @abstractmethod
    async def save(self, state: PersistentState) -> None: ...

    @abstractmethod
    async def load(self) -> PersistentState: ...


class IStateMachine(ABC):
    @abstractmethod
    async def apply(self, command: dict[str, Any]) -> None: ...

    @abstractmethod
    async def get(self, key: str) -> Any: ...


class IPeerClient(ABC):
    @abstractmethod
    async def request_vote(self, peer: str, args: VoteRequest) -> VoteResponse: ...

    @abstractmethod
    async def append_entries(self, peer: str, args: AppendRequest) -> AppendResponse: ...
