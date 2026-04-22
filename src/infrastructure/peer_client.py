# src/infrastructure/peer_client.py
import httpx
from src.domain.interfaces import IPeerClient
from src.domain.models import VoteRequest, VoteResponse, AppendRequest, AppendResponse


class HttpPeerClient(IPeerClient):
    def __init__(self) -> None:
        self._client = httpx.AsyncClient(timeout=0.2)

    async def request_vote(self, peer: str, args: VoteRequest) -> VoteResponse:
        try:
            resp = await self._client.post(
                f"http://{peer}:8000/raft/request_vote",
                content=args.model_dump_json(),
                headers={"Content-Type": "application/json"},
            )
            resp.raise_for_status()
            return VoteResponse.model_validate(resp.json())
        except Exception:
            return VoteResponse(term=0, vote_granted=False)

    async def append_entries(self, peer: str, args: AppendRequest) -> AppendResponse:
        try:
            resp = await self._client.post(
                f"http://{peer}:8000/raft/append_entries",
                content=args.model_dump_json(),
                headers={"Content-Type": "application/json"},
            )
            resp.raise_for_status()
            return AppendResponse.model_validate(resp.json())
        except Exception:
            return AppendResponse(term=0, success=False)

    async def close(self) -> None:
        await self._client.aclose()
