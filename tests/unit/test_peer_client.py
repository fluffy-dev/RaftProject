# tests/unit/test_peer_client.py
import pytest
import httpx
from unittest.mock import AsyncMock, patch, MagicMock
from src.domain.models import VoteRequest, AppendRequest
from src.infrastructure.peer_client import HttpPeerClient


@pytest.fixture
def client():
    return HttpPeerClient()


async def test_request_vote_success(client):
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"term": 1, "vote_granted": True}
    mock_resp.raise_for_status = MagicMock()

    with patch.object(client._client, "post", new=AsyncMock(return_value=mock_resp)):
        args = VoteRequest(term=1, candidate_id="raft-0", last_log_index=0, last_log_term=0)
        resp = await client.request_vote("raft-1", args)
        assert resp.vote_granted is True
        assert resp.term == 1


async def test_request_vote_network_error_returns_rejection(client):
    with patch.object(client._client, "post", new=AsyncMock(side_effect=httpx.ConnectError("refused"))):
        args = VoteRequest(term=1, candidate_id="raft-0", last_log_index=0, last_log_term=0)
        resp = await client.request_vote("bad-host", args)
        assert resp.vote_granted is False


async def test_append_entries_network_error_returns_failure(client):
    with patch.object(client._client, "post", new=AsyncMock(side_effect=httpx.TimeoutException("timeout"))):
        args = AppendRequest(term=1, leader_id="raft-0", prev_log_index=0,
                             prev_log_term=0, entries=[], leader_commit=0)
        resp = await client.append_entries("bad-host", args)
        assert resp.success is False
