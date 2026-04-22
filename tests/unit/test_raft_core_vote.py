# tests/unit/test_raft_core_vote.py
import pytest
from unittest.mock import AsyncMock
from src.domain.models import PersistentState, VoteRequest, LogEntry, Role
from src.domain.raft_core import RaftCore


@pytest.fixture
def mock_repo():
    repo = AsyncMock()
    repo.load.return_value = PersistentState()
    return repo


@pytest.fixture
async def core(mock_repo):
    c = RaftCore(mock_repo)
    await c.initialize()
    return c


async def test_vote_granted_fresh_node(core):
    req = VoteRequest(term=1, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    resp = await core.handle_request_vote(req)
    assert resp.vote_granted is True
    assert resp.term == 1


async def test_vote_rejected_stale_term(core):
    core.current_term = 5
    req = VoteRequest(term=3, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    resp = await core.handle_request_vote(req)
    assert resp.vote_granted is False
    assert resp.term == 5


async def test_vote_rejected_already_voted_different_candidate(core):
    core.current_term = 1
    core.voted_for = "raft-2"
    req = VoteRequest(term=1, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    resp = await core.handle_request_vote(req)
    assert resp.vote_granted is False


async def test_vote_granted_same_candidate_repeat(core):
    core.current_term = 1
    core.voted_for = "raft-1"
    req = VoteRequest(term=1, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    resp = await core.handle_request_vote(req)
    assert resp.vote_granted is True


async def test_vote_rejected_stale_log_term(core):
    core.log = [LogEntry(term=2, index=1, command={"key": "x", "value": "1"})]
    req = VoteRequest(term=2, candidate_id="raft-1", last_log_index=0, last_log_term=1)
    resp = await core.handle_request_vote(req)
    assert resp.vote_granted is False


async def test_vote_rejected_stale_log_index(core):
    core.log = [
        LogEntry(term=1, index=1, command={"key": "x", "value": "1"}),
        LogEntry(term=1, index=2, command={"key": "y", "value": "2"}),
    ]
    req = VoteRequest(term=2, candidate_id="raft-1", last_log_index=1, last_log_term=1)
    resp = await core.handle_request_vote(req)
    assert resp.vote_granted is False


async def test_higher_term_resets_to_follower(core):
    core.role = Role.CANDIDATE
    core.current_term = 1
    req = VoteRequest(term=3, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    await core.handle_request_vote(req)
    assert core.role == Role.FOLLOWER
    assert core.current_term == 3


async def test_voted_for_persisted(core, mock_repo):
    req = VoteRequest(term=1, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    await core.handle_request_vote(req)
    mock_repo.save.assert_called_once()
    saved: PersistentState = mock_repo.save.call_args[0][0]
    assert saved.voted_for == "raft-1"
