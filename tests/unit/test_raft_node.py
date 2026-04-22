# tests/unit/test_raft_node.py
import pytest
from unittest.mock import AsyncMock
from src.domain.models import PersistentState, Role, VoteRequest, AppendRequest, VoteResponse, AppendResponse
from src.domain.raft_core import RaftCore
from src.infrastructure.config import NodeConfig
from src.application.raft_node import RaftNode


@pytest.fixture
def mock_repo():
    repo = AsyncMock()
    repo.load.return_value = PersistentState()
    return repo


@pytest.fixture
def mock_sm():
    sm = AsyncMock()
    sm.get.return_value = "test_value"
    return sm


@pytest.fixture
def mock_peers():
    client = AsyncMock()
    client.request_vote.return_value = VoteResponse(term=1, vote_granted=True)
    client.append_entries.return_value = AppendResponse(term=1, success=True)
    return client


@pytest.fixture
def config():
    return NodeConfig(node_id="raft-0", peers=["raft-1", "raft-2"], data_dir="/tmp")


@pytest.fixture
async def node(mock_repo, mock_sm, mock_peers, config):
    core = RaftCore(mock_repo)
    await core.initialize()
    return RaftNode(core, mock_sm, mock_peers, config)


async def test_handle_vote_delegates_to_core(node):
    req = VoteRequest(term=1, candidate_id="raft-1", last_log_index=0, last_log_term=0)
    resp = await node.handle_request_vote(req)
    assert isinstance(resp, VoteResponse)


async def test_handle_append_resets_timer(node):
    req = AppendRequest(term=1, leader_id="raft-0", prev_log_index=0,
                        prev_log_term=0, entries=[], leader_commit=0)
    resp = await node.handle_append_entries(req)
    assert resp.reset_timer is True


async def test_client_read_calls_state_machine(node, mock_sm):
    result = await node.client_read("x")
    assert result == "test_value"
    mock_sm.get.assert_called_once_with("x")


async def test_client_write_raises_on_follower(node):
    node._core.role = Role.FOLLOWER
    node._core.leader_id = "raft-1"
    with pytest.raises(ValueError, match="not the leader"):
        await node.client_write("x", "v")


async def test_client_write_appends_log_on_leader(node):
    node._core.role = Role.LEADER
    node._core.current_term = 1
    node._wait_for_commit = AsyncMock()
    await node.client_write("x", "1")
    assert len(node._core.log) == 1
    assert node._core.log[0].command == {"key": "x", "value": "1"}
