# tests/integration/test_api.py
import pytest
from unittest.mock import AsyncMock
from fastapi import FastAPI
from fastapi.testclient import TestClient
from src.domain.models import PersistentState, Role, VoteResponse, AppendResponse
from src.domain.raft_core import RaftCore
from src.infrastructure.config import NodeConfig
from src.application.raft_node import RaftNode
from src.api.routes import router
from src.api.dependencies import set_node


def make_test_app() -> FastAPI:
    app = FastAPI()
    app.include_router(router)
    return app


@pytest.fixture
def mock_repo():
    repo = AsyncMock()
    repo.load.return_value = PersistentState()
    return repo


@pytest.fixture
def mock_sm():
    return AsyncMock()


@pytest.fixture
def mock_peers():
    return AsyncMock()


@pytest.fixture
def config():
    return NodeConfig(node_id="raft-0", peers=["raft-1", "raft-2"], data_dir="/tmp")


@pytest.fixture
async def leader_node(mock_repo, mock_sm, mock_peers, config):
    core = RaftCore(mock_repo)
    await core.initialize()
    core.role = Role.LEADER
    core.current_term = 1
    node = RaftNode(core, mock_sm, mock_peers, config)
    set_node(node)
    return node


@pytest.fixture
async def follower_node(mock_repo, mock_sm, mock_peers, config):
    core = RaftCore(mock_repo)
    await core.initialize()
    core.role = Role.FOLLOWER
    core.leader_id = "raft-1.raft-internal"
    node = RaftNode(core, mock_sm, mock_peers, config)
    set_node(node)
    return node


@pytest.fixture
def leader_client(leader_node):
    with TestClient(make_test_app()) as c:
        yield c


@pytest.fixture
def follower_client(follower_node):
    with TestClient(make_test_app()) as c:
        yield c


def test_health_returns_role(leader_client):
    resp = leader_client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["role"] == "leader"
    assert resp.json()["node_id"] == "raft-0"


def test_get_missing_key_returns_404(leader_client, mock_sm):
    mock_sm.get.return_value = None
    resp = leader_client.get("/data/missing")
    assert resp.status_code == 404


def test_get_existing_key(leader_client, mock_sm):
    mock_sm.get.return_value = "hello"
    resp = leader_client.get("/data/x")
    assert resp.status_code == 200
    assert resp.json()["value"] == "hello"


def test_post_on_follower_returns_307(follower_client):
    resp = follower_client.post("/data/x", json={"value": "1"}, follow_redirects=False)
    assert resp.status_code == 307
    assert "raft-1.raft-internal" in resp.headers["location"]


def test_vote_rpc_returns_response(leader_client):
    payload = {"term": 2, "candidate_id": "raft-1", "last_log_index": 0, "last_log_term": 0}
    resp = leader_client.post("/raft/request_vote", json=payload)
    assert resp.status_code == 200
    assert "vote_granted" in resp.json()


def test_append_rpc_returns_success(leader_client):
    payload = {
        "term": 1, "leader_id": "raft-0", "prev_log_index": 0,
        "prev_log_term": 0, "entries": [], "leader_commit": 0,
    }
    resp = leader_client.post("/raft/append_entries", json=payload)
    assert resp.status_code == 200
    assert resp.json()["success"] is True
