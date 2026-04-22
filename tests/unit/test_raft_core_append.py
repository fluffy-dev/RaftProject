# tests/unit/test_raft_core_append.py
import pytest
from unittest.mock import AsyncMock
from src.domain.models import PersistentState, AppendRequest, LogEntry, Role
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


def make_append(
    term=1, leader_id="raft-0", prev_log_index=0, prev_log_term=0,
    entries=None, leader_commit=0,
) -> AppendRequest:
    return AppendRequest(
        term=term, leader_id=leader_id, prev_log_index=prev_log_index,
        prev_log_term=prev_log_term, entries=entries or [], leader_commit=leader_commit,
    )


async def test_heartbeat_accepted(core):
    resp = await core.handle_append_entries(make_append(term=1))
    assert resp.success is True
    assert resp.reset_timer is True


async def test_rejected_stale_term(core):
    core.current_term = 5
    resp = await core.handle_append_entries(make_append(term=3))
    assert resp.success is False
    assert resp.term == 5


async def test_rejected_prev_log_missing(core):
    resp = await core.handle_append_entries(make_append(term=1, prev_log_index=1, prev_log_term=1))
    assert resp.success is False


async def test_rejected_prev_log_term_mismatch(core):
    core.log = [LogEntry(term=1, index=1, command={})]
    resp = await core.handle_append_entries(make_append(term=2, prev_log_index=1, prev_log_term=2))
    assert resp.success is False


async def test_entries_appended_and_commit_advances(core):
    entries = [LogEntry(term=1, index=1, command={"key": "x", "value": "1"})]
    resp = await core.handle_append_entries(make_append(term=1, entries=entries, leader_commit=1))
    assert resp.success is True
    assert len(core.log) == 1
    assert core.commit_index == 1


async def test_conflicting_entries_truncated(core):
    core.log = [LogEntry(term=1, index=1, command={"key": "old", "value": "v"})]
    new_entry = LogEntry(term=2, index=1, command={"key": "new", "value": "v"})
    resp = await core.handle_append_entries(
        make_append(term=2, prev_log_index=0, prev_log_term=0, entries=[new_entry])
    )
    assert resp.success is True
    assert len(core.log) == 1
    assert core.log[0].term == 2


async def test_higher_term_resets_to_follower(core):
    core.role = Role.LEADER
    core.current_term = 1
    resp = await core.handle_append_entries(make_append(term=3))
    assert core.role == Role.FOLLOWER
    assert core.current_term == 3


async def test_leader_id_stored(core):
    await core.handle_append_entries(make_append(term=1, leader_id="raft-0"))
    assert core.leader_id == "raft-0"


async def test_commit_index_bounded_by_last_entry(core):
    entries = [LogEntry(term=1, index=1, command={})]
    await core.handle_append_entries(make_append(term=1, entries=entries, leader_commit=999))
    assert core.commit_index == 1
