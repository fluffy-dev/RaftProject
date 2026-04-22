# tests/unit/test_log_repository.py
import pytest
from src.domain.models import PersistentState, LogEntry
from src.infrastructure.log_repository import JsonLogRepository


@pytest.fixture
def repo(tmp_path):
    return JsonLogRepository(str(tmp_path))


async def test_load_returns_default_when_no_file(repo):
    state = await repo.load()
    assert state.current_term == 0
    assert state.voted_for is None
    assert state.log == []


async def test_save_and_load_roundtrip(repo):
    state = PersistentState(
        current_term=3,
        voted_for="raft-1",
        log=[LogEntry(term=1, index=1, command={"key": "x", "value": "1"})],
    )
    await repo.save(state)
    loaded = await repo.load()
    assert loaded.current_term == 3
    assert loaded.voted_for == "raft-1"
    assert len(loaded.log) == 1
    assert loaded.log[0].command == {"key": "x", "value": "1"}


async def test_save_is_atomic(repo, tmp_path):
    await repo.save(PersistentState(current_term=1))
    assert not (tmp_path / "log.json.tmp").exists()
    assert (tmp_path / "log.json").exists()


async def test_overwrite_existing(repo):
    await repo.save(PersistentState(current_term=1, voted_for="raft-0"))
    await repo.save(PersistentState(current_term=2, voted_for="raft-1"))
    loaded = await repo.load()
    assert loaded.current_term == 2
    assert loaded.voted_for == "raft-1"
