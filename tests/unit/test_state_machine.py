# tests/unit/test_state_machine.py
import pytest
from src.infrastructure.state_machine import JsonStateMachine


@pytest.fixture
async def sm(tmp_path):
    m = JsonStateMachine(str(tmp_path))
    await m._load()
    return m


async def test_get_missing_key_returns_none(sm):
    assert await sm.get("missing") is None


async def test_apply_set_and_get(sm):
    await sm.apply({"key": "x", "value": "hello"})
    assert await sm.get("x") == "hello"


async def test_apply_overwrites_existing(sm):
    await sm.apply({"key": "x", "value": "first"})
    await sm.apply({"key": "x", "value": "second"})
    assert await sm.get("x") == "second"


async def test_state_persists_across_instances(tmp_path):
    sm1 = JsonStateMachine(str(tmp_path))
    await sm1._load()
    await sm1.apply({"key": "k", "value": "v"})

    sm2 = JsonStateMachine(str(tmp_path))
    await sm2._load()
    assert await sm2.get("k") == "v"
