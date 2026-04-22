# src/infrastructure/state_machine.py
import json
import os
from pathlib import Path
from typing import Any
from src.domain.interfaces import IStateMachine


class JsonStateMachine(IStateMachine):
    def __init__(self, data_dir: str) -> None:
        self._path = Path(data_dir) / "state.json"
        self._tmp = Path(data_dir) / "state.json.tmp"
        self._data: dict[str, Any] = {}

    async def _load(self) -> None:
        if self._path.exists():
            self._data = json.loads(self._path.read_text())

    async def _flush(self) -> None:
        self._tmp.write_text(json.dumps(self._data))
        os.replace(self._tmp, self._path)

    async def apply(self, command: dict[str, Any]) -> None:
        self._data[command["key"]] = command["value"]
        await self._flush()

    async def get(self, key: str) -> Any:
        return self._data.get(key)
