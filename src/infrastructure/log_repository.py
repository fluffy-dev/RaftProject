# src/infrastructure/log_repository.py
import os
from pathlib import Path
from src.domain.interfaces import ILogRepository
from src.domain.models import PersistentState


class JsonLogRepository(ILogRepository):
    def __init__(self, data_dir: str) -> None:
        self._path = Path(data_dir) / "log.json"
        self._tmp = Path(data_dir) / "log.json.tmp"

    async def load(self) -> PersistentState:
        if not self._path.exists():
            return PersistentState()
        return PersistentState.model_validate_json(self._path.read_text())

    async def save(self, state: PersistentState) -> None:
        self._tmp.write_text(state.model_dump_json())
        os.replace(self._tmp, self._path)
