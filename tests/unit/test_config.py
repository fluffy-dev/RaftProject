# tests/unit/test_config.py
import json
import os
import tempfile
from src.infrastructure.config import load_config, NodeConfig


def test_load_config_from_file():
    data = {"node_id": "raft-0", "peers": ["raft-1.raft-internal"], "data_dir": "/data"}
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(data, f)
        path = f.name
    try:
        config = load_config(path)
        assert config.node_id == "raft-0"
        assert config.peers == ["raft-1.raft-internal"]
        assert config.data_dir == "/data"
    finally:
        os.unlink(path)


def test_node_config_fields():
    config = NodeConfig(node_id="raft-1", peers=[], data_dir="/tmp")
    assert config.node_id == "raft-1"
    assert config.peers == []
    assert config.data_dir == "/tmp"
