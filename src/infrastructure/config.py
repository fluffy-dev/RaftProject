# src/infrastructure/config.py
import json
import os
from dataclasses import dataclass


@dataclass
class NodeConfig:
    node_id: str
    peers: list[str]
    data_dir: str


def load_config(path: str | None = None) -> NodeConfig:
    config_path = path or os.environ.get("CONFIG_PATH", "/etc/raft/config.json")
    with open(config_path) as f:
        data = json.load(f)
    return NodeConfig(
        node_id=data["node_id"],
        peers=data["peers"],
        data_dir=data["data_dir"],
    )
