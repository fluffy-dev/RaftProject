# src/api/dependencies.py
from src.application.raft_node import RaftNode

_node: RaftNode | None = None


def set_node(node: RaftNode) -> None:
    global _node
    _node = node


def get_node() -> RaftNode:
    assert _node is not None, "RaftNode not initialized"
    return _node
