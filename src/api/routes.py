# src/api/routes.py
from typing import Any
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import RedirectResponse
from src.domain.models import VoteRequest, VoteResponse, AppendRequest, AppendResponse, Role
from src.application.raft_node import RaftNode
from src.api.dependencies import get_node

router = APIRouter()


@router.post("/raft/request_vote", response_model=VoteResponse)
async def request_vote(args: VoteRequest, node: RaftNode = Depends(get_node)):
    return await node.handle_request_vote(args)


@router.post("/raft/append_entries", response_model=AppendResponse)
async def append_entries(args: AppendRequest, node: RaftNode = Depends(get_node)):
    return await node.handle_append_entries(args)


@router.get("/data/{key}")
async def read_data(key: str, node: RaftNode = Depends(get_node)):
    value = await node.client_read(key)
    if value is None:
        raise HTTPException(status_code=404, detail="key not found")
    return {"key": key, "value": value}


@router.post("/data/{key}")
async def write_data(key: str, body: dict[str, Any], node: RaftNode = Depends(get_node)):
    try:
        await node.client_write(key, body.get("value"))
    except ValueError:
        leader = node._core.leader_id
        if leader:
            return RedirectResponse(url=f"http://{leader}:8000/data/{key}", status_code=307)
        raise HTTPException(status_code=503, detail="no leader elected yet")
    return {"key": key, "status": "committed"}


@router.get("/health")
async def health(node: RaftNode = Depends(get_node)):
    return {"status": "ok", "role": node._core.role, "node_id": node._config.node_id}
