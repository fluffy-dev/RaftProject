# src/main.py
from contextlib import asynccontextmanager
from fastapi import FastAPI
from src.infrastructure.config import load_config
from src.infrastructure.log_repository import JsonLogRepository
from src.infrastructure.state_machine import JsonStateMachine
from src.infrastructure.peer_client import HttpPeerClient
from src.domain.raft_core import RaftCore
from src.application.raft_node import RaftNode
from src.api.routes import router
from src.api.dependencies import set_node


@asynccontextmanager
async def lifespan(app: FastAPI):
    config = load_config()
    log_repo = JsonLogRepository(config.data_dir)
    state_machine = JsonStateMachine(config.data_dir)
    await state_machine._load()
    peer_client = HttpPeerClient()

    core = RaftCore(log_repo)
    await core.initialize()

    node = RaftNode(core, state_machine, peer_client, config)
    set_node(node)
    node.start()

    yield

    await node.stop()
    await peer_client.close()


app = FastAPI(title="RaftNode", lifespan=lifespan)
app.include_router(router)
