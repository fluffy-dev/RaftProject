# src/application/raft_node.py
import asyncio
import random
from typing import Any
from src.domain.models import Role, LogEntry, VoteRequest, VoteResponse, AppendRequest, AppendResponse
from src.domain.raft_core import RaftCore
from src.domain.interfaces import IStateMachine, IPeerClient
from src.infrastructure.config import NodeConfig

_ELECTION_MIN = 0.150
_ELECTION_MAX = 0.300
_HEARTBEAT_INTERVAL = 0.050


class RaftNode:
    def __init__(
        self,
        core: RaftCore,
        state_machine: IStateMachine,
        peer_client: IPeerClient,
        config: NodeConfig,
    ) -> None:
        self._core = core
        self._sm = state_machine
        self._peer_client = peer_client
        self._config = config
        self._lock = asyncio.Lock()
        self._election_event = asyncio.Event()
        self._commit_event = asyncio.Event()
        self._next_index: dict[str, int] = {}
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._election_loop()),
            asyncio.create_task(self._apply_loop()),
        ]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def handle_request_vote(self, args: VoteRequest) -> VoteResponse:
        async with self._lock:
            return await self._core.handle_request_vote(args)

    async def handle_append_entries(self, args: AppendRequest) -> AppendResponse:
        async with self._lock:
            resp = await self._core.handle_append_entries(args)
            if resp.reset_timer:
                self._election_event.set()
            return resp

    async def client_read(self, key: str) -> Any:
        return await self._sm.get(key)

    async def client_write(self, key: str, value: Any) -> None:
        async with self._lock:
            if self._core.role != Role.LEADER:
                raise ValueError(f"not the leader, redirect to {self._core.leader_id}")
            index = (self._core.log[-1].index + 1) if self._core.log else 1
            entry = LogEntry(
                term=self._core.current_term, index=index, command={"key": key, "value": value}
            )
            self._core.log.append(entry)
            await self._core._persist()
        await self._wait_for_commit(index)

    async def _wait_for_commit(self, index: int) -> None:
        while True:
            async with self._lock:
                if self._core.last_applied >= index:
                    return
                self._commit_event.clear()
            await asyncio.wait_for(self._commit_event.wait(), timeout=5.0)

    async def _election_loop(self) -> None:
        while True:
            timeout = random.uniform(_ELECTION_MIN, _ELECTION_MAX)
            self._election_event.clear()
            try:
                await asyncio.wait_for(self._election_event.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                await self._start_election()

    async def _start_election(self) -> None:
        async with self._lock:
            self._core.current_term += 1
            self._core.role = Role.CANDIDATE
            self._core.voted_for = self._config.node_id
            term = self._core.current_term
            last_index = self._core._last_log_index()
            last_term = self._core._last_log_term()
            await self._core._persist()

        args = VoteRequest(
            term=term, candidate_id=self._config.node_id,
            last_log_index=last_index, last_log_term=last_term,
        )
        responses = await asyncio.gather(
            *[self._peer_client.request_vote(p, args) for p in self._config.peers],
            return_exceptions=True,
        )

        votes = 1
        for r in responses:
            if isinstance(r, Exception):
                continue
            async with self._lock:
                if r.term > self._core.current_term:
                    self._core.current_term = r.term
                    self._core.role = Role.FOLLOWER
                    return
            if r.vote_granted:
                votes += 1

        majority = (len(self._config.peers) + 1) // 2 + 1
        async with self._lock:
            if votes >= majority and self._core.role == Role.CANDIDATE:
                self._core.role = Role.LEADER
                for p in self._config.peers:
                    self._next_index[p] = self._core._last_log_index() + 1
                self._tasks.append(asyncio.create_task(self._heartbeat_loop()))

    async def _heartbeat_loop(self) -> None:
        while True:
            async with self._lock:
                if self._core.role != Role.LEADER:
                    return
            await self._send_heartbeats()
            self._election_event.set()
            await asyncio.sleep(_HEARTBEAT_INTERVAL)

    async def _send_heartbeats(self) -> None:
        async with self._lock:
            term = self._core.current_term
            leader_commit = self._core.commit_index
            peers_snapshot: dict[str, tuple[int, int, list[LogEntry]]] = {}
            for peer in self._config.peers:
                next_idx = self._next_index.get(peer, 1)
                prev_idx = next_idx - 1
                prev_term = self._core.log[prev_idx - 1].term if prev_idx > 0 and self._core.log else 0
                peers_snapshot[peer] = (prev_idx, prev_term, list(self._core.log[next_idx - 1:]))

        results = await asyncio.gather(
            *[
                self._peer_client.append_entries(
                    peer,
                    AppendRequest(
                        term=term, leader_id=self._config.node_id,
                        prev_log_index=prev_idx, prev_log_term=prev_term,
                        entries=entries, leader_commit=leader_commit,
                    ),
                )
                for peer, (prev_idx, prev_term, entries) in peers_snapshot.items()
            ],
            return_exceptions=True,
        )

        async with self._lock:
            peers = list(peers_snapshot.keys())
            for peer, result in zip(peers, results):
                if isinstance(result, Exception):
                    continue
                if result.term > self._core.current_term:
                    self._core.current_term = result.term
                    self._core.role = Role.FOLLOWER
                    return
                if result.success:
                    sent = peers_snapshot[peer][2]
                    if sent:
                        self._next_index[peer] = sent[-1].index + 1
                    self._advance_commit_index()
                else:
                    self._next_index[peer] = max(1, self._next_index.get(peer, 1) - 1)

    def _advance_commit_index(self) -> None:
        for idx in range(len(self._core.log), self._core.commit_index, -1):
            entry = self._core.log[idx - 1]
            if entry.term != self._core.current_term:
                continue
            replicated = 1 + sum(
                1 for p in self._config.peers if self._next_index.get(p, 1) > idx
            )
            majority = (len(self._config.peers) + 1) // 2 + 1
            if replicated >= majority:
                self._core.commit_index = idx
                self._commit_event.set()
                break

    async def _apply_loop(self) -> None:
        while True:
            await asyncio.sleep(0.01)
            async with self._lock:
                while self._core.commit_index > self._core.last_applied:
                    self._core.last_applied += 1
                    entry = self._core.log[self._core.last_applied - 1]
                    await self._sm.apply(entry.command)
                    self._commit_event.set()
