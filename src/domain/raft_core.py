# src/domain/raft_core.py
from .models import (
    Role, LogEntry, PersistentState,
    VoteRequest, VoteResponse,
    AppendRequest, AppendResponse,
)
from .interfaces import ILogRepository


class RaftCore:
    def __init__(self, log_repo: ILogRepository) -> None:
        self._repo = log_repo
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.role: Role = Role.FOLLOWER
        self.leader_id: str | None = None

    async def initialize(self) -> None:
        state = await self._repo.load()
        self.current_term = state.current_term
        self.voted_for = state.voted_for
        self.log = list(state.log)

    async def _persist(self) -> None:
        await self._repo.save(PersistentState(
            current_term=self.current_term,
            voted_for=self.voted_for,
            log=self.log,
        ))

    def _last_log_index(self) -> int:
        return self.log[-1].index if self.log else 0

    def _last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _candidate_log_up_to_date(self, last_log_index: int, last_log_term: int) -> bool:
        my_term = self._last_log_term()
        my_index = self._last_log_index()
        if last_log_term != my_term:
            return last_log_term > my_term
        return last_log_index >= my_index

    async def handle_request_vote(self, args: VoteRequest) -> VoteResponse:
        if args.term > self.current_term:
            self.current_term = args.term
            self.voted_for = None
            self.role = Role.FOLLOWER

        if args.term < self.current_term:
            return VoteResponse(term=self.current_term, vote_granted=False)

        can_vote = self.voted_for is None or self.voted_for == args.candidate_id
        log_ok = self._candidate_log_up_to_date(args.last_log_index, args.last_log_term)

        if can_vote and log_ok:
            self.voted_for = args.candidate_id
            await self._persist()
            return VoteResponse(term=self.current_term, vote_granted=True)

        return VoteResponse(term=self.current_term, vote_granted=False)

    async def handle_append_entries(self, args: AppendRequest) -> AppendResponse:
        if args.term > self.current_term:
            self.current_term = args.term
            self.voted_for = None
            self.role = Role.FOLLOWER

        if args.term < self.current_term:
            return AppendResponse(term=self.current_term, success=False)

        self.role = Role.FOLLOWER
        self.leader_id = args.leader_id

        if args.prev_log_index > 0:
            if len(self.log) < args.prev_log_index:
                return AppendResponse(term=self.current_term, success=False, reset_timer=True)
            if self.log[args.prev_log_index - 1].term != args.prev_log_term:
                return AppendResponse(term=self.current_term, success=False, reset_timer=True)

        if args.entries:
            self.log = self.log[:args.prev_log_index]
            self.log.extend(args.entries)
            await self._persist()

        if args.leader_commit > self.commit_index:
            last_index = self.log[-1].index if self.log else 0
            self.commit_index = min(args.leader_commit, last_index)

        return AppendResponse(term=self.current_term, success=True, reset_timer=True)
