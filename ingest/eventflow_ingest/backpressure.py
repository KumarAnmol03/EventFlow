"""Admission control: a fixed number of batches in flight, the rest refused at once with 429.

Why refuse instead of queueing: a queue in front of a saturated database only grows latency until
clients time out. A timeout is ambiguous, so the client resends, and the load doubles. A fast 429
tells the agent to back off while its durable spool absorbs the backlog.
"""


class InflightLimiter:
    """Not thread-safe, and doesn't need to be: asyncio runs one coroutine at a time, and there is
    no `await` between the check and the increment."""

    def __init__(self, limit: int):
        self.limit = limit
        self.active = 0

    def try_acquire(self) -> bool:
        if self.active >= self.limit:
            return False
        self.active += 1
        return True

    def release(self) -> None:
        self.active -= 1
