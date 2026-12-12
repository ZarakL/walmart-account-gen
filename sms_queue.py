"""In-memory work queue for the SMS rent/verify phase, decoupled from the
login worker pool. Login workers hand a fully-authenticated account off
here and immediately move to the next account instead of blocking through
the whole rent->wait->commit cycle. A small dedicated pool of SMS-workers
drains the queue; when a rent attempt hits a stock-out or rate-limit
(pipeline.verify_phone_step returns {"outcome":"retry","retry_at":T}), the
account is rescheduled for T instead of the worker thread sleeping through
it -- so an 8-9 minute rate-limit cooldown never ties up a worker.

In-memory only, not persisted across restarts (deliberate, for now): if the
process restarts mid-run, anything still in here is simply lost, but
accounts.txt still has those accounts (only removed on final success/
permanent failure), so the next run just processes them fresh.
"""
import heapq
import itertools
import threading
import time
from collections import deque


class SmsQueue:
    def __init__(self):
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._ready = deque()
        self._delayed = []  # heap of (retry_at, seq, item)
        self._seq = itertools.count()
        self._pending = 0    # items handed to the queue but not yet mark_done()'d
        self._stopped = False

    def add(self, item):
        """First entry into the queue for this account (handed off from the
        login pool). Counts toward pending until mark_done()."""
        with self._cv:
            self._pending += 1
            self._ready.append(item)
            self._cv.notify()

    def reschedule(self, item, retry_at):
        """Account needs to wait until retry_at before its next attempt.
        Does NOT touch _pending -- it's still in flight, just not ready."""
        with self._cv:
            heapq.heappush(self._delayed, (retry_at, next(self._seq), item))
            self._cv.notify()

    def mark_done(self, item):
        """Account reached a final outcome (success, or gave up)."""
        with self._cv:
            self._pending -= 1
            self._cv.notify_all()

    def _promote_due(self):
        # caller holds the lock
        now = time.time()
        while self._delayed and self._delayed[0][0] <= now:
            _, _, item = heapq.heappop(self._delayed)
            self._ready.append(item)

    def pop_next(self, poll_interval=1.0):
        """Blocks until a ready item is available, or returns None once
        stopped AND fully drained (used by workers to know when to exit)."""
        with self._cv:
            while True:
                self._promote_due()
                if self._ready:
                    return self._ready.popleft()
                if self._stopped and self._pending == 0:
                    return None
                if self._delayed:
                    wait = max(0.05, min(poll_interval, self._delayed[0][0] - time.time()))
                else:
                    wait = poll_interval
                self._cv.wait(timeout=wait)

    def stop(self):
        """No more add() calls will happen. Workers exit once pending==0 --
        safe to call even while items are still in flight; it doesn't cut
        anything short, it just lets workers know to stop looping once the
        backlog is genuinely empty."""
        with self._cv:
            self._stopped = True
            self._cv.notify_all()

    def is_drained(self):
        with self._lock:
            return self._pending == 0

    def counts(self):
        """Live snapshot for the dashboard: how many accounts are actively
        being worked vs. parked waiting for a retry_at."""
        with self._lock:
            in_progress = self._pending - len(self._ready) - len(self._delayed)
            return {"ready": len(self._ready), "delayed": len(self._delayed),
                    "in_progress": max(0, in_progress), "pending": self._pending}


class SmsQueueWorkers:
    """Pool of dedicated SMS-phase worker threads draining an SmsQueue.
    process_fn(item) is responsible for calling queue.mark_done(item) on a
    final outcome, or queue.reschedule(item, retry_at) if it needs to wait
    and try again later -- this pool just keeps threads pulling work."""

    def __init__(self, queue, num_workers, process_fn):
        self.queue = queue
        self.num_workers = num_workers
        self.process_fn = process_fn
        self._threads = []

    def start(self):
        for _ in range(self.num_workers):
            t = threading.Thread(target=self._run, daemon=True)
            t.start()
            self._threads.append(t)

    def _run(self):
        while True:
            item = self.queue.pop_next()
            if item is None:
                return
            try:
                self.process_fn(item)
            except Exception:
                # process_fn should handle its own errors internally (see
                # pipeline.verify_phone_step's own try/except), but if
                # something still escapes here, mark it done rather than
                # silently leaking a permanently "pending" item.
                self.queue.mark_done(item)

    def join(self):
        for t in self._threads:
            t.join()
