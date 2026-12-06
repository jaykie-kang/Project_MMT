"""Retry Scheduler: kết nối lại peer mong muốn nhưng chưa có TCP, với Exponential Backoff + Jitter.

T_n = min(T_max, T_0 * 2^n); strategy: fixed | exp | exp_jitter (jitter: ngẫu nhiên trong [T_n/2, T_n]).
"""
import random
import time


class RetryScheduler:
    def __init__(self, strategy="exp_jitter", t0=1.0, tmax=30.0):
        self.strategy, self.t0, self.tmax = strategy, t0, tmax
        self.state: dict[str, list] = {}          # peer -> [attempt, next_at]
        self.total_attempts = 0

    def delay(self, n: int) -> float:
        if self.strategy == "fixed":
            return self.t0
        d = min(self.tmax, self.t0 * (2 ** n))
        return random.uniform(d / 2, d) if self.strategy == "exp_jitter" else d

    def reset(self, peer: str):
        self.state.pop(peer, None)

    def due(self, peers):
        """Trả về các peer đến hạn thử kết nối và lên lịch lần kế tiếp."""
        now, out = time.monotonic(), []
        for p in peers:
            n, nxt = self.state.get(p, [0, 0.0])
            if now >= nxt:
                out.append(p)
                self.total_attempts += 1
                self.state[p] = [n + 1, now + self.delay(n)]
        return out
