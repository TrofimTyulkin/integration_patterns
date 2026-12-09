import logging
import time

log = logging.getLogger("Предохранитель")


class CircuitBreaker:
    """Если склад несколько раз подряд не ответил, перестаем к нему ходить на open_seconds секунд"""

    def __init__(self, max_failures, open_seconds):
        self.max_failures = max_failures
        self.open_seconds = open_seconds
        self.failures = 0
        self.opened_at = None  # None - цепь замкнута, к складу ходим

    def allow(self):
        if self.opened_at is None:
            return True
        # время вышло - пропускаем запрос на пробу, если он не пройдет цепь снова разомкнется
        return time.monotonic() - self.opened_at >= self.open_seconds

    def success(self):
        if self.opened_at is not None:
            log.info("Склад снова отвечает, цепь замкнута")
        self.failures = 0
        self.opened_at = None

    def failure(self):
        self.failures += 1
        if self.failures >= self.max_failures:
            log.warning("Склад не отвечает %d раз подряд, не обращаемся к нему %d с", self.failures, self.open_seconds)
            self.opened_at = time.monotonic()

    def wait_time(self):
        return max(0, self.open_seconds - (time.monotonic() - self.opened_at))
