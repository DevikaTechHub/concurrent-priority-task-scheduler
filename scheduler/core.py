from __future__ import annotations

import heapq
import itertools
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Generic, Optional, TypeVar


T = TypeVar("T")


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"


@dataclass
class TaskResult(Generic[T]):
    task_id: int
    task_name: str
    status: TaskStatus
    worker_name: str
    attempts: int
    started_at: float
    finished_at: float
    value: Optional[T] = None
    error: Optional[str] = None

    @property
    def duration_ms(self) -> float:
        return (self.finished_at - self.started_at) * 1000


@dataclass(order=True)
class ScheduledTask(Generic[T]):
    priority: int
    sequence: int
    task_id: int = field(compare=False)
    name: str = field(compare=False)
    operation: Callable[[], T] = field(compare=False)
    max_retries: int = field(default=0, compare=False)
    timeout_seconds: Optional[float] = field(default=None, compare=False)
    attempts: int = field(default=0, compare=False)
    created_at: float = field(default_factory=time.time, compare=False)


@dataclass
class SchedulerMetrics:
    submitted: int = 0
    succeeded: int = 0
    failed: int = 0
    cancelled: int = 0
    timed_out: int = 0
    retried: int = 0
    total_runtime_ms: float = 0.0
    max_queue_size: int = 0

    @property
    def completed(self) -> int:
        return self.succeeded + self.failed + self.cancelled + self.timed_out

    @property
    def success_rate(self) -> float:
        if self.completed == 0:
            return 0.0
        return self.succeeded / self.completed


class ConcurrentTaskScheduler:
    """Thread-safe priority task scheduler built with locks and conditions."""

    def __init__(self, worker_count: int = 4):
        if worker_count <= 0:
            raise ValueError("worker_count must be greater than zero")

        self._worker_count = worker_count
        self._queue: list[ScheduledTask] = []
        self._results: list[TaskResult] = []
        self._metrics = SchedulerMetrics()
        self._sequence = itertools.count()
        self._task_ids = itertools.count(1)

        self._condition = threading.Condition()
        self._metrics_lock = threading.Lock()
        self._shutdown_requested = False
        self._active_tasks = 0
        self._cancelled_task_ids: set[int] = set()
        self._workers: list[threading.Thread] = []

    def start(self) -> None:
        with self._condition:
            if self._workers:
                return

            self._shutdown_requested = False
            for index in range(self._worker_count):
                worker = threading.Thread(
                    target=self._worker_loop,
                    name=f"worker-{index + 1}",
                    daemon=False,
                )
                self._workers.append(worker)
                worker.start()

    def submit(
        self,
        name: str,
        operation: Callable[[], T],
        priority: int = 5,
        max_retries: int = 0,
        timeout_seconds: Optional[float] = None,
    ) -> int:
        if not name:
            raise ValueError("task name is required")
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be greater than zero")

        task_id = next(self._task_ids)
        task = ScheduledTask(
            priority=priority,
            sequence=next(self._sequence),
            task_id=task_id,
            name=name,
            operation=operation,
            max_retries=max_retries,
            timeout_seconds=timeout_seconds,
        )

        with self._condition:
            if self._shutdown_requested:
                raise RuntimeError("cannot submit after shutdown is requested")
            heapq.heappush(self._queue, task)
            queue_size = len(self._queue)
            self._condition.notify()

        with self._metrics_lock:
            self._metrics.submitted += 1
            self._metrics.max_queue_size = max(self._metrics.max_queue_size, queue_size)

        return task_id

    def cancel(self, task_id: int) -> bool:
        with self._condition:
            if any(task.task_id == task_id for task in self._queue):
                self._cancelled_task_ids.add(task_id)
                self._condition.notify_all()
                return True
            return False

    def wait_for_completion(self) -> None:
        with self._condition:
            while self._queue or self._has_active_workers():
                self._condition.wait(timeout=0.05)

    def shutdown(self) -> None:
        with self._condition:
            self._shutdown_requested = True
            self._condition.notify_all()

        for worker in self._workers:
            worker.join()

    def results(self) -> list[TaskResult]:
        with self._metrics_lock:
            return list(self._results)

    def metrics(self) -> SchedulerMetrics:
        with self._metrics_lock:
            return SchedulerMetrics(
                submitted=self._metrics.submitted,
                succeeded=self._metrics.succeeded,
                failed=self._metrics.failed,
                retried=self._metrics.retried,
                cancelled=self._metrics.cancelled,
                timed_out=self._metrics.timed_out,
                total_runtime_ms=self._metrics.total_runtime_ms,
                max_queue_size=self._metrics.max_queue_size,
            )

    def _worker_loop(self) -> None:
        current_task: Optional[ScheduledTask] = None
        while True:
            with self._condition:
                while not self._queue and not self._shutdown_requested:
                    self._condition.wait()

                if self._shutdown_requested and not self._queue:
                    self._condition.notify_all()
                    return

                current_task = heapq.heappop(self._queue)
                if current_task.task_id in self._cancelled_task_ids:
                    self._cancelled_task_ids.remove(current_task.task_id)
                    self._record_cancelled(current_task)
                    self._condition.notify_all()
                    continue
                self._active_tasks += 1

            self._execute(current_task)
            current_task = None

            with self._condition:
                self._active_tasks -= 1
                self._condition.notify_all()

    def _execute(self, task: ScheduledTask) -> None:
        task.attempts += 1
        started_at = time.perf_counter()
        worker_name = threading.current_thread().name

        try:
            value = task.operation()
        except Exception as exc:
            finished_at = time.perf_counter()
            if task.attempts <= task.max_retries:
                self._record_retry(finished_at - started_at)
                with self._condition:
                    retry_task = ScheduledTask(
                        priority=task.priority,
                        sequence=next(self._sequence),
                        task_id=task.task_id,
                        name=task.name,
                        operation=task.operation,
                        max_retries=task.max_retries,
                        timeout_seconds=task.timeout_seconds,
                        attempts=task.attempts,
                    )
                    heapq.heappush(self._queue, retry_task)
                    self._condition.notify()
                return

            self._record_result(
                TaskResult(
                    task_id=task.task_id,
                    task_name=task.name,
                    status=TaskStatus.FAILED,
                    worker_name=worker_name,
                    attempts=task.attempts,
                    started_at=started_at,
                    finished_at=finished_at,
                    error=str(exc),
                )
            )
            return

        finished_at = time.perf_counter()
        duration = finished_at - started_at
        if task.timeout_seconds is not None and duration > task.timeout_seconds:
            self._record_result(
                TaskResult(
                    task_id=task.task_id,
                    task_name=task.name,
                    status=TaskStatus.TIMED_OUT,
                    worker_name=worker_name,
                    attempts=task.attempts,
                    started_at=started_at,
                    finished_at=finished_at,
                    value=value,
                    error=f"task exceeded timeout of {task.timeout_seconds:.3f}s",
                )
            )
            return

        self._record_result(
            TaskResult(
                task_id=task.task_id,
                task_name=task.name,
                status=TaskStatus.SUCCEEDED,
                worker_name=worker_name,
                attempts=task.attempts,
                started_at=started_at,
                finished_at=finished_at,
                value=value,
            )
        )

    def _record_retry(self, runtime_seconds: float) -> None:
        with self._metrics_lock:
            self._metrics.retried += 1
            self._metrics.total_runtime_ms += runtime_seconds * 1000

    def _record_cancelled(self, task: ScheduledTask) -> None:
        now = time.perf_counter()
        self._record_result(
            TaskResult(
                task_id=task.task_id,
                task_name=task.name,
                status=TaskStatus.CANCELLED,
                worker_name="not-started",
                attempts=task.attempts,
                started_at=now,
                finished_at=now,
                error="task cancelled before execution",
            )
        )

    def _record_result(self, result: TaskResult) -> None:
        with self._metrics_lock:
            self._results.append(result)
            self._metrics.total_runtime_ms += result.duration_ms
            if result.status == TaskStatus.SUCCEEDED:
                self._metrics.succeeded += 1
            elif result.status == TaskStatus.CANCELLED:
                self._metrics.cancelled += 1
            elif result.status == TaskStatus.TIMED_OUT:
                self._metrics.timed_out += 1
            else:
                self._metrics.failed += 1

    def _has_active_workers(self) -> bool:
        return self._active_tasks > 0
