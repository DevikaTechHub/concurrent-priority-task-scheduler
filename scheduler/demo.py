from __future__ import annotations

import random
import time

from scheduler import ConcurrentTaskScheduler


def simulated_work(task_id: int, fail_once: bool = False):
    state = {"attempts": 0}

    def run() -> str:
        state["attempts"] += 1
        time.sleep(random.uniform(0.05, 0.2))
        if fail_once and state["attempts"] == 1:
            raise RuntimeError(f"temporary failure in task {task_id}")
        return f"processed item {task_id}"

    return run


def main() -> None:
    random.seed(7)
    scheduler = ConcurrentTaskScheduler(worker_count=4)
    scheduler.start()

    scheduler.submit("high-priority-user-request", simulated_work(1), priority=1)
    scheduler.submit("database-cleanup", simulated_work(2), priority=5)
    scheduler.submit("report-generation", simulated_work(3, fail_once=True), priority=3, max_retries=1)
    scheduler.submit("cache-refresh", simulated_work(4), priority=2)
    scheduler.submit("low-priority-audit", simulated_work(5), priority=8)
    scheduler.submit("feature-extraction", simulated_work(6, fail_once=True), priority=2, max_retries=1)

    scheduler.wait_for_completion()
    scheduler.shutdown()

    print("Task Results")
    print("------------")
    for result in scheduler.results():
        print(
            f"{result.task_name:28} | {result.status.value:9} | "
            f"{result.worker_name:8} | attempts={result.attempts} | "
            f"duration={result.duration_ms:.1f} ms"
        )

    metrics = scheduler.metrics()
    print("\nMetrics")
    print("-------")
    print(f"submitted={metrics.submitted}")
    print(f"succeeded={metrics.succeeded}")
    print(f"failed={metrics.failed}")
    print(f"retried={metrics.retried}")
    print(f"success_rate={metrics.success_rate:.0%}")
    print(f"max_queue_size={metrics.max_queue_size}")
    print(f"total_runtime_ms={metrics.total_runtime_ms:.1f}")


if __name__ == "__main__":
    main()
