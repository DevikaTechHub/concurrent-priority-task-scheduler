from __future__ import annotations

import argparse
import random
import time
from statistics import mean

from scheduler import ConcurrentTaskScheduler


def make_task(task_id: int, duration: float, fail_once: bool = False):
    state = {"attempts": 0}

    def run() -> str:
        state["attempts"] += 1
        time.sleep(duration)
        if fail_once and state["attempts"] == 1:
            raise RuntimeError(f"temporary failure in task {task_id}")
        return f"task-{task_id}-done"

    return run


def run_concurrent(
    workers: int,
    task_count: int,
    min_sleep: float,
    max_sleep: float,
    seed: int,
    timeout_every: int = 0,
    cancel_every: int = 0,
) -> tuple[float, object, list]:
    random.seed(seed)
    scheduler = ConcurrentTaskScheduler(worker_count=workers)

    task_ids = []
    for task_id in range(1, task_count + 1):
        duration = random.uniform(min_sleep, max_sleep)
        priority = random.randint(1, 10)
        fail_once = task_id % 7 == 0
        timeout_seconds = None
        if timeout_every and task_id % timeout_every == 0:
            timeout_seconds = max(min_sleep / 2, 0.001)
        task = make_task(task_id, duration, fail_once=fail_once)
        submitted_id = scheduler.submit(
            name=f"task-{task_id}",
            operation=task,
            priority=priority,
            max_retries=1 if fail_once else 0,
            timeout_seconds=timeout_seconds,
        )
        task_ids.append((task_id, submitted_id))

    if cancel_every:
        for task_number, submitted_id in task_ids:
            if task_number % cancel_every == 0:
                scheduler.cancel(submitted_id)

    scheduler.start()
    started = time.perf_counter()
    scheduler.wait_for_completion()
    elapsed = time.perf_counter() - started
    scheduler.shutdown()
    return elapsed, scheduler.metrics(), scheduler.results()


def estimate_serial_runtime(task_count: int, min_sleep: float, max_sleep: float, seed: int) -> float:
    random.seed(seed)
    total = 0.0
    for task_id in range(1, task_count + 1):
        duration = random.uniform(min_sleep, max_sleep)
        random.randint(1, 10)
        total += duration
        if task_id % 7 == 0:
            total += duration
    return total


def print_summary(workers: int, elapsed: float, serial_estimate: float, metrics, results: list, show_results: bool) -> None:
    durations = [result.duration_ms for result in results]
    speedup = serial_estimate / elapsed if elapsed else 0

    print("Concurrent Priority Task Scheduler")
    print("==================================")
    print(f"workers={workers}")
    print(f"submitted={metrics.submitted}")
    print(f"succeeded={metrics.succeeded}")
    print(f"failed={metrics.failed}")
    print(f"cancelled={metrics.cancelled}")
    print(f"timed_out={metrics.timed_out}")
    print(f"retried={metrics.retried}")
    print(f"success_rate={metrics.success_rate:.0%}")
    print(f"max_queue_size={metrics.max_queue_size}")
    print(f"concurrent_runtime={elapsed:.3f}s")
    print(f"estimated_serial_runtime={serial_estimate:.3f}s")
    print(f"estimated_speedup={speedup:.2f}x")
    if durations:
        print(f"average_task_runtime={mean(durations):.1f}ms")

    if show_results:
        print("\nResults")
        print("-------")
        for result in sorted(results, key=lambda item: item.finished_at):
            print(
                f"{result.task_name:10} | {result.status.value:9} | "
                f"{result.worker_name:8} | attempts={result.attempts} | "
                f"{result.duration_ms:.1f} ms"
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run a multi-threaded priority task scheduler benchmark.")
    parser.add_argument("--workers", type=int, default=4, help="Number of worker threads.")
    parser.add_argument("--tasks", type=int, default=20, help="Number of simulated tasks.")
    parser.add_argument("--min-sleep", type=float, default=0.05, help="Minimum task duration in seconds.")
    parser.add_argument("--max-sleep", type=float, default=0.2, help="Maximum task duration in seconds.")
    parser.add_argument("--seed", type=int, default=7, help="Random seed for reproducible runs.")
    parser.add_argument("--timeout-every", type=int, default=0, help="Mark every Nth task with a short timeout.")
    parser.add_argument("--cancel-every", type=int, default=0, help="Cancel every Nth task before workers start.")
    parser.add_argument("--show-results", action="store_true", help="Print every task result.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.tasks <= 0:
        raise SystemExit("--tasks must be greater than zero")
    if args.workers <= 0:
        raise SystemExit("--workers must be greater than zero")
    if args.min_sleep < 0 or args.max_sleep < args.min_sleep:
        raise SystemExit("--max-sleep must be greater than or equal to --min-sleep")
    if args.timeout_every < 0 or args.cancel_every < 0:
        raise SystemExit("--timeout-every and --cancel-every cannot be negative")

    elapsed, metrics, results = run_concurrent(
        workers=args.workers,
        task_count=args.tasks,
        min_sleep=args.min_sleep,
        max_sleep=args.max_sleep,
        seed=args.seed,
        timeout_every=args.timeout_every,
        cancel_every=args.cancel_every,
    )
    serial_estimate = estimate_serial_runtime(args.tasks, args.min_sleep, args.max_sleep, args.seed)
    print_summary(args.workers, elapsed, serial_estimate, metrics, results, args.show_results)


if __name__ == "__main__":
    main()
