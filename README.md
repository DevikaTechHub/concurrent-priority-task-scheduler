# Concurrent Priority Task Scheduler

A Python project that demonstrates practical concurrency through a thread-safe priority task scheduler. It uses worker threads, locks, condition variables, a synchronized priority queue, retry handling, graceful shutdown, and execution metrics.

## Problem Statement

Backend systems often need to process many independent jobs at the same time. Some jobs are more important than others, some fail temporarily, and shared state must be protected so workers do not corrupt data while running concurrently.

This project solves that problem by accepting tasks, ordering them by priority, and executing them across multiple worker threads.

## Features

- Priority-based task execution using `heapq`
- Multi-threaded worker pool using `threading.Thread`
- Synchronization with `threading.Condition`
- Shared metrics protected with `threading.Lock`
- Retry support for transient failures
- Pending task cancellation by task id
- Timeout detection for tasks that exceed an allowed runtime
- Graceful shutdown after all queued and active tasks complete
- Benchmark CLI that compares concurrent runtime with estimated serial runtime
- Unit tests for task completion, retry behavior, and parallel execution

## Project Structure

```text
concurrent-task-scheduler/
  scheduler/
    __init__.py
    cli.py
    core.py
    demo.py
  tests/
    test_scheduler.py
  .gitignore
  pyproject.toml
  README.md
```

## How To Run

Run the demo:

```bash
python -m scheduler.demo
```

Run the benchmark CLI:

```bash
python -m scheduler.cli --workers 4 --tasks 20 --show-results
```

Run a benchmark that demonstrates cancellation and timeout handling:

```bash
python -m scheduler.cli --workers 4 --tasks 20 --cancel-every 6 --timeout-every 5 --show-results
```

Run tests:

```bash
python -m unittest discover -s tests -v
```

## Example Benchmark Output

```text
Concurrent Priority Task Scheduler
==================================
workers=4
submitted=20
succeeded=20
failed=0
cancelled=0
timed_out=0
retried=2
success_rate=100%
max_queue_size=20
concurrent_runtime=0.735s
estimated_serial_runtime=2.743s
estimated_speedup=3.73x
average_task_runtime=129.4ms
```

## Design Notes

The scheduler stores submitted tasks in a heap-based priority queue. Worker threads wait on a condition variable until work is available. When a task is submitted, the scheduler notifies one waiting worker. Active task tracking ensures `wait_for_completion()` returns only after both queued and currently running tasks are finished.

Metrics and results are shared across threads, so writes are guarded by a lock. Failed tasks can be requeued up to their retry limit with the same priority.

Cancellation is supported for tasks that are still pending in the queue. Running threads are not forcibly killed, because stopping a thread in the middle of execution can leave shared state inconsistent. Timeout handling records tasks that exceed their configured runtime limit after execution completes.

## Resume Bullet

Built a multi-threaded priority task scheduler in Python using worker threads, locks, condition variables, and priority queues to execute concurrent tasks safely, support retries, task cancellation, timeout detection, graceful shutdown, thread-safe metrics, and benchmarked faster completion than serial execution.
