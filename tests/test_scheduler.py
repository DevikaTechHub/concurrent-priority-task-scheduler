import time
import unittest

from scheduler import ConcurrentTaskScheduler, TaskStatus
from scheduler.cli import estimate_serial_runtime, run_concurrent


class ConcurrentTaskSchedulerTests(unittest.TestCase):
    def test_runs_all_submitted_tasks(self):
        scheduler = ConcurrentTaskScheduler(worker_count=3)
        scheduler.start()

        for index in range(10):
            scheduler.submit(f"task-{index}", lambda value=index: value, priority=index)

        scheduler.wait_for_completion()
        scheduler.shutdown()

        results = scheduler.results()
        metrics = scheduler.metrics()
        self.assertEqual(len(results), 10)
        self.assertEqual(metrics.submitted, 10)
        self.assertEqual(metrics.succeeded, 10)
        self.assertEqual(metrics.failed, 0)

    def test_retries_transient_failure(self):
        attempts = {"count": 0}

        def flaky_task():
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("first attempt failed")
            return "ok"

        scheduler = ConcurrentTaskScheduler(worker_count=2)
        scheduler.start()
        scheduler.submit("flaky", flaky_task, priority=1, max_retries=1)

        scheduler.wait_for_completion()
        scheduler.shutdown()

        metrics = scheduler.metrics()
        self.assertEqual(attempts["count"], 2)
        self.assertEqual(metrics.retried, 1)
        self.assertEqual(metrics.succeeded, 1)
        self.assertEqual(metrics.failed, 0)

    def test_parallel_execution_is_faster_than_serial_sleep(self):
        scheduler = ConcurrentTaskScheduler(worker_count=4)
        scheduler.start()
        start = time.perf_counter()

        for index in range(4):
            scheduler.submit(f"sleep-{index}", lambda: time.sleep(0.2), priority=1)

        scheduler.wait_for_completion()
        scheduler.shutdown()
        elapsed = time.perf_counter() - start

        self.assertLess(elapsed, 0.45)
        self.assertEqual(scheduler.metrics().succeeded, 4)

    def test_cli_benchmark_reports_speedup_inputs(self):
        elapsed, metrics, results = run_concurrent(
            workers=4,
            task_count=8,
            min_sleep=0.01,
            max_sleep=0.02,
            seed=1,
            timeout_every=0,
            cancel_every=0,
        )
        serial_estimate = estimate_serial_runtime(8, 0.01, 0.02, seed=1)

        self.assertEqual(metrics.submitted, 8)
        self.assertEqual(metrics.succeeded, 8)
        self.assertGreater(metrics.retried, 0)
        self.assertEqual(len(results), 8)
        self.assertGreater(serial_estimate, elapsed)

    def test_cancels_pending_task_before_execution(self):
        scheduler = ConcurrentTaskScheduler(worker_count=1)
        task_id = scheduler.submit("cancel-me", lambda: "should-not-run", priority=1)

        cancelled = scheduler.cancel(task_id)
        scheduler.start()
        scheduler.wait_for_completion()
        scheduler.shutdown()

        results = scheduler.results()
        metrics = scheduler.metrics()
        self.assertTrue(cancelled)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].status, TaskStatus.CANCELLED)
        self.assertEqual(metrics.cancelled, 1)
        self.assertEqual(metrics.succeeded, 0)

    def test_marks_task_as_timed_out(self):
        scheduler = ConcurrentTaskScheduler(worker_count=1)
        scheduler.start()
        scheduler.submit("slow", lambda: time.sleep(0.05), priority=1, timeout_seconds=0.01)

        scheduler.wait_for_completion()
        scheduler.shutdown()

        results = scheduler.results()
        metrics = scheduler.metrics()
        self.assertEqual(results[0].status, TaskStatus.TIMED_OUT)
        self.assertEqual(metrics.timed_out, 1)
        self.assertEqual(metrics.succeeded, 0)


if __name__ == "__main__":
    unittest.main()
