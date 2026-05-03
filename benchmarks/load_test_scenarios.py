import asyncio
import time
import random
import json
import statistics
import urllib.request
import urllib.error
from typing import List, Dict

try:
    from locust import HttpUser, task, between, events
    LOCUST_AVAILABLE = True
except ImportError:
    LOCUST_AVAILABLE = False


# ── Locust Load Test Users ────────────────────────────────────────────────────

if LOCUST_AVAILABLE:
    class LockManagerUser(HttpUser):
        """Simulate client yang menggunakan lock manager."""
        wait_time = between(0.01, 0.1)
        host = "http://localhost:8001"

        @task(3)
        def health_check(self):
            self.client.get("/api/health")

        @task(5)
        def get_state(self):
            self.client.get("/api/state")

        @task(2)
        def get_metrics(self):
            self.client.get("/api/metrics")

    class QueueUser(HttpUser):
        """Simulate producer dan consumer."""
        wait_time = between(0.005, 0.05)
        host = "http://localhost:8011"

        @task(4)
        def health_check(self):
            self.client.get("/api/health")

        @task(6)
        def get_state(self):
            self.client.get("/api/state")

    class CacheUser(HttpUser):
        """Simulate cache read/write."""
        wait_time = between(0.001, 0.01)
        host = "http://localhost:8021"

        @task(7)
        def health_check(self):
            self.client.get("/api/health")

        @task(3)
        def get_metrics(self):
            self.client.get("/api/metrics")


# ── Standalone Async Benchmark ────────────────────────────────────────────────

class BenchmarkResult:
    def __init__(self, name: str):
        self.name = name
        self.latencies: List[float] = []
        self.errors: int = 0
        self.start_time: float = 0
        self.end_time: float = 0

    def record(self, latency: float):
        self.latencies.append(latency)

    def record_error(self):
        self.errors += 1

    @property
    def throughput(self) -> float:
        duration = self.end_time - self.start_time
        return len(self.latencies) / duration if duration > 0 else 0

    @property
    def avg_latency(self) -> float:
        return statistics.mean(self.latencies) if self.latencies else 0

    @property
    def p95_latency(self) -> float:
        if len(self.latencies) < 20:
            return 0
        sorted_l = sorted(self.latencies)
        return sorted_l[int(len(sorted_l) * 0.95)]

    @property
    def p99_latency(self) -> float:
        if len(self.latencies) < 100:
            return 0
        sorted_l = sorted(self.latencies)
        return sorted_l[int(len(sorted_l) * 0.99)]

    def summary(self) -> dict:
        return {
            "name": self.name,
            "total_requests": len(self.latencies),
            "errors": self.errors,
            "error_rate": self.errors / max(1, len(self.latencies) + self.errors),
            "throughput_rps": round(self.throughput, 2),
            "latency_ms": {
                "avg": round(self.avg_latency * 1000, 2),
                "min": round(min(self.latencies) * 1000, 2) if self.latencies else 0,
                "max": round(max(self.latencies) * 1000, 2) if self.latencies else 0,
                "p95": round(self.p95_latency * 1000, 2),
                "p99": round(self.p99_latency * 1000, 2),
            }
        }


class DistributedSystemBenchmark:
    """
    Comprehensive benchmark untuk Distributed Sync System.
    Mengukur throughput, latency, dan scalability.
    """

    def __init__(self, base_urls: Dict[str, List[str]]):
        self.urls = base_urls

    async def run_all(self, duration: int = 30, concurrency: int = 10) -> Dict:
        print(f"\n{'='*60}")
        print(f"Distributed System Benchmark")
        print(f"Duration: {duration}s | Concurrency: {concurrency}")
        print(f"{'='*60}\n")

        results = {}

        results["health_check"] = await self.benchmark_health_checks(duration, concurrency)
        self._print_result(results["health_check"])

        results["state_fetch"] = await self.benchmark_state_fetch(duration, concurrency)
        self._print_result(results["state_fetch"])

        results["metrics_fetch"] = await self.benchmark_metrics_fetch(duration // 2, concurrency)
        self._print_result(results["metrics_fetch"])

        results["message_passing"] = await self.benchmark_message_passing(duration, concurrency)
        self._print_result(results["message_passing"])

        self._print_summary(results)
        return results

    async def benchmark_health_checks(
        self,
        duration: int,
        concurrency: int
    ) -> BenchmarkResult:
        result = BenchmarkResult("Health Check Throughput")
        urls = self.urls.get("lock", ["http://localhost:8001"])
        result.start_time = time.time()
        deadline = result.start_time + duration

        async def worker():
            while time.time() < deadline:
                url = random.choice(urls) + "/api/health"
                t0 = time.time()
                try:
                    resp = urllib.request.urlopen(url, timeout=2)
                    latency = time.time() - t0
                    if resp.status == 200:
                        result.record(latency)
                    else:
                        result.record_error()
                except Exception:
                    result.record_error()
                await asyncio.sleep(0.001)

        workers = [asyncio.create_task(worker()) for _ in range(concurrency)]
        await asyncio.gather(*workers, return_exceptions=True)
        result.end_time = time.time()
        return result

    async def benchmark_state_fetch(
        self,
        duration: int,
        concurrency: int
    ) -> BenchmarkResult:
        result = BenchmarkResult("State Fetch Latency")
        all_urls = (
            self.urls.get("lock", []) +
            self.urls.get("queue", []) +
            self.urls.get("cache", [])
        )
        if not all_urls:
            all_urls = ["http://localhost:8001"]

        result.start_time = time.time()
        deadline = result.start_time + duration

        async def worker():
            while time.time() < deadline:
                url = random.choice(all_urls) + "/api/state"
                t0 = time.time()
                try:
                    resp = urllib.request.urlopen(url, timeout=2)
                    if resp.status == 200:
                        result.record(time.time() - t0)
                    else:
                        result.record_error()
                except Exception:
                    result.record_error()
                await asyncio.sleep(0.01)

        workers = [asyncio.create_task(worker()) for _ in range(min(concurrency, 5))]
        await asyncio.gather(*workers, return_exceptions=True)
        result.end_time = time.time()
        return result

    async def benchmark_metrics_fetch(
        self,
        duration: int,
        concurrency: int
    ) -> BenchmarkResult:
        result = BenchmarkResult("Metrics Fetch")
        urls = self.urls.get("lock", ["http://localhost:8001"])
        result.start_time = time.time()
        deadline = result.start_time + duration

        async def worker():
            while time.time() < deadline:
                url = random.choice(urls) + "/api/metrics"
                t0 = time.time()
                try:
                    resp = urllib.request.urlopen(url, timeout=2)
                    if resp.status == 200:
                        result.record(time.time() - t0)
                    else:
                        result.record_error()
                except Exception:
                    result.record_error()
                await asyncio.sleep(0.05)

        workers = [asyncio.create_task(worker()) for _ in range(concurrency // 2)]
        await asyncio.gather(*workers, return_exceptions=True)
        result.end_time = time.time()
        return result

    async def benchmark_message_passing(
        self,
        duration: int,
        concurrency: int
    ) -> BenchmarkResult:
        result = BenchmarkResult("Message Passing")
        urls = self.urls.get("lock", ["http://localhost:8001"])
        result.start_time = time.time()
        deadline = result.start_time + duration

        async def worker():
            import uuid as _uuid
            while time.time() < deadline:
                url = random.choice(urls) + "/api/message"
                payload = json.dumps({
                    "type": "heartbeat",
                    "sender_id": "benchmark_client",
                    "msg_id": str(_uuid.uuid4()),
                    "timestamp": time.time(),
                    "term": 0,
                    "payload": {"timestamp": time.time()}
                }).encode("utf-8")
                t0 = time.time()
                try:
                    req = urllib.request.Request(
                        url,
                        data=payload,
                        headers={"Content-Type": "application/json"},
                        method="POST"
                    )
                    resp = urllib.request.urlopen(req, timeout=2)
                    if resp.status == 200:
                        result.record(time.time() - t0)
                    else:
                        result.record_error()
                except Exception:
                    result.record_error()
                await asyncio.sleep(0.001)

        workers = [asyncio.create_task(worker()) for _ in range(concurrency)]
        await asyncio.gather(*workers, return_exceptions=True)
        result.end_time = time.time()
        return result

    def _print_result(self, result: BenchmarkResult):
        s = result.summary()
        print(f"📊 {s['name']}")
        print(f"   Requests: {s['total_requests']} | Errors: {s['errors']} ({s['error_rate']:.1%})")
        print(f"   Throughput: {s['throughput_rps']} req/s")
        lat = s['latency_ms']
        print(f"   Latency (ms): avg={lat['avg']} min={lat['min']} max={lat['max']} p95={lat['p95']}")
        print()

    def _print_summary(self, results: dict):
        print(f"\n{'='*60}")
        print("BENCHMARK SUMMARY")
        print(f"{'='*60}")
        total_requests = sum(r.summary()["total_requests"] for r in results.values())
        total_errors = sum(r.summary()["errors"] for r in results.values())
        print(f"Total requests:  {total_requests}")
        print(f"Total errors:    {total_errors} ({total_errors/max(1,total_requests):.1%})")
        print(f"{'='*60}\n")


async def run_standalone_benchmark():
    benchmark = DistributedSystemBenchmark(
        base_urls={
            "lock": ["http://localhost:8001", "http://localhost:8002", "http://localhost:8003"],
            "queue": ["http://localhost:8011", "http://localhost:8012", "http://localhost:8013"],
            "cache": ["http://localhost:8021", "http://localhost:8022", "http://localhost:8023"]
        }
    )
    await benchmark.run_all(duration=30, concurrency=10)


if __name__ == "__main__":
    asyncio.run(run_standalone_benchmark())