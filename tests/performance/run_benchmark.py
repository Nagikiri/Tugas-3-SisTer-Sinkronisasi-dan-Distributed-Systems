import asyncio
import json
import time
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from benchmarks.load_test_scenarios import DistributedSystemBenchmark


async def main():
    print("Starting Performance Benchmark...")
    print("Make sure all nodes are running!\n")

    benchmark = DistributedSystemBenchmark(
        base_urls={
            "lock": [
                "http://localhost:8001",
                "http://localhost:8002",
                "http://localhost:8003"
            ],
            "queue": [
                "http://localhost:8011",
                "http://localhost:8012",
                "http://localhost:8013"
            ],
            "cache": [
                "http://localhost:8021",
                "http://localhost:8022",
                "http://localhost:8023"
            ]
        }
    )

    results = await benchmark.run_all(duration=20, concurrency=5)

    # Save results to JSON
    output = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "results": {name: r.summary() for name, r in results.items()}
    }

    output_path = os.path.join(os.path.dirname(__file__), "benchmark_results.json")
    with open(output_path, "w") as f:
        json.dump(output, f, indent=2)

    print(f"\nResults saved to: {output_path}")


if __name__ == "__main__":
    asyncio.run(main())