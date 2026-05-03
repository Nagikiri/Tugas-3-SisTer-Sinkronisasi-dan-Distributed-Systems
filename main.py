import asyncio
import signal
import sys
import os
import logging

import structlog
from rich.console import Console
from rich.panel import Panel
from rich.text import Text

from src.utils.config import config
from src.nodes.lock_manager import DistributedLockManager
from src.nodes.queue_node import DistributedQueue
from src.nodes.cache_node import DistributedCache

# ── Logging Setup ─────────────────────────────────────────────────────────────
structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="ISO"),
        structlog.stdlib.add_log_level,
        structlog.dev.ConsoleRenderer(colors=True)
        if os.getenv("LOG_FORMAT", "text") != "json"
        else structlog.processors.JSONRenderer()
    ],
    wrapper_class=structlog.make_filtering_bound_logger(
        getattr(logging, config.log_level.upper(), logging.INFO)
    ),
    logger_factory=structlog.PrintLoggerFactory()
)

console = Console()
logger = structlog.get_logger(__name__)


def print_banner():
    """Print startup banner."""
    banner = Text()
    banner.append("Distributed Sync System\n", style="bold cyan")
    banner.append(f"Node ID:   {config.node.node_id}\n", style="green")
    banner.append(f"Node Type: {config.node.node_type}\n", style="green")
    banner.append(f"Address:   {config.node.host}:{config.node.port}\n", style="green")
    banner.append(f"Cluster:   {config.cluster.nodes_raw}\n", style="yellow")
    banner.append(f"Redis:     {config.redis.host}:{config.redis.port}\n", style="yellow")
    console.print(Panel(banner, title="[bold blue]DSS v1.0[/bold blue]", expand=False))


def create_node():
    """Create node berdasarkan NODE_TYPE."""
    node_type = config.node.node_type
    if node_type == "lock_manager":
        return DistributedLockManager()
    elif node_type == "queue":
        return DistributedQueue()
    elif node_type == "cache":
        return DistributedCache()
    else:
        raise ValueError(f"Unknown node type: {node_type}. Use: lock_manager | queue | cache")


async def main():
    print_banner()
    node = create_node()

    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    def signal_handler():
        logger.info("Shutdown signal received")
        shutdown_event.set()

    # Windows tidak support add_signal_handler — pakai fallback
    if sys.platform == "win32":
        # Di Windows, Ctrl+C otomatis raise KeyboardInterrupt
        # Tidak perlu register manual, cukup handle lewat try/except di bawah
        pass
    else:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, signal_handler)

    logger.info("Starting node", type=config.node.node_type)
    await node.start()

    console.print(
        f"[bold green]✓[/bold green] Node [cyan]{config.node.node_id}[/cyan] "
        f"is running on port [yellow]{config.node.port}[/yellow]"
    )
    console.print(
        f"  Health check: [blue]http://localhost:{config.node.port}/api/health[/blue]"
    )
    console.print(
        f"  State:        [blue]http://localhost:{config.node.port}/api/state[/blue]"
    )
    console.print(
        f"  Metrics:      [blue]http://localhost:{config.node.port}/api/metrics[/blue]"
    )
    console.print("  Press Ctrl+C to stop\n")

    if sys.platform == "win32":
        # Windows: tunggu sampai Ctrl+C ditekan
        try:
            await asyncio.Event().wait()  # tunggu selamanya
        except (KeyboardInterrupt, asyncio.CancelledError):
            pass
    else:
        await shutdown_event.wait()

    console.print("\n[yellow]Shutting down...[/yellow]")
    await node.stop()
    console.print("[green]✓ Node stopped gracefully[/green]")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[yellow]Node stopped.[/yellow]")