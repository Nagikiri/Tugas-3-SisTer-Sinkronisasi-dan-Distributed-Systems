import asyncio
import json
import time
import os
from typing import Any, Dict, List, Optional

from aiohttp import web
import structlog

from src.communication.message_passing import MessageBus, NetworkNode, Message
from src.communication.failure_detector import FailureDetector
from src.utils.config import config, AppConfig
from src.utils.metrics import MetricsCollector

logger = structlog.get_logger(__name__)


class BaseNode:
    def __init__(self, app_config: Optional[AppConfig] = None):
        self.cfg = app_config or config
        self.node_id = self.cfg.node.node_id
        self.host = self.cfg.node.host
        self.port = self.cfg.node.port

        self.metrics = MetricsCollector(
            node_id=self.node_id,
            enabled=self.cfg.metrics.enabled
        )

        self.bus = MessageBus(self.node_id, self.metrics)
        self.failure_detector = FailureDetector(
            node_id=self.node_id,
            message_bus=self.bus,
            metrics=self.metrics
        )

        self._app = web.Application()
        self._runner: Optional[web.AppRunner] = None
        self._setup_routes()

        self._running = False

    def _setup_routes(self):
        """Setup HTTP routes."""
        self._app.router.add_post("/api/message", self._http_message_handler)
        self._app.router.add_get("/api/health", self._http_health_handler)
        self._app.router.add_get("/api/state", self._http_state_handler)
        self._app.router.add_get("/api/metrics", self._http_metrics_handler)

        # Register heartbeat handler
        from src.communication.message_passing import MessageType
        self.bus.register_handler(
            MessageType.HEARTBEAT,
            self._handle_heartbeat
        )
        self.bus.register_handler(
            MessageType.HEALTH_CHECK,
            self._handle_health_check
        )

    async def _http_message_handler(self, request: web.Request) -> web.Response:
        """Handle incoming HTTP messages."""
        try:
            data = await request.json()
            result = await self.bus.handle_incoming(data)
            return web.json_response(result)
        except Exception as e:
            logger.error("HTTP message handler error", error=str(e))
            return web.json_response({"error": str(e)}, status=500)

    async def _http_health_handler(self, request: web.Request) -> web.Response:
        """Health check endpoint."""
        return web.json_response({
            "status": "healthy",
            "node_id": self.node_id,
            "timestamp": time.time()
        })

    async def _http_state_handler(self, request: web.Request) -> web.Response:
        """Return node state."""
        state = await self.get_state()
        return web.json_response(state)

    async def _http_metrics_handler(self, request: web.Request) -> web.Response:
        """Return metrics summary."""
        return web.json_response(self.metrics.get_summary())

    async def _handle_heartbeat(self, msg: Message) -> dict:
        self.failure_detector.record_heartbeat(msg.sender_id)
        return {"status": "ok"}

    async def _handle_health_check(self, msg: Message) -> dict:
        return {
            "status": "healthy",
            "node_id": self.node_id,
            "timestamp": time.time()
        }

    def _init_peers(self):
        """Initialize peer connections dari cluster config."""
        for node_info in self.cfg.cluster.nodes:
            if node_info["id"] != self.node_id:
                peer = NetworkNode(
                    node_id=node_info["id"],
                    host=node_info["host"],
                    port=node_info["port"]
                )
                self.bus.add_peer(peer)
                logger.info("Peer registered", peer_id=node_info["id"])

    async def start(self):
        """Start the node."""
        self._running = True
        self._init_peers()

        await self.bus.start()
        await self.failure_detector.start()

        if self.cfg.metrics.enabled:
            self.metrics.start_server(self.cfg.metrics.port)

        # Start HTTP server
        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()

        logger.info(
            "Node started",
            node_id=self.node_id,
            host=self.host,
            port=self.port
        )

        await self.on_start()

    async def stop(self):
        """Stop the node gracefully."""
        self._running = False
        await self.on_stop()
        await self.failure_detector.stop()
        await self.bus.stop()
        if self._runner:
            await self._runner.cleanup()
        logger.info("Node stopped", node_id=self.node_id)

    async def on_start(self):
        """Override untuk initialization setelah start."""
        pass

    async def on_stop(self):
        """Override untuk cleanup sebelum stop."""
        pass

    async def get_state(self) -> dict:
        """Override untuk return node-specific state."""
        return {
            "node_id": self.node_id,
            "type": self.cfg.node.node_type,
            "host": self.host,
            "port": self.port,
            "peers": [p.node_id for p in self.bus.get_alive_peers()],
            "metrics": self.metrics.get_summary()
        }

    async def run_forever(self):
        """Run node sampai interrupt."""
        await self.start()
        try:
            while self._running:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()