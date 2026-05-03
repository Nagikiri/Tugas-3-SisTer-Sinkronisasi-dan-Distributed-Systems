import asyncio
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple

import structlog
from aiohttp import web

from src.nodes.base_node import BaseNode
from src.communication.message_passing import Message, MessageType
from src.utils.config import AppConfig, config

logger = structlog.get_logger(__name__)


class MESIState(str, Enum):
    MODIFIED = "M"
    EXCLUSIVE = "E"
    SHARED = "S"
    INVALID = "I"


@dataclass
class CacheLine:
    key: str
    value: Any
    state: MESIState
    version: int = 0
    last_access: float = field(default_factory=time.time)
    access_count: int = 0
    size: int = 0

    def touch(self):
        self.last_access = time.time()
        self.access_count += 1


class LRUCache:

    def __init__(self, capacity: int):
        self.capacity = capacity
        self._cache: OrderedDict[str, CacheLine] = OrderedDict()

    def get(self, key: str) -> Optional[CacheLine]:
        if key not in self._cache:
            return None
        self._cache.move_to_end(key)
        line = self._cache[key]
        line.touch()
        return line

    def put(self, key: str, line: CacheLine) -> Optional[str]:
        evicted = None
        if key in self._cache:
            self._cache.move_to_end(key)
        else:
            if len(self._cache) >= self.capacity:
                evicted, _ = self._cache.popitem(last=False)
            self._cache[key] = line
        return evicted

    def invalidate(self, key: str) -> bool:
        if key in self._cache:
            del self._cache[key]
            return True
        return False

    def contains(self, key: str) -> bool:
        return key in self._cache

    def update_state(self, key: str, state: MESIState):
        if key in self._cache:
            self._cache[key].state = state

    def size(self) -> int:
        return len(self._cache)

    def keys(self) -> List[str]:
        return list(self._cache.keys())


class LFUCache:

    def __init__(self, capacity: int):
        self.capacity = capacity
        self._cache: Dict[str, CacheLine] = {}
        self._min_freq = 0
        self._freq_map: Dict[int, OrderedDict] = {}
        self._key_freq: Dict[str, int] = {}

    def get(self, key: str) -> Optional[CacheLine]:
        if key not in self._cache:
            return None
        self._increment_freq(key)
        line = self._cache[key]
        line.touch()
        return line

    def put(self, key: str, line: CacheLine) -> Optional[str]:
        if self.capacity <= 0:
            return None
        evicted = None
        if key in self._cache:
            self._cache[key] = line
            self._increment_freq(key)
        else:
            if len(self._cache) >= self.capacity:
                evicted = self._evict()
            self._cache[key] = line
            self._key_freq[key] = 1
            if 1 not in self._freq_map:
                self._freq_map[1] = OrderedDict()
            self._freq_map[1][key] = None
            self._min_freq = 1
        return evicted

    def _increment_freq(self, key: str):
        freq = self._key_freq[key]
        self._key_freq[key] = freq + 1
        self._freq_map[freq].pop(key)
        if not self._freq_map[freq]:
            del self._freq_map[freq]
            if self._min_freq == freq:
                self._min_freq += 1
        new_freq = freq + 1
        if new_freq not in self._freq_map:
            self._freq_map[new_freq] = OrderedDict()
        self._freq_map[new_freq][key] = None

    def _evict(self) -> Optional[str]:
        if self._min_freq not in self._freq_map:
            return None
        evicted_key, _ = next(iter(self._freq_map[self._min_freq].items()))
        self._freq_map[self._min_freq].popitem(last=False)
        if not self._freq_map[self._min_freq]:
            del self._freq_map[self._min_freq]
        del self._cache[evicted_key]
        del self._key_freq[evicted_key]
        return evicted_key

    def invalidate(self, key: str) -> bool:
        if key not in self._cache:
            return False
        freq = self._key_freq.pop(key)
        del self._cache[key]
        self._freq_map.get(freq, {}).pop(key, None)
        return True

    def contains(self, key: str) -> bool:
        return key in self._cache

    def update_state(self, key: str, state: MESIState):
        if key in self._cache:
            self._cache[key].state = state

    def size(self) -> int:
        return len(self._cache)

    def keys(self) -> List[str]:
        return list(self._cache.keys())


class MESICoherenceProtocol:

    def __init__(self, node_id: str, cache: Any):
        self.node_id = node_id
        self.cache = cache
        self._sharers: Dict[str, Set[str]] = {}
        self._owner: Dict[str, Optional[str]] = {}

    def get_state(self, key: str) -> MESIState:
        line = self.cache.get(key)
        if line is None:
            return MESIState.INVALID
        return line.state

    def on_processor_read(self, key: str, has_other_sharers: bool) -> MESIState:
        current = self.get_state(key)
        if current == MESIState.INVALID:
            if has_other_sharers:
                return MESIState.SHARED
            else:
                return MESIState.EXCLUSIVE
        return current

    def on_processor_write(self, key: str) -> MESIState:
        return MESIState.MODIFIED

    def on_bus_invalidation(self, key: str) -> bool:
        line = self.cache.get(key)
        if line is None:
            return False
        need_writeback = (line.state == MESIState.MODIFIED)
        self.cache.update_state(key, MESIState.INVALID)
        self.cache.invalidate(key)
        return need_writeback

    def on_bus_shared(self, key: str):
        line = self.cache.get(key)
        if line:
            if line.state in (MESIState.EXCLUSIVE, MESIState.MODIFIED):
                self.cache.update_state(key, MESIState.SHARED)

    def add_sharer(self, key: str, node_id: str):
        if key not in self._sharers:
            self._sharers[key] = set()
        self._sharers[key].add(node_id)

    def remove_sharer(self, key: str, node_id: str):
        if key in self._sharers:
            self._sharers[key].discard(node_id)

    def get_sharers(self, key: str) -> Set[str]:
        return self._sharers.get(key, set())

    def set_owner(self, key: str, node_id: Optional[str]):
        self._owner[key] = node_id

    def get_owner(self, key: str) -> Optional[str]:
        return self._owner.get(key)


class DistributedCache(BaseNode):

    def __init__(self, app_config: Optional[AppConfig] = None):
        super().__init__(app_config)
        self.cfg = app_config or config

        self.protocol_name = self.cfg.cache.protocol
        self.replacement_policy = self.cfg.cache.replacement

        if self.replacement_policy == "LFU":
            self._cache = LFUCache(self.cfg.cache.size)
        else:
            self._cache = LRUCache(self.cfg.cache.size)

        self._coherence = MESICoherenceProtocol(self.node_id, self._cache)
        self._ttl_map: Dict[str, float] = {}
        self._cache_directory: Dict[str, Set[str]] = {}

        # Register message handlers
        self.bus.register_handler(MessageType.CACHE_INVALIDATE, self._handle_invalidate)
        self.bus.register_handler(MessageType.CACHE_UPDATE, self._handle_update)
        self.bus.register_handler(MessageType.CACHE_FETCH, self._handle_fetch)
        self.bus.register_handler(MessageType.CACHE_UPGRADE, self._handle_upgrade)
        self.bus.register_handler(MessageType.CACHE_DOWNGRADE, self._handle_downgrade)

        # ── REST endpoints untuk demo ──────────────────────────────────────
        self._app.router.add_post("/api/cache/put", self._http_cache_put)
        self._app.router.add_get("/api/cache/get", self._http_cache_get)
        self._app.router.add_delete("/api/cache/delete", self._http_cache_delete)

    async def on_start(self):
        asyncio.create_task(self._ttl_expiry_loop())
        asyncio.create_task(self._metrics_update_loop())
        logger.info(
            "DistributedCache started",
            node_id=self.node_id,
            protocol=self.protocol_name,
            replacement=self.replacement_policy
        )

    # ── REST HTTP Handlers ────────────────────────────────────────────────────

    async def _http_cache_put(self, request: web.Request) -> web.Response:
        """POST /api/cache/put — tulis data ke cache (MESI write + broadcast invalidation)."""
        try:
            data = await request.json()
            key = data.get("key")
            value = data.get("value")
            ttl = data.get("ttl")
            if not key:
                return web.json_response({"status": "error", "detail": "key required"}, status=400)
            await self.put(key, value, ttl)
            return web.json_response({
                "status": "ok",
                "key": key,
                "state": "M",
                "node": self.node_id,
                "message": "Invalidation broadcast ke semua node"
            })
        except Exception as e:
            return web.json_response({"status": "error", "detail": str(e)}, status=500)

    async def _http_cache_get(self, request: web.Request) -> web.Response:
        """GET /api/cache/get?key=xxx — baca data dari cache."""
        try:
            key = request.rel_url.query.get("key")
            if not key:
                return web.json_response({"status": "error", "detail": "key required"}, status=400)
            value = await self.get(key)
            if value is not None:
                line = self._cache.get(key)
                state = line.state.value if line else "S"
                return web.json_response({
                    "status": "ok",
                    "key": key,
                    "value": value,
                    "found": True,
                    "state": state,
                    "node": self.node_id
                })
            return web.json_response({
                "status": "ok",
                "key": key,
                "found": False,
                "node": self.node_id
            })
        except Exception as e:
            return web.json_response({"status": "error", "detail": str(e)}, status=500)

    async def _http_cache_delete(self, request: web.Request) -> web.Response:
        """DELETE /api/cache/delete — hapus key dari semua cache."""
        try:
            data = await request.json()
            key = data.get("key")
            if not key:
                return web.json_response({"status": "error", "detail": "key required"}, status=400)
            await self.delete(key)
            return web.json_response({"status": "ok", "key": key, "node": self.node_id})
        except Exception as e:
            return web.json_response({"status": "error", "detail": str(e)}, status=500)

    # ── Public Cache API ──────────────────────────────────────────────────────

    async def get(self, key: str) -> Optional[Any]:
        line = self._cache.get(key)

        if line and line.state != MESIState.INVALID:
            if self._is_expired(key):
                await self._expire_key(key)
                self.metrics.record_cache_miss(self.protocol_name)
                return None
            self.metrics.record_cache_hit(self.protocol_name)
            logger.debug("Cache HIT", key=key, state=line.state, node=self.node_id)
            return line.value
        else:
            self.metrics.record_cache_miss(self.protocol_name)
            logger.debug("Cache MISS", key=key, node=self.node_id)
            value = await self._fetch_from_peers(key)
            if value is not None:
                await self._store_local(key, value, MESIState.SHARED)
                return value
            return None

    async def put(self, key: str, value: Any, ttl: Optional[int] = None) -> bool:
        await self._broadcast_invalidation(key)
        ttl_val = ttl or self.cfg.cache.ttl
        await self._store_local(key, value, MESIState.MODIFIED, ttl_val)
        await self._broadcast_update(key, value)
        logger.debug("Cache PUT", key=key, state="M", node=self.node_id)
        return True

    async def invalidate(self, key: str) -> bool:
        await self._broadcast_invalidation(key)
        self._cache.invalidate(key)
        self._ttl_map.pop(key, None)
        self.metrics.record_cache_invalidation()
        return True

    async def delete(self, key: str) -> bool:
        return await self.invalidate(key)

    async def get_stats(self) -> dict:
        ops = self.metrics._operation_counts
        hits = ops.get("cache_hit", 0)
        misses = ops.get("cache_miss", 0)
        total = hits + misses
        return {
            "node_id": self.node_id,
            "protocol": self.protocol_name,
            "replacement_policy": self.replacement_policy,
            "cache_size": self._cache.size(),
            "max_size": self.cfg.cache.size,
            "hit_rate": hits / total if total > 0 else 0,
            "hits": hits,
            "misses": misses,
            "invalidations": ops.get("cache_invalidation", 0),
            "cached_keys": self._cache.keys()[:20]
        }

    # ── Internal Methods ──────────────────────────────────────────────────────

    async def _store_local(self, key: str, value: Any, state: MESIState, ttl: Optional[int] = None):
        line = CacheLine(key=key, value=value, state=state, version=int(time.time() * 1000))
        evicted = self._cache.put(key, line)
        if ttl:
            self._ttl_map[key] = time.time() + ttl
        if evicted:
            self._ttl_map.pop(evicted, None)
            logger.debug("Cache eviction", evicted_key=evicted, policy=self.replacement_policy)
        self.metrics.set_cache_size(self._cache.size())

    async def _fetch_from_peers(self, key: str) -> Optional[Any]:
        msg = Message(
            type=MessageType.CACHE_FETCH,
            sender_id=self.node_id,
            payload={"key": key, "requester": self.node_id}
        )
        responses = await self.bus.broadcast(msg)
        for peer_id, resp in responses.items():
            if resp and resp.get("found"):
                value = resp.get("value")
                self._coherence.add_sharer(key, self.node_id)
                return value
        return None

    async def _broadcast_invalidation(self, key: str):
        msg = Message(
            type=MessageType.CACHE_INVALIDATE,
            sender_id=self.node_id,
            payload={"key": key, "invalidator": self.node_id}
        )
        await self.bus.broadcast(msg, exclude=[self.node_id])

    async def _broadcast_update(self, key: str, value: Any):
        msg = Message(
            type=MessageType.CACHE_UPDATE,
            sender_id=self.node_id,
            payload={
                "key": key,
                "value": value,
                "version": int(time.time() * 1000),
                "updater": self.node_id
            }
        )
        await self.bus.broadcast(msg, exclude=[self.node_id])

    def _is_expired(self, key: str) -> bool:
        expire_time = self._ttl_map.get(key)
        if expire_time is None:
            return False
        return time.time() > expire_time

    async def _expire_key(self, key: str):
        self._cache.invalidate(key)
        self._ttl_map.pop(key, None)
        logger.debug("Cache entry expired", key=key)

    # ── TTL Loop ──────────────────────────────────────────────────────────────

    async def _ttl_expiry_loop(self):
        while self._running:
            now = time.time()
            expired_keys = [key for key, exp in list(self._ttl_map.items()) if now > exp]
            for key in expired_keys:
                await self._expire_key(key)
            await asyncio.sleep(10.0)

    async def _metrics_update_loop(self):
        while self._running:
            self.metrics.set_cache_size(self._cache.size())
            await asyncio.sleep(5.0)

    # ── Message Handlers ──────────────────────────────────────────────────────

    async def _handle_invalidate(self, msg: Message) -> dict:
        key = msg.payload.get("key")
        if key:
            need_writeback = self._coherence.on_bus_invalidation(key)
            self._ttl_map.pop(key, None)
            self.metrics.record_cache_invalidation()
            logger.debug("Cache INVALIDATED", key=key, from_=msg.sender_id, writeback=need_writeback)
            return {"status": "ok", "need_writeback": need_writeback}
        return {"status": "error"}

    async def _handle_update(self, msg: Message) -> dict:
        key = msg.payload.get("key")
        value = msg.payload.get("value")
        if key and self._cache.contains(key):
            await self._store_local(key, value, MESIState.SHARED)
            logger.debug("Cache UPDATED", key=key, from_=msg.sender_id)
        return {"status": "ok"}

    async def _handle_fetch(self, msg: Message) -> dict:
        key = msg.payload.get("key")
        if not key:
            return {"found": False}
        line = self._cache.get(key)
        if line and line.state != MESIState.INVALID:
            if line.state in (MESIState.EXCLUSIVE, MESIState.MODIFIED):
                self._coherence.on_bus_shared(key)
            requester = msg.payload.get("requester", msg.sender_id)
            self._coherence.add_sharer(key, requester)
            return {
                "found": True,
                "value": line.value,
                "state": line.state.value,
                "version": line.version
            }
        return {"found": False}

    async def _handle_upgrade(self, msg: Message) -> dict:
        key = msg.payload.get("key")
        if key:
            self._coherence.on_bus_invalidation(key)
        return {"status": "ok"}

    async def _handle_downgrade(self, msg: Message) -> dict:
        key = msg.payload.get("key")
        if key:
            self._coherence.on_bus_shared(key)
        return {"status": "ok"}

    async def get_state(self) -> dict:
        base = await super().get_state()
        stats = await self.get_stats()
        return {**base, "cache": stats}