import os
from dataclasses import dataclass, field
from typing import List, Optional
from dotenv import load_dotenv

load_dotenv()


@dataclass
class RaftConfig:
    # TUNED untuk stable leader election:
    # - Election timeout LEBAR (1.5-3.0s) supaya satu node bisa "menang" duluan
    # - Heartbeat CEPAT (0.15s) supaya followers tidak salah timeout
    election_timeout_min: int = int(os.getenv("RAFT_ELECTION_TIMEOUT_MIN", "1500"))     # 1.5s (was 150ms)
    election_timeout_max: int = int(os.getenv("RAFT_ELECTION_TIMEOUT_MAX", "3000"))     # 3.0s (was 300ms)
    heartbeat_interval: int = int(os.getenv("RAFT_HEARTBEAT_INTERVAL", "150"))          # 0.15s (was 50ms)


@dataclass
class RedisConfig:
    host: str = os.getenv("REDIS_HOST", "localhost")
    port: int = int(os.getenv("REDIS_PORT", "6379"))
    password: Optional[str] = os.getenv("REDIS_PASSWORD", None) or None
    db: int = int(os.getenv("REDIS_DB", "0"))

    @property
    def url(self) -> str:
        if self.password:
            return f"redis://:{self.password}@{self.host}:{self.port}/{self.db}"
        return f"redis://{self.host}:{self.port}/{self.db}"


@dataclass
class NodeConfig:
    node_id: str = os.getenv("NODE_ID", "node1")
    host: str = os.getenv("NODE_HOST", "0.0.0.0")
    port: int = int(os.getenv("NODE_PORT", "8001"))
    node_type: str = os.getenv("NODE_TYPE", "lock_manager")

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass
class ClusterConfig:
    nodes_raw: str = os.getenv("CLUSTER_NODES", "node1:localhost:8001,node2:localhost:8002,node3:localhost:8003")
    size: int = int(os.getenv("CLUSTER_SIZE", "3"))

    @property
    def nodes(self) -> List[dict]:
        """
        Parsing CLUSTER_NODES.
        Format baru (Docker): id:host:port  → "node1:172.20.0.101:8001"
        Format lokal (tanpa Docker): id:port → "node1:8001"
        """
        result = []
        for i, entry in enumerate(self.nodes_raw.split(",")):
            parts = entry.strip().split(":")
            if len(parts) == 3:
                # Format: id:host:port  (dipakai di Docker)
                result.append({
                    "id": parts[0],
                    "host": parts[1],
                    "port": int(parts[2])
                })
            elif len(parts) == 2:
                # Format lama: id:port  (lokal, host = localhost)
                result.append({
                    "id": parts[0],
                    "host": "localhost",
                    "port": int(parts[1])
                })
        return result


@dataclass
class QueueConfig:
    name: str = os.getenv("QUEUE_NAME", "distributed_queue")
    persistence: bool = os.getenv("QUEUE_PERSISTENCE", "true").lower() == "true"
    max_size: int = int(os.getenv("QUEUE_MAX_SIZE", "10000"))


@dataclass
class CacheConfig:
    size: int = int(os.getenv("CACHE_SIZE", "1000"))
    protocol: str = os.getenv("CACHE_PROTOCOL", "MESI")
    replacement: str = os.getenv("CACHE_REPLACEMENT", "LRU")
    ttl: int = int(os.getenv("CACHE_TTL", "300"))


@dataclass
class MetricsConfig:
    port: int = int(os.getenv("METRICS_PORT", "9090"))
    enabled: bool = os.getenv("METRICS_ENABLED", "true").lower() == "true"


@dataclass
class AppConfig:
    node: NodeConfig = field(default_factory=NodeConfig)
    cluster: ClusterConfig = field(default_factory=ClusterConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)
    raft: RaftConfig = field(default_factory=RaftConfig)
    queue: QueueConfig = field(default_factory=QueueConfig)
    cache: CacheConfig = field(default_factory=CacheConfig)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)
    log_level: str = os.getenv("LOG_LEVEL", "INFO")


# Singleton config instance
config = AppConfig()