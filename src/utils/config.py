import os
from dataclasses import dataclass, field
from typing import List, Optional
from dotenv import load_dotenv

load_dotenv()


@dataclass
class RaftConfig:
    election_timeout_min: int = int(os.getenv("RAFT_ELECTION_TIMEOUT_MIN", "150"))
    election_timeout_max: int = int(os.getenv("RAFT_ELECTION_TIMEOUT_MAX", "300"))
    heartbeat_interval: int = int(os.getenv("RAFT_HEARTBEAT_INTERVAL", "50"))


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
    nodes_raw: str = os.getenv("CLUSTER_NODES", "node1:8001,node2:8002,node3:8003")
    size: int = int(os.getenv("CLUSTER_SIZE", "3"))

    @property
    def nodes(self) -> List[dict]:
        result = []
        for i, entry in enumerate(self.nodes_raw.split(",")):
            parts = entry.strip().split(":")
            if len(parts) == 2:
                result.append({
                    "id": f"node{i+1}",
                    "host": parts[0],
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