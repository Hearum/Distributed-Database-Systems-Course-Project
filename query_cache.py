"""One disposable, versioned Redis cache per physical node."""

import json
import os
from hashlib import sha256
from uuid import uuid4

from redis import Redis, RedisError
from redis.backoff import NoBackoff
from redis.retry import Retry

TTL = 60
MAX_ENTRY = 4 * 1024 * 1024


class NodeCache:
    def __init__(self, node, enabled=False):
        self.node = node
        self.client = None
        if enabled:
            if os.getenv("READLAB_TEST") and not os.getenv(f"READLAB_REDIS{node}_PORT"):
                raise ValueError("缺少测试 Redis 端口")
            port = os.getenv(f"READLAB_REDIS{node}_PORT", 56380 + node)
            self.client = Redis.from_url(
                os.getenv(f"READLAB_REDIS_URL{node}", f"redis://127.0.0.1:{port}/0"),
                socket_connect_timeout=0.3,
                socket_timeout=0.5,
                retry=Retry(NoBackoff(), 0),
            )
        self.invalidate()

    def invalidate(self):
        # Also works when Redis is unreachable. A restart never reuses old keys.
        self.prefix = f"readlab:{self.node}:{uuid4().hex}:"

    def lookup(self, request, call):
        if self.client is None:
            return None, None
        key = self.prefix + sha256(request).hexdigest()
        try:
            raw = self.client.get(key)
            if raw is not None:
                rows = json.loads(raw)
                if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
                    raise ValueError("invalid cache result")
                call["cache"] = "hit"
                return rows, None
            call["cache"] = "miss"
            return None, key
        except (RedisError, ValueError):
            call["cache"] = "fallback"
            return None, None

    def store(self, key, payload, call):
        try:
            self.client.set(key, bytes(payload), ex=TTL)
        except RedisError:
            call["cache"] = "fallback"

    def status(self):
        online = False
        if self.client is not None:
            try:
                online = self.client.ping()
            except RedisError:
                pass
        return {"enabled": self.client is not None, "online": online, "ttl": TTL}

    def close(self):
        if self.client:
            self.client.close()
