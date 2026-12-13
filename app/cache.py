import json

from redis.asyncio import Redis

# Compare and set in one script, so no other write can land between them.
# A higher version wins; at the same version only a value may replace a tombstone.
SET_IF_NEWER = """
local cur = redis.call('GET', KEYS[1])
if cur then
  local c, n = cjson.decode(cur), cjson.decode(ARGV[1])
  if not (n.v > c.v or (n.v == c.v and c.tomb and not n.tomb)) then return 0 end
end
if ARGV[2] ~= '' then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
else redis.call('SET', KEYS[1], ARGV[1]) end
return 1
"""


def _ms(ttl: float | None) -> int | None:
    return None if ttl is None else int(ttl * 1000)


class Cache:
    def __init__(self, url: str):
        # Above everything that can be in flight at once (see sim.MAX_READS and MAX_WRITES, plus
        # burst reads, chaos sends, relay deliveries and the checker). The default of 100 is not,
        # and the checker then reports Redis unreachable while it is fine.
        self.redis = Redis.from_url(url, decode_responses=True, max_connections=1000)
        self._set_if_newer = self.redis.register_script(SET_IF_NEWER)

    async def get(self, key: int) -> dict | None:
        raw = await self.redis.get(key)
        return None if raw is None else json.loads(raw)

    async def set(self, key: int, entry: dict, ttl: float | None = None):
        await self.redis.set(key, json.dumps(entry), px=_ms(ttl))

    async def set_if_newer(self, key: int, entry: dict, ttl: float | None = None) -> bool:
        px = "" if ttl is None else _ms(ttl)
        return bool(await self._set_if_newer(keys=[key], args=[json.dumps(entry), px]))

    async def delete(self, key: int):
        await self.redis.delete(key)

    async def flush(self):
        await self.redis.flushdb()

    async def close(self):
        await self.redis.aclose()
