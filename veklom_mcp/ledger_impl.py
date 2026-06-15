import time
import uuid
from decimal import Decimal
import redis.asyncio as redis

from interfaces import (
    Ledger, ReserveResult, SettlementResult, AuditEvent,
    InsufficientFunds, IdempotencyConflict
)

LUA_RESERVE = """
if redis.call('EXISTS', KEYS[3]) == 1 then
    return {'ERR', 'IDEMPOTENCY_CONFLICT'}
end
local available = tonumber(redis.call('GET', KEYS[1]) or '0')
local amount = tonumber(ARGV[4])
if available < amount then
    return {'ERR', 'INSUFFICIENT_FUNDS', tostring(available)}
end
redis.call('DECRBYFLOAT', KEYS[1], amount)
redis.call('INCRBYFLOAT', KEYS[2], amount)
redis.call('HSET', KEYS[4],
    'reservation_id', ARGV[1],
    'tenant_id', ARGV[2],
    'transaction_id', ARGV[3],
    'amount_reserved', ARGV[4],
    'status', 'RESERVED',
    'created_at_ms', ARGV[6],
    'idempotency_key', ARGV[7],
    'expires_at_ms', ARGV[8],
    'route_node_id', ARGV[9],
    'status_version', ARGV[10])
redis.call('EXPIRE', KEYS[4], tonumber(ARGV[5]))
redis.call('SET', KEYS[3], ARGV[1], 'EX', tonumber(ARGV[5]))
return {'OK', ARGV[1], ARGV[4]}
"""

LUA_SETTLE = """
if redis.call('EXISTS', KEYS[4]) == 0 then return {'ERR', 'RESERVATION_NOT_FOUND'} end
local status = redis.call('HGET', KEYS[4], 'status')
if status ~= 'RESERVED' then return {'ERR', 'INVALID_STATUS', status} end
local reserved = tonumber(redis.call('HGET', KEYS[4], 'amount_reserved') or '0')
local actual = tonumber(ARGV[1])
if actual < 0 then return {'ERR', 'INVALID_ACTUAL'} end
if actual > reserved then return {'ERR', 'ACTUAL_GT_RESERVED', tostring(reserved)} end
local refund = reserved - actual
redis.call('DECRBYFLOAT', KEYS[2], reserved)
redis.call('INCRBYFLOAT', KEYS[3], actual)
if refund > 0 then redis.call('INCRBYFLOAT', KEYS[1], refund) end
redis.call('HSET', KEYS[4],
    'status', 'SETTLED',
    'amount_actual', tostring(actual),
    'amount_refunded', tostring(refund),
    'settled_at_ms', ARGV[2])
return {'OK', tostring(actual), tostring(refund)}
"""

LUA_RELEASE = """
if redis.call('EXISTS', KEYS[3]) == 0 then return {'ERR', 'RESERVATION_NOT_FOUND'} end
local status = redis.call('HGET', KEYS[3], 'status')
if status ~= 'RESERVED' then return {'ERR', 'INVALID_STATUS', status} end
local reserved = tonumber(redis.call('HGET', KEYS[3], 'amount_reserved') or '0')
redis.call('DECRBYFLOAT', KEYS[2], reserved)
redis.call('INCRBYFLOAT', KEYS[1], reserved)
redis.call('HSET', KEYS[3],
    'status', 'RELEASED',
    'release_reason', ARGV[1],
    'released_at_ms', ARGV[2])
return {'OK', tostring(reserved)}
"""

class RedisLedger(Ledger):
    def __init__(self, redis_client: redis.Redis):
        self.r = redis_client
        self.script_reserve = self.r.register_script(LUA_RESERVE)
        self.script_settle = self.r.register_script(LUA_SETTLE)
        self.script_release = self.r.register_script(LUA_RELEASE)

    @staticmethod
    def _norm(parts):
        out = []
        for p in parts:
            if isinstance(p, bytes):
                out.append(p.decode("utf-8"))
            elif isinstance(p, list):
                out.extend(RedisLedger._norm(p))
            else:
                out.append(str(p))
        return out

    async def reserve_funds(
        self,
        *,
        tenant_id: str,
        transaction_id: str,
        idempotency_key: str,
        max_amount_usd: str,
        ttl_seconds: int,
        route_node_id: str | None = None,
    ) -> ReserveResult:
        reservation_id = f"resv_{uuid.uuid4().hex}"
        now_ms = int(time.time() * 1000)
        expires_at_ms = now_ms + (ttl_seconds * 1000)

        keys = [
            f"tenant:{tenant_id}:available",
            f"tenant:{tenant_id}:reserved",
            f"idem:{idempotency_key}",
            f"reservation:{reservation_id}",
        ]
        args = [
            reservation_id,
            tenant_id,
            transaction_id,
            max_amount_usd,
            str(ttl_seconds),
            str(now_ms),
            idempotency_key,
            str(expires_at_ms),
            route_node_id or "",
            "1.0.4",
        ]

        raw = await self.script_reserve(keys=keys, args=args)
        result = self._norm(raw)

        if result[0] == "ERR":
            if result[1] == "IDEMPOTENCY_CONFLICT":
                raise IdempotencyConflict(transaction_id)
            if result[1] == "INSUFFICIENT_FUNDS":
                raise InsufficientFunds(result[2])
            raise RuntimeError(f"reserve_funds failed: {result}")

        return ReserveResult(
            reservation_id=reservation_id,
            idempotency_key=idempotency_key,
            reserved_amount_usd=float(Decimal(max_amount_usd)),
            expires_at_epoch_ms=expires_at_ms,
        )

    async def settle_funds(
        self,
        *,
        tenant_id: str,
        reservation_id: str,
        actual_amount_usd: str,
    ) -> SettlementResult:
        now_ms = int(time.time() * 1000)
        keys = [
            f"tenant:{tenant_id}:available",
            f"tenant:{tenant_id}:reserved",
            f"tenant:{tenant_id}:collected",
            f"reservation:{reservation_id}",
        ]
        raw = await self.script_settle(keys=keys, args=[actual_amount_usd, str(now_ms)])
        result = self._norm(raw)

        if result[0] == "ERR":
            raise RuntimeError(f"settle_funds failed: {result}")

        return SettlementResult(
            reservation_id=reservation_id,
            actual_amount_usd=float(Decimal(result[1])),
            refunded_amount_usd=float(Decimal(result[2])),
            settled_at_epoch_ms=now_ms,
        )

    async def release_funds(self, *, tenant_id: str, reservation_id: str, reason: str) -> None:
        now_ms = int(time.time() * 1000)
        keys = [
            f"tenant:{tenant_id}:available",
            f"tenant:{tenant_id}:reserved",
            f"reservation:{reservation_id}",
        ]
        raw = await self.script_release(keys=keys, args=[reason, str(now_ms)])
        result = self._norm(raw)
        if result[0] == "ERR":
            raise RuntimeError(f"release_funds failed: {result}")

    async def append_audit_event(self, event: AuditEvent) -> None:
        await self.r.xadd("veklom:audit_events", {k: str(v) for k, v in event.items()})
