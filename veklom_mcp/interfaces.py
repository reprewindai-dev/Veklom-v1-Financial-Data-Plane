from __future__ import annotations
from dataclasses import dataclass
from enum import Enum
from typing import Any, Protocol, TypedDict, Optional

class JobStatus(str, Enum):
    RECEIVED = "RECEIVED"
    ADMITTED = "ADMITTED"
    RESERVED = "RESERVED"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    REFUNDED = "REFUNDED"
    EXPIRED = "EXPIRED"

@dataclass(frozen=True)
class RouteDecision:
    node_id: str
    region: str
    estimated_ms: int
    capacity_class: str
    compliance_domain: str

@dataclass(frozen=True)
class ReserveResult:
    reservation_id: str
    idempotency_key: str
    reserved_amount_usd: float
    expires_at_epoch_ms: int

@dataclass(frozen=True)
class SettlementResult:
    reservation_id: str
    actual_amount_usd: float
    refunded_amount_usd: float
    settled_at_epoch_ms: int

@dataclass(frozen=True)
class ExecutionResult:
    output_ref: str
    actual_amount_usd: str
    checksum: str

class AuditEvent(TypedDict):
    job_id: str
    transaction_id: str
    tenant_id: str
    event_type: str
    status: str
    node_id: str | None
    amount_usd: str
    checksum: str
    payload_json: str
    created_at_epoch_ms: int

class AdmissionRequest(TypedDict):
    transaction_id: str
    tenant_id: str
    payload_intent: str
    input_ref: str | None
    token_budget: int
    max_budget_usd: str
    origin_x: int
    origin_y: int
    tenant_tier: str
    compliance_domain: str

class AdmittedJob(TypedDict):
    job_id: str
    reservation_id: str
    transaction_id: str
    tenant_id: str
    status: str
    route_node_id: str
    route_region: str
    reserved_amount_usd: str
    checksum: str

class WorkLease(TypedDict):
    job_id: str
    lease_token: str
    worker_id: str
    reservation_id: str
    tenant_id: str
    payload_json: dict[str, Any]
    attempts: int
    route_node_id: str
    route_region: str

class BillingError(Exception): pass
class InsufficientFunds(BillingError): pass
class IdempotencyConflict(BillingError): pass
class ReservationExpired(BillingError): pass

class DurableJobsRepo(Protocol):
    async def create_admitted_job(self, request: AdmissionRequest, route: RouteDecision, reservation: ReserveResult, checksum: str) -> AdmittedJob: ...
    async def mark_queued(self, job_id: str) -> None: ...
    async def try_lease_next_job(self, worker_id: str, lease_ms: int, max_attempts: int = 10) -> WorkLease | None: ...
    async def mark_running(self, job_id: str, lease_token: str) -> None: ...
    async def mark_succeeded(self, job_id: str, lease_token: str, output_ref: str, actual_amount_usd: str) -> None: ...
    async def mark_failed(self, job_id: str, lease_token: str, error_code: str, error_message: str, retryable: bool) -> None: ...
    async def requeue_expired_leases(self, now_epoch_ms: int) -> int: ...

class Ledger(Protocol):
    async def reserve_funds(self, *, tenant_id: str, transaction_id: str, idempotency_key: str, max_amount_usd: str, ttl_seconds: int, route_node_id: str | None = None) -> ReserveResult: ...
    async def settle_funds(self, *, tenant_id: str, reservation_id: str, actual_amount_usd: str) -> SettlementResult: ...
    async def release_funds(self, *, tenant_id: str, reservation_id: str, reason: str) -> None: ...
    async def append_audit_event(self, event: AuditEvent) -> None: ...

class IronGridRouter(Protocol):
    async def select_node(self, *, tenant_id: str, origin_x: int, origin_y: int, compliance_domain: str) -> RouteDecision: ...

class Executor(Protocol):
    async def execute(self, lease: WorkLease) -> ExecutionResult: ...
