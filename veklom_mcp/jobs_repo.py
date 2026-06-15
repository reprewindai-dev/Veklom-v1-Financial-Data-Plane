import json
import asyncpg
from decimal import Decimal
from interfaces import DurableJobsRepo, AdmissionRequest, RouteDecision, ReserveResult, AdmittedJob, WorkLease

class PostgresJobsRepo(DurableJobsRepo):
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    async def create_admitted_job(
        self,
        request: AdmissionRequest,
        route: RouteDecision,
        reservation: ReserveResult,
        checksum: str,
    ) -> AdmittedJob:
        query = """
        insert into jobs (
            job_id,
            transaction_id,
            tenant_id,
            idempotency_key,
            reservation_id,
            status,
            payload_intent,
            payload_json,
            input_ref,
            route_node_id,
            route_region,
            compliance_domain,
            checksum,
            token_budget,
            max_budget_usd
        ) values (
            gen_random_uuid(),
            $1, $2, $3, $4, 'QUEUED',
            $5, $6::jsonb, $7, $8, $9, $10, $11, $12, $13
        )
        returning job_id
        """
        payload = {
            "intent": request["payload_intent"],
            "origin_x": request["origin_x"],
            "origin_y": request["origin_y"],
            "tenant_tier": request["tenant_tier"],
            "compliance_domain": request["compliance_domain"],
        }

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                job_id = await conn.fetchval(
                    query,
                    request["transaction_id"],
                    request["tenant_id"],
                    reservation.idempotency_key,
                    reservation.reservation_id,
                    request["payload_intent"],
                    json.dumps(payload),
                    request["input_ref"],
                    route.node_id,
                    route.region,
                    route.compliance_domain,
                    checksum,
                    request["token_budget"],
                    Decimal(request["max_budget_usd"]),
                )

                await conn.execute(
                    """
                    insert into job_events (job_id, tenant_id, event_type, to_status, payload)
                    values ($1::uuid, $2, 'JOB_QUEUED', 'QUEUED', $3::jsonb)
                    """,
                    job_id,
                    request["tenant_id"],
                    json.dumps({"reservation_id": reservation.reservation_id}),
                )

        return AdmittedJob(
            job_id=str(job_id),
            reservation_id=reservation.reservation_id,
            transaction_id=request["transaction_id"],
            tenant_id=request["tenant_id"],
            status="QUEUED",
            route_node_id=route.node_id,
            route_region=route.region,
            reserved_amount_usd=str(reservation.reserved_amount_usd),
            checksum=checksum,
        )

    async def mark_queued(self, job_id: str) -> None:
        return None

    async def try_lease_next_job(self, worker_id: str, lease_ms: int, max_attempts: int = 10) -> WorkLease | None:
        query = """
        with candidate as (
            select job_id
            from jobs
            where status = 'QUEUED'
              and available_at <= now()
              and attempts < $2
            order by created_at
            for update skip locked
            limit 1
        )
        update jobs j
        set
            status = 'RUNNING',
            attempts = j.attempts + 1,
            lease_token = gen_random_uuid(),
            lease_expires_at = now() + ($1::text || ' milliseconds')::interval,
            updated_at = now()
        from candidate c
        where j.job_id = c.job_id
        returning
            j.job_id,
            j.lease_token,
            j.reservation_id,
            j.tenant_id,
            j.payload_json,
            j.attempts,
            j.route_node_id,
            j.route_region
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(query, lease_ms, max_attempts)
            if not row:
                return None
            return WorkLease(
                job_id=str(row["job_id"]),
                lease_token=str(row["lease_token"]),
                worker_id=worker_id,
                reservation_id=row["reservation_id"],
                tenant_id=row["tenant_id"],
                payload_json=dict(row["payload_json"]),
                attempts=row["attempts"],
                route_node_id=row["route_node_id"],
                route_region=row["route_region"],
            )

    async def mark_running(self, job_id: str, lease_token: str) -> None:
        return None

    async def mark_succeeded(self, job_id: str, lease_token: str, output_ref: str, actual_amount_usd: str) -> None:
        query = """
        update jobs
        set status = 'SUCCEEDED',
            output_ref = $1,
            actual_amount_usd = $2,
            finished_at = now(),
            updated_at = now()
        where job_id = $3::uuid
          and lease_token = $4::uuid
        """
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                status = await conn.execute(query, output_ref, Decimal(actual_amount_usd), job_id, lease_token)
                if status != "UPDATE 1":
                    raise RuntimeError("STALE_LEASE_OR_ALREADY_FINALIZED")
                await conn.execute(
                    """
                    insert into job_events (job_id, tenant_id, event_type, from_status, to_status, payload)
                    select job_id, tenant_id, 'JOB_SUCCEEDED', 'RUNNING', 'SUCCEEDED',
                           jsonb_build_object('output_ref', $1, 'actual_amount_usd', $2::text)
                    from jobs
                    where job_id = $3::uuid
                    """,
                    output_ref, actual_amount_usd, job_id
                )

    async def mark_failed(self, job_id: str, lease_token: str, error_code: str, error_message: str, retryable: bool) -> None:
        next_status = "QUEUED" if retryable else "FAILED"
        query = """
        update jobs
        set status = $1,
            last_error_code = $2,
            last_error_message = $3,
            retryable = $4,
            lease_token = null,
            lease_expires_at = null,
            available_at = case when $4 then now() + interval '5 seconds' else available_at end,
            updated_at = now()
        where job_id = $5::uuid
          and lease_token = $6::uuid
        """
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                status = await conn.execute(query, next_status, error_code, error_message, retryable, job_id, lease_token)
                if status != "UPDATE 1":
                    raise RuntimeError("STALE_LEASE_OR_ALREADY_FINALIZED")
                await conn.execute(
                    """
                    insert into job_events (job_id, tenant_id, event_type, from_status, to_status, payload)
                    select job_id, tenant_id, 'JOB_FAILED', 'RUNNING', $1::job_status,
                           jsonb_build_object('error_code', $2, 'error_message', $3, 'retryable', $4)
                    from jobs
                    where job_id = $5::uuid
                    """,
                    next_status, error_code, error_message, retryable, job_id
                )

    async def requeue_expired_leases(self, now_epoch_ms: int) -> int:
        query = """
        with expired as (
            update jobs
            set status = 'QUEUED',
                lease_token = null,
                lease_expires_at = null,
                available_at = now() + interval '5 seconds',
                updated_at = now()
            where status = 'RUNNING'
              and lease_expires_at < now()
              and attempts < max_attempts
            returning job_id
        )
        select count(*) from expired
        """
        async with self.pool.acquire() as conn:
            return await conn.fetchval(query)
