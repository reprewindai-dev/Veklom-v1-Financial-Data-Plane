import asyncio
from decimal import Decimal
from interfaces import DurableJobsRepo, Ledger, Executor, ExecutionResult

class AsyncWorker:
    def __init__(self, *, worker_id: str, jobs_repo: DurableJobsRepo, ledger: Ledger, executor: Executor):
        self.worker_id = worker_id
        self.jobs_repo = jobs_repo
        self.ledger = ledger
        self.executor = executor
        self.running = True

    async def run_forever(self) -> None:
        while self.running:
            lease = await self.jobs_repo.try_lease_next_job(
                worker_id=self.worker_id,
                lease_ms=60_000,
                max_attempts=10,
            )
            if not lease:
                await asyncio.sleep(0.25)
                continue

            try:
                result = await self.executor.execute(lease)

                await self.ledger.settle_funds(
                    tenant_id=lease["tenant_id"],
                    reservation_id=lease["reservation_id"],
                    actual_amount_usd=result.actual_amount_usd,
                )

                await self.jobs_repo.mark_succeeded(
                    job_id=lease["job_id"],
                    lease_token=lease["lease_token"],
                    output_ref=result.output_ref,
                    actual_amount_usd=result.actual_amount_usd,
                )

            except Exception as e:
                retryable = isinstance(e, (TimeoutError, ConnectionError))
                if retryable:
                    await self.jobs_repo.mark_failed(
                        job_id=lease["job_id"],
                        lease_token=lease["lease_token"],
                        error_code=type(e).__name__,
                        error_message=str(e),
                        retryable=True,
                    )
                else:
                    await self.ledger.release_funds(
                        tenant_id=lease["tenant_id"],
                        reservation_id=lease["reservation_id"],
                        reason=type(e).__name__,
                    )
                    await self.jobs_repo.mark_failed(
                        job_id=lease["job_id"],
                        lease_token=lease["lease_token"],
                        error_code=type(e).__name__,
                        error_message=str(e),
                        retryable=False,
                    )
