create extension if not exists pgcrypto;

create type job_status as enum (
  'RECEIVED',
  'ADMITTED',
  'RESERVED',
  'QUEUED',
  'RUNNING',
  'SUCCEEDED',
  'FAILED',
  'REFUNDED',
  'EXPIRED'
);

create table tenants (
  tenant_id text primary key,
  tier text not null,
  compliance_domain text not null,
  created_at timestamptz not null default now()
);

create table jobs (
  job_id uuid primary key default gen_random_uuid(),
  transaction_id text not null,
  tenant_id text not null references tenants(tenant_id),
  idempotency_key text not null unique,
  reservation_id text not null,
  status job_status not null,
  payload_intent text not null,
  payload_json jsonb not null,
  input_ref text,
  output_ref text,
  route_node_id text,
  route_region text,
  compliance_domain text not null,
  checksum text not null,
  token_budget integer not null,
  max_budget_usd numeric(18,6) not null,
  actual_amount_usd numeric(18,6),
  attempts integer not null default 0,
  max_attempts integer not null default 10,
  available_at timestamptz not null default now(),
  lease_token uuid,
  lease_expires_at timestamptz,
  last_error_code text,
  last_error_message text,
  retryable boolean,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  finished_at timestamptz,
  unique (tenant_id, transaction_id)
);

create index idx_jobs_queue
  on jobs (status, available_at, created_at)
  where status in ('QUEUED', 'RUNNING');

create index idx_jobs_running_lease
  on jobs (lease_expires_at)
  where status = 'RUNNING';

create table job_events (
  event_id bigserial primary key,
  job_id uuid not null references jobs(job_id) on delete cascade,
  tenant_id text not null,
  event_type text not null,
  from_status job_status,
  to_status job_status,
  payload jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);

create index idx_job_events_job_created
  on job_events (job_id, created_at);

create table audit_blocks (
  audit_id bigserial primary key,
  job_id uuid not null references jobs(job_id) on delete cascade,
  transaction_id text not null,
  tenant_id text not null,
  event_type text not null,
  node_id text,
  amount_usd numeric(18,6) not null,
  checksum text not null,
  payload_json jsonb not null,
  created_at timestamptz not null default now()
);
