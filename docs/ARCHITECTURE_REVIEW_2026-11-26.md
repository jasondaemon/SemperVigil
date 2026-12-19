# SemperVigil architecture review

> **Historical record.** Renderer and deployment references describe the recorded work. See [the current publication pipeline](BUILD_PIPELINE.md) for operating instructions.

## Decision

Evolve SemperVigil into a PostgreSQL-backed modular application with four
steady deployment roles: private API/admin, fetching, processing, and
read-only public web. Use one app image for Python entry points where feasible.
Keep VPN egress in its own lane where required. Run Hugo build and publication
in an isolated job with the existing artifact and rollback boundary.

## Baseline

On November 26 at 04:19 UTC, the scoped operations worker observed 14 running
pods across 10 roles, plus two VPN sidecars. Running pod specs requested
1.6 CPU and 8,832 MiB memory. VPN sidecars and the orchestrator had no declared
requests. This is an observed snapshot, and desired replica counts were
unavailable to the scoped identity. Three succeeded Job pods were excluded.

Two VPN fetch pods account for 4,096 MiB and one build worker for 2,048 MiB,
about 70% of declared memory requests combined. These are requests, not measured
consumption. The seven-day job counts included 8,623 successful control jobs,
5,400 discovery jobs, and 685 builds. Job totals include queue bookkeeping and
cannot identify model calls. Gather by-job-type counts before removing lanes.

## Database and application boundaries

- PostgreSQL already stores jobs, runtime settings, prompts, schemas, models,
  providers, profiles and stage routing. Introduce immutable revisions with a
  draft, validation, atomic activation and rollback lifecycle. Make each new
  job pin its input article version and the exact effective configuration.
- Record changes with actor, expected prior revision and effective timestamp.
  Keep credentials in the vault and hard infrastructure and spend boundaries
  outside editable profiles. Track configured, enabled and recently used
  routes separately, with the observation window visible.
- Retain PostgreSQL claim, lease, retry and idempotency primitives. Replace
  the launcher-job/subprocess layer with direct workers after proving recovery.
  Coalesce periodic admissions with a database-leased scheduling tick that
  can progress independently of slow work. Keep per-lane resource and budget
  limits. Use separate workload identities where egress or permissions differ.
- Expose typed, versioned FastAPI domain routes for sources, jobs, model config,
  analytics, reviews and publication. Serve compiled admin UI assets from
  the private API deployment. Keep the analyst MCP as a scoped client of domain
  services with its own identity and private proposal permissions.
- Preserve the read-only serving and privileged publication boundary. Analyze
  build frequency, artifacts and rollback costs before replacing the always-on
  Hugo worker. Consolidate hosted/local inference after migration and explicit
  retirement or rehoming of local-only routes. Evaluate SearXNG separately.

## Delivery order

1. Deliver the existing Luna summary/context cutover and collect queue age,
   per-stage latency and spend, resource usage versus requests, database
   connections, egress requirements and publish latency. Keep current rollout
   and rollback scope.
2. Ship one end-to-end admin slice in development: draft a summary prompt
   revision, evaluate on frozen public articles, activate it, see the exact
   revision in job history, and roll back without overwriting history.
3. Prove direct claim, expired lease recovery, cancellation, retry and
   scheduler progress under load. Consolidate processing and retire intermediate
   launcher jobs after equivalent throughput and recovery are measured.
4. Move build/publication to an isolated job if latency and rollback match
   current requirements. Right-size fetch based on measured consumption.
   Replace the remaining admin screens workflow by workflow.

Target four steady application roles plus any required VPN lane. Preserve
replica redundancy where the service objective requires it. Treat the actual
Pod and memory savings as results to verify after rollout.
