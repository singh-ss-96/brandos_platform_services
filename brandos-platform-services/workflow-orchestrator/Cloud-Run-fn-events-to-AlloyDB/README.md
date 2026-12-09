# BrandOS Workflow Orchestrator

An Eventarc-triggered Cloud Run function that consumes Pub/Sub events, resolves approved events and active workflows from AlloyDB, invokes each active task's registered service, and writes execution results back to AlloyDB.

## Processing contract

1. Eventarc delivers a Pub/Sub `messagePublished` CloudEvent.
2. The function decodes the Pub/Sub message and looks up `event_registry` by `eventCode` (preferred) or `eventName`. If neither is present, the optional `DEFAULT_EVENT_CODE` can identify a dedicated topic's event.
3. It reads active workflows through `event_workflow_mapping`, then loads active tasks ordered by `sequence_number`.
4. Each task with `task_type = SERVICE_CALL` is invoked using an endpoint configured by the task service's `service_code`. The call includes an idempotency key and an OIDC identity token.
5. Workflow and task status, input, output, and errors are recorded in the execution tables.

Unknown events, unmapped events, invalid payloads, and task failures raise errors so Eventarc can retry according to trigger policy. Failed executions are recorded; automatic replay of a failed execution is intentionally blocked by the idempotency constraint and requires reconciliation. Do not retry failed executions blindly because a downstream service may already have completed a side effect.

## Expected event

Publish `eventCode` as a Pub/Sub attribute or in the JSON body. `eventName` is accepted as a fallback. The event-instance `eventId` is not used as the catalog `event_id`.

Example JSON body:

```json
{
  "eventCode": "INSIGHT_CREATED",
  "eventId": "evt-pg-20260115-00042",
  "insightId": "ins-2026-0042",
  "createdAt": "2026-01-15T10:30:00Z",
  "brand": "Example Brand",
  "summary": "Sample insight text"
}
```

## AlloyDB requirements

The existing catalog tables must be available in the configured PostgreSQL schema:

- `event_registry(event_id, event_name, event_code, status)`
- `event_workflow_mapping(event_id, workflow_id)`
- `workflow_registry(workflow_id, workflow_name, status)`
- `task_registry(task_id, workflow_id, task_name, task_type, execution_service_id, timeout_seconds, sequence_number, status)`
- `service_registry(service_id, service_code)`

Apply [`sql/001_workflow_execution_tables.sql`](./sql/001_workflow_execution_tables.sql) before deploying. It adds execution logging and a uniqueness constraint on `(pubsub_message_id, workflow_id)` for duplicate-delivery detection. Adjust the FK types or table schema if the catalog uses non-UUID IDs or a schema other than `public`.

`SERVICE_ENDPOINTS_JSON` maps service codes to HTTPS Cloud Run URLs, for example:

```json
{"INSIGHT-VALIDATION":"https://insight-validation-xxxxx-uc.a.run.app","INSIGHT-PERSISTENCE":"https://insight-persistence-xxxxx-uc.a.run.app"}
```

Downstream Cloud Run services must grant the orchestrator's runtime service account `roles/run.invoker`. The function obtains an OIDC identity token for each target URL.

## Configuration

| Variable | Required | Meaning |
|---|---|---|
| `ALLOYDB_INSTANCE` | Yes | Full AlloyDB instance resource name: `projects/.../locations/.../clusters/.../instances/...` |
| `DB_USER` | Yes | PostgreSQL user (use a Secret Manager-backed environment variable) |
| `DB_PASSWORD` | Yes | PostgreSQL password (use a Secret Manager-backed environment variable) |
| `DB_NAME` | Yes | Database name |
| `DB_SCHEMA` | No | PostgreSQL schema; defaults to `public` |
| `SERVICE_ENDPOINTS_JSON` | Yes for tasks | JSON mapping from service code to HTTPS Cloud Run URL |
| `DEFAULT_EVENT_CODE` | No | Event code for a dedicated-topic subscription when the message omits `eventCode` and `eventName` |
| `LOG_LEVEL` | No | Python log level; defaults to `INFO` |

The Cloud Run service must have private network access to AlloyDB, the AlloyDB connector API permission required by the connector, and permission to mint ID tokens. Use a dedicated least-privilege runtime service account.

## Local checks

```sh
python -m unittest discover -s tests -v
```

## Important implementation boundary

Workflow task definitions are metadata, not executable code. This service dispatches only `SERVICE_CALL` tasks to explicitly configured HTTPS service endpoints. Add a dedicated, reviewed handler for any additional task type rather than evaluating code or arbitrary URLs from database rows.
