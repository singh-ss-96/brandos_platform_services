# Pub/Sub events to BigQuery

An Eventarc-triggered Cloud Run function that resolves Pub/Sub events against a
BigQuery event registry, runs the active mapped workflows, and writes workflow
and task execution outcomes to BigQuery.

## Processing contract

1. Eventarc delivers a Pub/Sub `messagePublished` CloudEvent.
2. The function decodes the base64 JSON message and looks up the active or
   approved `Event_registry` row by `eventCode` (preferred) or `eventName`.
   A dedicated subscription can instead use `DEFAULT_EVENT_CODE`.
3. It reads active workflows through `event_workflow_mapping`, then loads
   active tasks ordered by `sequence_number`.
4. It invokes only `SERVICE_CALL` tasks, using HTTPS endpoints configured by
   `service_code`. Calls use an OIDC identity token and a stable task
   idempotency key.
5. Workflow and task inputs, outputs, statuses, and errors are recorded in
   `workflow_execution_registry` and `task_execution_registry`.

Unknown or ambiguous events, unmapped events, invalid messages, and workflow
failures raise an error so Eventarc can apply the configured retry policy.
Failed or in-progress executions are not replayed automatically; reconcile
them before redelivery because a downstream call may already have caused a
side effect.

## BigQuery catalog tables

The function expects these tables in the configured dataset:

| Table | Required columns |
| --- | --- |
| `Event_registry` | `event_id`, `event_name`, `event_code`, `status` |
| `event_workflow_mapping` | `event_id`, `workflow_id` |
| `workflow_registry` | `workflow_id`, `workflow_name`, `status` |
| `task_registry` | `task_id`, `workflow_id`, `task_name`, `task_type`, `execution_service_id`, `timeout_seconds`, `sequence_number`, `status` |
| `service_registry` | `service_id`, `service_code` |

Registry IDs should use compatible BigQuery types across joined tables; this
implementation expects `STRING` IDs. The event status must be `APPROVED` or
`ACTIVE`; workflow and task statuses must be `ACTIVE`.

Create the execution tables by replacing `PROJECT_ID` and `DATASET_ID` in
`sql/001_bigquery_execution_tables.sql` and running it in BigQuery. Set
`WORKFLOW_EXECUTION_TABLE` and `TASK_EXECUTION_TABLE` if you use different
execution table names. Other catalog table names can also be overridden with
the corresponding `*_TABLE` environment variables.

BigQuery does not enforce unique constraints. The function uses `MERGE` for
message/workflow and execution/task idempotency records, but this is not a
transactional exactly-once guarantee for concurrent duplicate deliveries.
Downstream task handlers should honor the supplied idempotency key.

## Configuration

| Variable | Required | Meaning |
| --- | --- | --- |
| `BQ_DATASET` | Yes | BigQuery dataset containing registry and execution tables |
| `BQ_PROJECT_ID` | No | Project containing the tables; defaults to `GOOGLE_CLOUD_PROJECT` or the client project |
| `DEFAULT_EVENT_CODE` | No | Event code for a dedicated topic when the message omits its event code and name |
| `SERVICE_ENDPOINTS_JSON` | For `SERVICE_CALL` tasks | JSON mapping from service code to HTTPS Cloud Run URL |
| `EVENT_REGISTRY_TABLE` | No | Event catalog table; defaults to `Event_registry` |
| `EVENT_WORKFLOW_MAPPING_TABLE` | No | Event/workflow mapping table; defaults to `event_workflow_mapping` |
| `WORKFLOW_REGISTRY_TABLE` | No | Workflow catalog table; defaults to `workflow_registry` |
| `TASK_REGISTRY_TABLE` | No | Task catalog table; defaults to `task_registry` |
| `SERVICE_REGISTRY_TABLE` | No | Service catalog table; defaults to `service_registry` |
| `WORKFLOW_EXECUTION_TABLE` | No | Workflow results table; defaults to `workflow_execution_registry` |
| `TASK_EXECUTION_TABLE` | No | Task results table; defaults to `task_execution_registry` |
| `LOG_LEVEL` | No | Python log level; defaults to `INFO` |

Example endpoint configuration:

```json
{"INSIGHT-VALIDATION":"https://insight-validation-xxxxx-uc.a.run.app"}
```

Grant the function runtime service account BigQuery job execution permission
and read/write access to the configured dataset. Grant it `roles/run.invoker`
on each downstream Cloud Run service. Use a dedicated runtime service account
and configure the Pub/Sub Eventarc trigger with the desired retry policy.

## Deploy

From this directory, deploy with the Gen 2 function runtime:

```powershell
gcloud functions deploy events-to-bigquery `
  --gen2 `
  --runtime=python312 `
  --region=REGION `
  --source=. `
  --entry-point=handle_pubsub `
  --trigger-topic=PUBSUB_TOPIC `
  --service-account=RUNTIME_SERVICE_ACCOUNT `
  --set-env-vars=BQ_DATASET=DATASET_ID,BQ_PROJECT_ID=PROJECT_ID
```

Add `SERVICE_ENDPOINTS_JSON` and any other optional settings for the registered
workflows. Verify the CloudEvent trigger and permissions before publishing
production events.

## Local checks

```powershell
python -m unittest discover -s tests -v
```
