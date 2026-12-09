# Workflow Orchestrator: Deployment Requirements

This document records the infrastructure and operational dependencies for deploying `workflow-orchestrator`. It complements [README.md](./README.md). Confirm actual project IDs, regions, network ranges, resource names, and secret names with the platform team before deployment.

## Deployment architecture

A Python 3.12 Functions Framework app (containerized by the included Dockerfile) runs as a Cloud Run function/service. An Eventarc trigger receives Pub/Sub `messagePublished` CloudEvents. The handler resolves event/workflow/task metadata from AlloyDB, invokes configured downstream Cloud Run services, and records execution state in AlloyDB.

## Google Cloud resources and APIs

Provision the following in the approved project(s) and region(s):

- Pub/Sub topic (for example `pg-insights-events`) and a publisher identity for the producer. Messages must carry `eventCode` or `eventName`, unless the dedicated-topic `DEFAULT_EVENT_CODE` is configured.
- Cloud Run function/service built from this directory, plus an Eventarc trigger targeting it for the topic.
- Reachable AlloyDB cluster/instance and PostgreSQL database.
- HTTPS Cloud Run services for task definitions of type `SERVICE_CALL`.
- Secret Manager secrets for credentials and Cloud Logging/Monitoring for observability.

Enable APIs required by the chosen deployment process and resources. These commonly include Cloud Run, Eventarc, Pub/Sub, AlloyDB, Secret Manager, Cloud Build, Artifact Registry, Cloud Logging, IAM and IAM Credentials. Confirm the final API list, quotas, service-agent provisioning, and organization-policy approvals with the project/platform owners.

## Identity and IAM

Use distinct least-privilege identities for CI/deployment, Eventarc delivery, and runtime; do not use user credentials, default service identities, or downloaded service-account keys in production.

- **CI/deployer:** permission to build/publish the image, deploy/update the Cloud Run revision and trigger, configure the trigger identity, and grant the necessary service bindings. Prefer short-lived workload identity federation.
- **Eventarc trigger identity:** event-receiving permissions required for the Pub/Sub trigger and permission to invoke the target Cloud Run service. Confirm Eventarc and Pub/Sub service-agent roles are present.
- **Runtime identity:** AlloyDB client/connect access to the target instance (and any connector-required service-usage permission); access to only the required Secret Manager secrets; and the platform-supported permission to mint OIDC ID tokens for downstream service audiences. Do not grant project Editor, database-owner, or service-account-key access.
- **Downstream services:** grant the orchestrator runtime identity Cloud Run Invoker on each target service. The handler sends an OIDC token with the target URL as audience; verify the receiver validates identity and audience.

## Network

- Configure private Cloud Run egress/VPC connectivity, routes, DNS, and firewall rules needed to reach AlloyDB. Confirm host/IP, port and network path. Do not expose AlloyDB publicly to simplify connectivity.
- Provide approved outbound access to Google APIs (AlloyDB connector, Secret Manager) and configured downstream HTTPS endpoints. Apply Private Google Access/Private Service Connect or the approved egress path where required.
- Configure Cloud Run ingress to permit Eventarc invocation while restricting unintended public access; test the trigger after ingress changes.
- Verify Cloud Run, Eventarc, Pub/Sub and AlloyDB regional compatibility. Consider latency and egress costs if regions differ.

## Database prerequisites

The configured PostgreSQL database/schema must provide the columns used by the service:

- `event_registry(event_id, event_name, event_code, status)`
- `event_workflow_mapping(event_id, workflow_id)`
- `workflow_registry(workflow_id, workflow_name, status)`
- `task_registry(task_id, workflow_id, task_name, task_type, execution_service_id, timeout_seconds, sequence_number, status)`
- `service_registry(service_id, service_code)`

Apply [`sql/001_workflow_execution_tables.sql`](./sql/001_workflow_execution_tables.sql) before rollout. It creates execution logging and duplicate-delivery protection. Review and align its schema (defaults to `public`) and identifier/foreign-key types with the existing catalog. Run migrations through the approved database change process, not at application startup.

Verify active event rows, workflow mappings, workflows, tasks, and service rows. For every active `SERVICE_CALL` task, the referenced service code must have a configured endpoint. Confirm status values and lookup semantics match the service queries.

## Runtime configuration and secrets

Set these Cloud Run environment variables per environment:

| Variable | Requirement |
|---|---|
| `ALLOYDB_INSTANCE` | Required; full resource path `projects/.../locations/.../clusters/.../instances/...` |
| `DB_NAME` | Required PostgreSQL database name |
| `DB_USER` | Required; inject from Secret Manager |
| `DB_PASSWORD` | Required; inject from Secret Manager |
| `DB_SCHEMA` | Optional; defaults to `public`; must match the validated schema |
| `SERVICE_ENDPOINTS_JSON` | Required when executing tasks; JSON map from service code to HTTPS Cloud Run URL |
| `DEFAULT_EVENT_CODE` | Optional; only for dedicated-topic messages lacking `eventCode` and `eventName` |
| `LOG_LEVEL` | Optional; defaults to `INFO` |

Example (replace URLs with environment values):

```json
{"INSIGHT-VALIDATION":"https://insight-validation-xxxxx-uc.a.run.app","INSIGHT-PERSISTENCE":"https://insight-persistence-xxxxx-uc.a.run.app"}
```

Store credentials in Secret Manager, grant the runtime identity per-secret access, and use managed secret references/versioning. Do not put secret values in source, images, logs, or plaintext CI variables. Validate required configuration and endpoint JSON before promoting a revision.

## Build and Cloud Run settings

- Build from the reviewed commit using the repository CI or approved Cloud Build process. Build context is `workflow-orchestrator/Cloud Run fn/`. The supplied Dockerfile uses Python 3.12; `requirements.txt` contains the Functions Framework, AlloyDB Python Connector/`pg8000`, Google authentication libraries, and `requests`. Keep versions managed in that file.
- Deploy with the CloudEvent entry point and startup command defined by the service files. Preserve the correct port/startup behavior; validate the deployed revision with an event.
- Set CPU, memory, request timeout, concurrency, min/max instances, and scaling against event volume, task duration, downstream limits, and AlloyDB connection capacity. Avoid scaling/concurrency settings that exhaust database connections. Align the Cloud Run timeout with Eventarc retry policy and expected task duration.
- Keep unit-test and compile checks in CI; run environment-specific integration checks before release. Deploy production only from an approved commit.

## Eventarc and processing readiness

1. Configure Eventarc for the correct Pub/Sub topic, target service, trigger identity, and retry/dead-letter policy per operational standards. Delivery can be repeated; do not assume exactly-once processing.
2. Confirm producer payloads contain `eventCode` (preferred) or `eventName`. The event-instance `eventId` is not the catalog `event_id`.
3. Confirm an active event, active event-workflow mapping, active workflow and active tasks exist.
4. Confirm task rows use supported `SERVICE_CALL` type, valid sequence numbers/timeouts, and service codes with HTTPS endpoint mappings.
5. Confirm each downstream service accepts the OIDC identity and idempotency key and handles repeated delivery safely.

## Operations and go-live checklist

Monitor Cloud Run request/error counts, latency and scaling; Eventarc delivery failures/retries; Pub/Sub backlog; AlloyDB connectivity/capacity; downstream failures; and structured logs. Define alerts and an on-call owner. Avoid logging credentials or sensitive payload fields.

Before production, test in non-production: a representative event, unknown event, event with no active workflow, downstream timeout, and duplicate delivery. Verify successful and failed execution rows, retries, and dead-letter handling. Failed executions are recorded and the uniqueness constraint prevents blind automatic replay for the same message/workflow; downstream side effects may already have happened. Define reconciliation before replay.

- [ ] Project, region, APIs, quotas and organization-policy approvals confirmed.
- [ ] Topic, producer publisher identity, payload contract and Eventarc trigger tested.
- [ ] Cloud Run revision deployed; runtime and trigger identities have least-privilege access.
- [ ] Pri

## Business-owner requirements and decisions

The items in this section require business-owner definition and approval. They are distinct from the platform/engineering deployment prerequisites above. Record the approved decision, accountable owner, and date for each item before production onboarding.

### Event meaning and contract

- Identify the business event owner and the authoritative producer/source system for each event.
- Approve the event name/code, business purpose, triggering business condition, and when the event must (and must not) be emitted. Define what counts as a new or corrected event.
- Approve the required payload fields and their business meaning, formats, units, allowed values, nullability, and validation rules. Identify the business correlation/entity identifiers and distinguish them from catalog identifiers.
- Identify whether payload fields contain personal, confidential, regulated, or otherwise sensitive information. Approve minimization, permitted use, retention, masking/redaction, and who may consume the data in line with organizational policy.
- Define the expected event volume/seasonality and business impact of late, missing, duplicate, or out-of-order events. These inputs inform technical capacity and delivery policy but do not replace platform sizing.

### Workflow and task behavior

- Name the accountable business owner for each workflow and approve the workflow purpose, start conditions, completion outcome, and cases where it must not run.
- Approve which event(s) start each workflow and the event-to-workflow mapping; confirm whether one event is allowed to start multiple workflows.
- Define task order and business dependencies, task outcomes, required inputs/outputs, decision rules, and the business meaning of success, failure, cancellation, and timeout.
- Identify exception paths, human approvals, escalation criteria, and the business contact/team responsible for resolving each exception.
- Define business acceptance criteria and representative scenarios for testing, including expected persisted results and downstream effects. Engineering translates approved behavior into task configuration and implementation.

### Consumer, ownership, and lifecycle governance

- Approve which business consumers are entitled to receive/use each event and the purpose for each subscription. Identify the accountable consumer owner and support contact.
- Assign primary/secondary ownership, product owner, support group, and escalation contact for each business asset (events, workflows, and tasks); keep ownership current.
- Approve lifecycle/status transitions and governance for draft, approval, activation, suspension, deprecation, and retirement of events/workflows/tasks. Define who may approve changes and required notice to affected consumers.
- Identify the business approver for schema and workflow changes, compatibility expectations for consumers, and the change-notification period before breaking changes.

### Business operations and service expectations

- Define business service expectations: acceptable processing delay, business-hours/critical-period coverage, impact/severity of missed processing, and the required escalation response. Platform teams convert these into measurable technical SLOs and alerts.
- Decide the business disposition for duplicate events and repeated workflow effects (for example, whether repeated insight creation is a no-op, update, or separate business record). Confirm downstream actions are safe before enabling retries or replay.
- Approve who can request/review a replay or reconciliation, how business state is checked first, and what audit evidence is required. Technical idempotency controls alone do not decide whether a business action should be repeated.
- Identify a business UAT approver and obtain sign-off on end-to-end scenarios and operational readiness before production launch.

Business owners do not approve cloud IAM grants, network topology, secret handling, database roles, or infrastructure sizing; those remain with the designated platform, security, and engineering owners, informed by the business inputs above.
