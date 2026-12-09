import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any

import functions_framework
import requests
from google.auth.transport.requests import Request
from google.cloud import bigquery
from google.oauth2 import id_token

from processing import (
    WorkflowError,
    decode_pubsub_event,
    event_lookup_key,
    parse_service_endpoints,
    task_timeout_seconds,
)

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("brandos.workflow_orchestrator.bigquery")

_TABLE_ENV = {
    "event_registry": "EVENT_REGISTRY_TABLE",
    "event_workflow_mapping": "EVENT_WORKFLOW_MAPPING_TABLE",
    "workflow_registry": "WORKFLOW_REGISTRY_TABLE",
    "task_registry": "TASK_REGISTRY_TABLE",
    "service_registry": "SERVICE_REGISTRY_TABLE",
    "workflow_execution_registry": "WORKFLOW_EXECUTION_TABLE",
    "task_execution_registry": "TASK_EXECUTION_TABLE",
}
_DEFAULT_TABLES = {
    "event_registry": "Event_registry",
    "event_workflow_mapping": "event_workflow_mapping",
    "workflow_registry": "workflow_registry",
    "task_registry": "task_registry",
    "service_registry": "service_registry",
    "workflow_execution_registry": "workflow_execution_registry",
    "task_execution_registry": "task_execution_registry",
}


def _tables(client: bigquery.Client) -> dict[str, str]:
    project = os.getenv("BQ_PROJECT_ID") or os.getenv("GOOGLE_CLOUD_PROJECT") or client.project
    dataset = os.getenv("BQ_DATASET", "")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", project or ""):
        raise RuntimeError("BQ_PROJECT_ID must be a valid BigQuery project ID")
    if not re.fullmatch(r"[A-Za-z0-9_]+", dataset):
        raise RuntimeError("BQ_DATASET must be a valid BigQuery dataset ID")

    tables = {}
    for key, env_name in _TABLE_ENV.items():
        name = os.getenv(env_name, _DEFAULT_TABLES[key])
        if not re.fullmatch(r"[A-Za-z0-9_]+", name):
            raise RuntimeError(f"{env_name} must be a simple BigQuery table name")
        tables[key] = f"`{project}.{dataset}.{name}`"
    return tables


def _query(
    client: bigquery.Client,
    sql: str,
    parameters: list[bigquery.ScalarQueryParameter] | None = None,
) -> list[Any]:
    config = bigquery.QueryJobConfig(query_parameters=parameters or [])
    return list(client.query(sql, job_config=config).result())


def _update(
    client: bigquery.Client,
    sql: str,
    parameters: list[bigquery.ScalarQueryParameter],
) -> None:
    config = bigquery.QueryJobConfig(query_parameters=parameters)
    job = client.query(sql, job_config=config)
    job.result()
    if job.num_dml_affected_rows != 1:
        raise WorkflowError("BigQuery execution status update did not affect one row")


def _string_parameter(name: str, value: str) -> bigquery.ScalarQueryParameter:
    return bigquery.ScalarQueryParameter(name, "STRING", value)


def _json_parameter(name: str, value: dict[str, Any]) -> bigquery.ScalarQueryParameter:
    return _string_parameter(name, json.dumps(value, separators=(",", ":")))


def _event_record(
    client: bigquery.Client,
    tables: dict[str, str],
    key_type: str,
    key_value: str,
) -> Any:
    column = "event_code" if key_type == "event_code" else "event_name"
    records = _query(
        client,
        f"SELECT event_id, event_name, event_code "
        f"FROM {tables['event_registry']} "
        f"WHERE {column} = @event_key "
        "AND UPPER(status) IN ('APPROVED', 'ACTIVE') "
        "LIMIT 2",
        [_string_parameter("event_key", key_value)],
    )
    if not records:
        raise WorkflowError(f"No approved event found for {key_type}={key_value}")
    if len(records) > 1:
        raise WorkflowError(f"Event lookup is ambiguous for {key_type}={key_value}")
    return records[0]


def _workflows(
    client: bigquery.Client,
    tables: dict[str, str],
    event_id: str,
) -> list[Any]:
    return _query(
        client,
        f"SELECT w.workflow_id, w.workflow_name "
        f"FROM {tables['event_workflow_mapping']} AS m "
        f"JOIN {tables['workflow_registry']} AS w "
        "ON w.workflow_id = m.workflow_id "
        "WHERE m.event_id = @event_id AND UPPER(w.status) = 'ACTIVE' "
        "ORDER BY w.workflow_id",
        [_string_parameter("event_id", event_id)],
    )


def _tasks(
    client: bigquery.Client,
    tables: dict[str, str],
    workflow_id: str,
) -> list[Any]:
    return _query(
        client,
        f"SELECT t.task_id, t.task_name, t.task_type, t.execution_service_id, "
        f"t.timeout_seconds, s.service_code "
        f"FROM {tables['task_registry']} AS t "
        f"JOIN {tables['service_registry']} AS s "
        "ON s.service_id = t.execution_service_id "
        "WHERE t.workflow_id = @workflow_id AND UPPER(t.status) = 'ACTIVE' "
        "ORDER BY t.sequence_number, t.task_id",
        [_string_parameter("workflow_id", workflow_id)],
    )


def _insert_workflow_execution(
    client: bigquery.Client,
    tables: dict[str, str],
    message_id: str,
    event_id: str,
    workflow_id: str,
    payload: dict[str, Any],
) -> tuple[str, bool]:
    execution_id = str(uuid.uuid4())
    _query(
        client,
        f"MERGE {tables['workflow_execution_registry']} AS target "
        "USING (SELECT @execution_id AS execution_id, "
        "@pubsub_message_id AS pubsub_message_id, @event_id AS event_id, "
        "@workflow_id AS workflow_id, PARSE_JSON(@input_payload) AS input_payload, "
        "@started_at AS started_at) AS source "
        "ON target.pubsub_message_id = source.pubsub_message_id "
        "AND target.workflow_id = source.workflow_id "
        "WHEN NOT MATCHED THEN INSERT "
        "(execution_id, pubsub_message_id, event_id, workflow_id, status, "
        "input_payload, started_at) "
        "VALUES (source.execution_id, source.pubsub_message_id, source.event_id, "
        "source.workflow_id, 'RUNNING', source.input_payload, source.started_at)",
        [
            _string_parameter("execution_id", execution_id),
            _string_parameter("pubsub_message_id", message_id),
            _string_parameter("event_id", event_id),
            _string_parameter("workflow_id", workflow_id),
            _json_parameter("input_payload", payload),
            bigquery.ScalarQueryParameter(
                "started_at", "TIMESTAMP", datetime.now(timezone.utc)
            ),
        ],
    )
    records = _query(
        client,
        f"SELECT execution_id, status "
        f"FROM {tables['workflow_execution_registry']} "
        "WHERE pubsub_message_id = @pubsub_message_id AND workflow_id = @workflow_id "
        "LIMIT 2",
        [
            _string_parameter("pubsub_message_id", message_id),
            _string_parameter("workflow_id", workflow_id),
        ],
    )
    if len(records) != 1:
        raise WorkflowError(
            "Workflow execution idempotency record is missing or duplicated"
        )
    existing_id = str(records[0]["execution_id"])
    status = str(records[0]["status"])
    if status == "SUCCEEDED":
        return existing_id, False
    if existing_id != execution_id:
        raise WorkflowError(
            f"Previous delivery for workflow {workflow_id} is {status}; "
            "reconcile it before replay"
        )
    return existing_id, True


def _insert_task_execution(
    client: bigquery.Client,
    tables: dict[str, str],
    execution_id: str,
    task_id: str,
    payload: dict[str, Any],
) -> None:
    _query(
        client,
        f"MERGE {tables['task_execution_registry']} AS target "
        "USING (SELECT @task_execution_id AS task_execution_id, "
        "@execution_id AS execution_id, @task_id AS task_id, "
        "PARSE_JSON(@input_payload) AS input_payload, @started_at AS started_at) AS source "
        "ON target.execution_id = source.execution_id AND target.task_id = source.task_id "
        "WHEN NOT MATCHED THEN INSERT "
        "(task_execution_id, execution_id, task_id, status, input_payload, started_at) "
        "VALUES (source.task_execution_id, source.execution_id, source.task_id, "
        "'RUNNING', source.input_payload, source.started_at)",
        [
            _string_parameter("task_execution_id", str(uuid.uuid4())),
            _string_parameter("execution_id", execution_id),
            _string_parameter("task_id", task_id),
            _json_parameter("input_payload", payload),
            bigquery.ScalarQueryParameter(
                "started_at", "TIMESTAMP", datetime.now(timezone.utc)
            ),
        ],
    )


def _update_task_execution(
    client: bigquery.Client,
    tables: dict[str, str],
    execution_id: str,
    task_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    assignments = ["status = @status", "completed_at = @completed_at"]
    parameters = [
        _string_parameter("status", status),
        bigquery.ScalarQueryParameter(
            "completed_at", "TIMESTAMP", datetime.now(timezone.utc)
        ),
        _string_parameter("execution_id", execution_id),
        _string_parameter("task_id", task_id),
    ]
    if output is not None:
        assignments.append("output_payload = PARSE_JSON(@output_payload)")
        parameters.append(_json_parameter("output_payload", output))
    if error is not None:
        assignments.append("error_message = @error_message")
        parameters.append(_string_parameter("error_message", error[:2000]))
    _update(
        client,
        f"UPDATE {tables['task_execution_registry']} "
        f"SET {', '.join(assignments)} "
        "WHERE execution_id = @execution_id AND task_id = @task_id "
        "AND status = 'RUNNING'",
        parameters,
    )


def _update_workflow_execution(
    client: bigquery.Client,
    tables: dict[str, str],
    execution_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    assignments = ["status = @status", "completed_at = @completed_at"]
    parameters = [
        _string_parameter("status", status),
        bigquery.ScalarQueryParameter(
            "completed_at", "TIMESTAMP", datetime.now(timezone.utc)
        ),
        _string_parameter("execution_id", execution_id),
    ]
    if output is not None:
        assignments.append("output_payload = PARSE_JSON(@output_payload)")
        parameters.append(_json_parameter("output_payload", output))
    if error is not None:
        assignments.append("error_message = @error_message")
        parameters.append(_string_parameter("error_message", error[:2000]))
    _update(
        client,
        f"UPDATE {tables['workflow_execution_registry']} "
        f"SET {', '.join(assignments)} "
        "WHERE execution_id = @execution_id AND status = 'RUNNING'",
        parameters,
    )


def _execute_task(
    task: Any,
    execution_id: str,
    payload: dict[str, Any],
    endpoints: dict[str, str],
) -> dict[str, Any]:
    task_id = str(task["task_id"])
    task_name = task["task_name"]
    task_type = task["task_type"]
    service_code = task["service_code"]
    if str(task_type).upper() != "SERVICE_CALL":
        raise WorkflowError(f"Unsupported task_type={task_type} for task {task_name}")
    endpoint = endpoints.get(service_code)
    if not endpoint:
        raise WorkflowError(f"No HTTPS endpoint configured for service_code={service_code}")

    body = {
        "workflowExecutionId": execution_id,
        "taskId": task_id,
        "taskName": task_name,
        "idempotencyKey": f"{execution_id}:{task_id}",
        "event": payload,
    }
    token = id_token.fetch_id_token(Request(), endpoint)
    response = requests.post(
        endpoint,
        json=body,
        headers={"Authorization": f"Bearer {token}"},
        timeout=task_timeout_seconds(task["timeout_seconds"]),
    )
    response.raise_for_status()
    try:
        result = response.json()
    except requests.exceptions.JSONDecodeError:
        result = {"status_code": response.status_code}
    if not isinstance(result, dict):
        raise WorkflowError(f"Service response for task {task_name} must be a JSON object")
    return result


def _run_workflow(
    client: bigquery.Client,
    tables: dict[str, str],
    message_id: str,
    event_id: str,
    workflow: Any,
    payload: dict[str, Any],
    endpoints: dict[str, str],
) -> None:
    workflow_id = str(workflow["workflow_id"])
    workflow_name = workflow["workflow_name"]
    execution_id: str | None = None
    try:
        execution_id, created = _insert_workflow_execution(
            client, tables, message_id, event_id, workflow_id, payload
        )
        if not created:
            logger.info(
                "Workflow already completed; skipping duplicate delivery",
                extra={"execution_id": execution_id, "workflow_id": workflow_id},
            )
            return

        tasks = _tasks(client, tables, workflow_id)
        if not tasks:
            raise WorkflowError(f"Active workflow has no active tasks: {workflow_name}")

        task_input = payload
        for task in tasks:
            task_id = str(task["task_id"])
            _insert_task_execution(client, tables, execution_id, task_id, task_input)
            try:
                task_output = _execute_task(task, execution_id, task_input, endpoints)
            except Exception as exc:
                _update_task_execution(
                    client, tables, execution_id, task_id, "FAILED", error=str(exc)
                )
                raise

            _update_task_execution(
                client,
                tables,
                execution_id,
                task_id,
                "SUCCEEDED",
                output=task_output,
            )
            task_input = {"event": payload, "previousTaskOutput": task_output}

        _update_workflow_execution(
            client, tables, execution_id, "SUCCEEDED", output=task_input
        )
        logger.info(
            "Workflow completed",
            extra={"execution_id": execution_id, "workflow_id": workflow_id},
        )
    except Exception as exc:
        if execution_id is not None:
            _update_workflow_execution(
                client, tables, execution_id, "FAILED", error=str(exc)
            )
        raise


@functions_framework.cloud_event
def handle_pubsub(cloud_event: Any) -> None:
    """Resolve an Eventarc Pub/Sub message to active workflows and run them."""
    data = cloud_event.data
    if not isinstance(data, dict):
        raise WorkflowError("Eventarc CloudEvent data must be an object")

    message_id, payload, attributes = decode_pubsub_event(data, cloud_event["id"])
    key_type, key_value = event_lookup_key(
        payload,
        attributes,
        os.getenv("DEFAULT_EVENT_CODE"),
    )
    endpoints = parse_service_endpoints(os.getenv("SERVICE_ENDPOINTS_JSON", "{}"))
    project = os.getenv("BQ_PROJECT_ID") or os.getenv("GOOGLE_CLOUD_PROJECT")
    client = bigquery.Client(project=project)
    tables = _tables(client)

    event = _event_record(client, tables, key_type, key_value)
    event_id = str(event["event_id"])
    workflows = _workflows(client, tables, event_id)
    if not workflows:
        raise WorkflowError(f"No active workflows are mapped to event {event['event_name']}")

    failures = []
    for workflow in workflows:
        try:
            _run_workflow(
                client,
                tables,
                message_id,
                event_id,
                workflow,
                payload,
                endpoints,
            )
        except Exception as exc:
            logger.exception(
                "Workflow execution failed",
                extra={
                    "workflow_id": str(workflow["workflow_id"]),
                    "workflow_name": workflow["workflow_name"],
                },
            )
            failures.append((str(workflow["workflow_id"]), exc))
    if failures:
        failed_ids = ", ".join(workflow_id for workflow_id, _ in failures)
        raise WorkflowError(
            f"{len(failures)} mapped workflow(s) failed: {failed_ids}"
        ) from failures[0][1]
