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
from google.cloud.alloydb.connector import Connector, IPTypes
from google.oauth2 import id_token

from processing import (
    WorkflowError,
    decode_pubsub_event,
    event_lookup_key,
    parse_service_endpoints,
    task_timeout_seconds,
)

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("brandos.workflow_orchestrator")

_connector: Connector | None = None
_schema = os.getenv("DB_SCHEMA", "public")
if not re.fullmatch(r"[a-z_][a-z0-9_]*", _schema):
    raise RuntimeError("DB_SCHEMA must be a lowercase PostgreSQL identifier")
_schema_sql = f'"{_schema}"'


def _db_connection():
    global _connector
    if _connector is None:
        _connector = Connector()
    required = ("ALLOYDB_INSTANCE", "DB_USER", "DB_PASSWORD", "DB_NAME")
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise RuntimeError(f"Missing required database configuration: {', '.join(missing)}")
    return _connector.connect(
        os.environ["ALLOYDB_INSTANCE"],
        "pg8000",
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        db=os.environ["DB_NAME"],
        ip_type=IPTypes.PRIVATE,
    )


def _event_record(cursor, key_type: str, key_value: str):
    column = "event_code" if key_type == "event_code" else "event_name"
    cursor.execute(
        f"SELECT event_id, event_name, event_code "
        f"FROM {_schema_sql}.event_registry "
        f"WHERE {column} = %s AND UPPER(status) IN ('APPROVED', 'ACTIVE') "
        "LIMIT 2",
        (key_value,),
    )
    records = cursor.fetchall()
    if not records:
        raise WorkflowError(f"No approved event found for {key_type}={key_value}")
    if len(records) > 1:
        raise WorkflowError(f"Event lookup is ambiguous for {key_type}={key_value}")
    return records[0]


def _workflows(cursor, event_id: Any):
    cursor.execute(
        f"SELECT w.workflow_id, w.workflow_name "
        f"FROM {_schema_sql}.event_workflow_mapping m "
        f"JOIN {_schema_sql}.workflow_registry w ON w.workflow_id = m.workflow_id "
        "WHERE m.event_id = %s AND UPPER(w.status) = 'ACTIVE' "
        "ORDER BY w.workflow_id",
        (event_id,),
    )
    return cursor.fetchall()


def _tasks(cursor, workflow_id: Any):
    cursor.execute(
        f"SELECT t.task_id, t.task_name, t.task_type, t.execution_service_id, "
        f"t.timeout_seconds, s.service_code "
        f"FROM {_schema_sql}.task_registry t "
        f"JOIN {_schema_sql}.service_registry s "
        "ON s.service_id = t.execution_service_id "
        "WHERE t.workflow_id = %s AND UPPER(t.status) = 'ACTIVE' "
        "ORDER BY t.sequence_number, t.task_id",
        (workflow_id,),
    )
    return cursor.fetchall()


def _insert_workflow_execution(cursor, message_id, event_id, workflow_id, payload):
    execution_id = str(uuid.uuid4())
    cursor.execute(
        f"INSERT INTO {_schema_sql}.workflow_execution_registry "
        "(execution_id, pubsub_message_id, event_id, workflow_id, status, input_payload, started_at) "
        "VALUES (%s, %s, %s, %s, 'RUNNING', %s::jsonb, %s) "
        "ON CONFLICT (pubsub_message_id, workflow_id) DO NOTHING "
        "RETURNING execution_id",
        (
            execution_id,
            message_id,
            event_id,
            workflow_id,
            json.dumps(payload),
            datetime.now(timezone.utc),
        ),
    )
    result = cursor.fetchone()
    if result:
        return result[0], True

    cursor.execute(
        f"SELECT execution_id, status FROM {_schema_sql}.workflow_execution_registry "
        "WHERE pubsub_message_id = %s AND workflow_id = %s",
        (message_id, workflow_id),
    )
    existing = cursor.fetchone()
    if existing is None:
        raise WorkflowError("Could not retrieve existing idempotency record")
    execution_id, status = existing
    if status == "SUCCEEDED":
        return execution_id, False
    raise WorkflowError(
        f"Previous delivery for workflow {workflow_id} is {status}; retry or reconcile it before replay"
    )


def _execute_task(task, execution_id, payload, endpoints):
    task_id, task_name, task_type, _service_id, timeout, service_code = task
    if str(task_type).upper() != "SERVICE_CALL":
        raise WorkflowError(f"Unsupported task_type={task_type} for task {task_name}")
    endpoint = endpoints.get(service_code)
    if not endpoint:
        raise WorkflowError(f"No HTTPS endpoint configured for service_code={service_code}")

    body = {
        "workflowExecutionId": str(execution_id),
        "taskId": str(task_id),
        "taskName": task_name,
        "idempotencyKey": f"{execution_id}:{task_id}",
        "event": payload,
    }
    token = id_token.fetch_id_token(Request(), endpoint)
    response = requests.post(
        endpoint,
        json=body,
        headers={"Authorization": f"Bearer {token}"},
        timeout=task_timeout_seconds(timeout),
    )
    response.raise_for_status()
    try:
        result = response.json()
    except requests.exceptions.JSONDecodeError:
        result = {"status_code": response.status_code}
    return result


def _run_workflow(connection, message_id, event_id, workflow, payload, endpoints):
    workflow_id, workflow_name = workflow
    cursor = connection.cursor()
    try:
        execution_id, created = _insert_workflow_execution(
            cursor, message_id, event_id, workflow_id, payload
        )
        connection.commit()
        if not created:
            logger.info(
                "Workflow already completed; skipping duplicate delivery",
                extra={"execution_id": str(execution_id), "workflow_id": str(workflow_id)},
            )
            return

        tasks = _tasks(cursor, workflow_id)
        if not tasks:
            raise WorkflowError(f"Active workflow has no active tasks: {workflow_name}")

        task_input = payload
        for task in tasks:
            task_id, task_name = task[0], task[1]
            cursor.execute(
                f"INSERT INTO {_schema_sql}.task_execution_registry "
                "(task_execution_id, execution_id, task_id, status, input_payload, started_at) "
                "VALUES (%s, %s, %s, 'RUNNING', %s::jsonb, %s) "
                "ON CONFLICT (execution_id, task_id) DO NOTHING",
                (
                    str(uuid.uuid4()),
                    execution_id,
                    task_id,
                    json.dumps(task_input),
                    datetime.now(timezone.utc),
                ),
            )
            connection.commit()
            try:
                task_output = _execute_task(task, execution_id, task_input, endpoints)
            except Exception as exc:
                cursor.execute(
                    f"UPDATE {_schema_sql}.task_execution_registry "
                    "SET status = 'FAILED', error_message = %s, completed_at = %s "
                    "WHERE execution_id = %s AND task_id = %s AND status = 'RUNNING'",
                    (str(exc)[:2000], datetime.now(timezone.utc), execution_id, task_id),
                )
                connection.commit()
                raise

            cursor.execute(
                f"UPDATE {_schema_sql}.task_execution_registry "
                "SET status = 'SUCCEEDED', output_payload = %s::jsonb, completed_at = %s "
                "WHERE execution_id = %s AND task_id = %s AND status = 'RUNNING'",
                (
                    json.dumps(task_output),
                    datetime.now(timezone.utc),
                    execution_id,
                    task_id,
                ),
            )
            connection.commit()
            task_input = {"event": payload, "previousTaskOutput": task_output}

        cursor.execute(
            f"UPDATE {_schema_sql}.workflow_execution_registry "
            "SET status = 'SUCCEEDED', output_payload = %s::jsonb, completed_at = %s "
            "WHERE execution_id = %s",
            (
                json.dumps(task_input),
                datetime.now(timezone.utc),
                execution_id,
            ),
        )
        connection.commit()
        logger.info(
            "Workflow completed",
            extra={"execution_id": str(execution_id), "workflow_id": str(workflow_id)},
        )
    except Exception as exc:
        connection.rollback()
        if "execution_id" in locals():
            cursor.execute(
                f"UPDATE {_schema_sql}.workflow_execution_registry "
                "SET status = 'FAILED', error_message = %s, completed_at = %s "
                "WHERE execution_id = %s AND status = 'RUNNING'",
                (str(exc)[:2000], datetime.now(timezone.utc), execution_id),
            )
            connection.commit()
        raise
    finally:
        cursor.close()


@functions_framework.cloud_event
def handle_pubsub(cloud_event):
    """Resolve an Eventarc Pub/Sub message to active workflows and execute them."""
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

    connection = _db_connection()
    try:
        cursor = connection.cursor()
        try:
            event = _event_record(cursor, key_type, key_value)
            workflows = _workflows(cursor, event[0])
            if not workflows:
                raise WorkflowError(f"No active workflows are mapped to event {event[1]}")
            connection.commit()
        finally:
            cursor.close()

        failures = []
        for workflow in workflows:
            workflow_id, workflow_name = workflow
            try:
                _run_workflow(connection, message_id, event[0], workflow, payload, endpoints)
            except Exception as exc:
                logger.exception(
                    "Workflow execution failed",
                    extra={
                        "workflow_id": str(workflow_id),
                        "workflow_name": workflow_name,
                    },
                )
                failures.append((str(workflow_id), exc))
        if failures:
            failed_ids = ", ".join(workflow_id for workflow_id, _ in failures)
            raise WorkflowError(
                f"{len(failures)} mapped workflow(s) failed: {failed_ids}"
            ) from failures[0][1]
    finally:
        connection.close()
