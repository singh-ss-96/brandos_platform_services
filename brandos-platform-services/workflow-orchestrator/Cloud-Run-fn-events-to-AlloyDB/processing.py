import base64
import binascii
import json
from typing import Any


class WorkflowError(Exception):
    pass


def decode_pubsub_event(data: dict[str, Any], cloud_event_id: str | None = None) -> tuple[str, dict[str, Any], dict[str, str]]:
    message = data.get("message")
    if not isinstance(message, dict):
        raise WorkflowError("Eventarc payload is missing the Pub/Sub message object")

    encoded = message.get("data")
    if not isinstance(encoded, str):
        raise WorkflowError("Pub/Sub message is missing base64-encoded data")

    try:
        raw = base64.b64decode(encoded, validate=True)
        payload = json.loads(raw)
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise WorkflowError("Pub/Sub message data must be valid base64-encoded JSON") from exc

    if not isinstance(payload, dict):
        raise WorkflowError("Pub/Sub event JSON must be an object")

    message_id = message.get("messageId") or cloud_event_id
    if not isinstance(message_id, str) or not message_id.strip():
        raise WorkflowError("Pub/Sub message ID or CloudEvent ID is required for idempotency")

    raw_attributes = message.get("attributes") or {}
    if not isinstance(raw_attributes, dict):
        raise WorkflowError("Pub/Sub message attributes must be an object")

    attributes = {str(key): str(value) for key, value in raw_attributes.items()}
    return message_id, payload, attributes


def event_lookup_key(
    payload: dict[str, Any],
    attributes: dict[str, str],
    default_event_code: str | None = None,
) -> tuple[str, str]:
    candidates = (
        ("event_code", attributes.get("eventCode") or attributes.get("event_code")),
        ("event_code", payload.get("eventCode") or payload.get("event_code")),
        ("event_name", attributes.get("eventName") or attributes.get("event_name")),
        ("event_name", payload.get("eventName") or payload.get("event_name")),
    )
    for key_type, value in candidates:
        if isinstance(value, str) and value.strip():
            return key_type, value.strip()
    if default_event_code and default_event_code.strip():
        return "event_code", default_event_code.strip()
    raise WorkflowError("Event lookup needs eventCode or eventName in Pub/Sub attributes or JSON")


def parse_service_endpoints(raw: str) -> dict[str, str]:
    try:
        config = json.loads(raw or "{}")
    except json.JSONDecodeError as exc:
        raise WorkflowError("SERVICE_ENDPOINTS_JSON must be valid JSON") from exc

    if not isinstance(config, dict):
        raise WorkflowError("SERVICE_ENDPOINTS_JSON must be a JSON object")

    endpoints: dict[str, str] = {}
    for service_code, endpoint in config.items():
        if not isinstance(service_code, str) or not service_code.strip():
            raise WorkflowError("Service endpoint keys must be non-empty service codes")
        if not isinstance(endpoint, str) or not endpoint.startswith("https://"):
            raise WorkflowError(f"Endpoint for {service_code} must use HTTPS")
        endpoints[service_code] = endpoint.rstrip("/")
    return endpoints


def task_timeout_seconds(value: Any) -> int:
    if value is None:
        return 60
    try:
        timeout = int(value)
    except (TypeError, ValueError) as exc:
        raise WorkflowError("Task timeout_seconds must be an integer") from exc
    if timeout < 1 or timeout > 300:
        raise WorkflowError("Task timeout_seconds must be between 1 and 300")
    return timeout
