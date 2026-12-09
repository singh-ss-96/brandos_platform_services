import base64
import json
import unittest

from processing import (
    WorkflowError,
    decode_pubsub_event,
    event_lookup_key,
    parse_service_endpoints,
    task_timeout_seconds,
)


class ProcessingTests(unittest.TestCase):
    def test_decodes_pubsub_message(self):
        payload = {"eventCode": "INSIGHT_CREATED", "insightId": "ins-42"}
        data = {
            "message": {
                "messageId": "1234567890",
                "data": base64.b64encode(json.dumps(payload).encode()).decode(),
                "attributes": {"source": "pg"},
            }
        }
        message_id, decoded, attributes = decode_pubsub_event(data)
        self.assertEqual(message_id, "1234567890")
        self.assertEqual(decoded, payload)
        self.assertEqual(attributes["source"], "pg")

    def test_uses_eventarc_id_when_pubsub_message_id_is_absent(self):
        encoded = base64.b64encode(b'{"eventName":"Insight Created"}').decode()
        message_id, _, _ = decode_pubsub_event(
            {"message": {"data": encoded}}, cloud_event_id="cloud-event-1"
        )
        self.assertEqual(message_id, "cloud-event-1")

    def test_rejects_non_object_event_payload(self):
        encoded = base64.b64encode(b"[]").decode()
        with self.assertRaises(WorkflowError):
            decode_pubsub_event({"message": {"data": encoded, "messageId": "1"}})

    def test_lookup_prefers_event_code(self):
        self.assertEqual(
            event_lookup_key(
                {"eventName": "Insight Created"},
                {"eventCode": "INSIGHT_CREATED"},
            ),
            ("event_code", "INSIGHT_CREATED"),
        )

    def test_lookup_uses_default_event_code(self):
        self.assertEqual(
            event_lookup_key({"eventId": "evt-1"}, {}, "INSIGHT_CREATED"),
            ("event_code", "INSIGHT_CREATED"),
        )

    def test_endpoint_config_requires_https(self):
        with self.assertRaises(WorkflowError):
            parse_service_endpoints('{"INSIGHT":"http://example.test"}')

    def test_task_timeout_is_bounded(self):
        self.assertEqual(task_timeout_seconds(30), 30)
        with self.assertRaises(WorkflowError):
            task_timeout_seconds(301)


if __name__ == "__main__":
    unittest.main()
