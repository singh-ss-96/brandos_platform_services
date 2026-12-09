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
    def test_decodes_pubsub_message_and_attributes(self):
        encoded = base64.b64encode(
            json.dumps({"eventCode": "INSIGHT_CREATED"}).encode("utf-8")
        ).decode("ascii")

        message_id, payload, attributes = decode_pubsub_event(
            {
                "message": {
                    "messageId": "message-1",
                    "data": encoded,
                    "attributes": {"source": "unit-test"},
                }
            }
        )

        self.assertEqual(message_id, "message-1")
        self.assertEqual(payload["eventCode"], "INSIGHT_CREATED")
        self.assertEqual(attributes["source"], "unit-test")

    def test_uses_event_code_before_event_name(self):
        self.assertEqual(
            event_lookup_key(
                {"eventName": "InsightCreated"},
                {"eventCode": "INSIGHT_CREATED"},
            ),
            ("event_code", "INSIGHT_CREATED"),
        )

    def test_rejects_non_json_pubsub_payload(self):
        with self.assertRaises(WorkflowError):
            decode_pubsub_event({"message": {"data": "not-base64"}})

    def test_service_endpoints_must_use_https(self):
        with self.assertRaises(WorkflowError):
            parse_service_endpoints('{"SERVICE":"http://example.test"}')

    def test_task_timeout_is_bounded(self):
        self.assertEqual(task_timeout_seconds(None), 60)
        with self.assertRaises(WorkflowError):
            task_timeout_seconds(301)


if __name__ == "__main__":
    unittest.main()
