import base64
import json
import logging

from flask import Flask
from flask import request

from event_processor import process_event


app = Flask(__name__)

logging.basicConfig(level=logging.INFO)


@app.route("/", methods=["POST"])
def receive_message():
    """
    Entry point for Pub/Sub push subscriptions.
    """

    envelope = request.get_json(silent=True)

    if not envelope:
        logging.error("No Pub/Sub envelope received")
        return ("Bad Request: No Pub/Sub envelope", 400)

    if "message" not in envelope:
        logging.error("Invalid Pub/Sub message format")
        return ("Bad Request: Invalid Pub/Sub format", 400)

    pubsub_message = envelope["message"]

    if "data" not in pubsub_message:
        logging.error("Pub/Sub message missing data")
        return ("Bad Request: Missing data", 400)

    try:
        payload = base64.b64decode(
            pubsub_message["data"]
        ).decode("utf-8")

        event = json.loads(payload)

        logging.info(
            "Processing event type=%s workflow=%s",
            event.get("eventType"),
            event.get("workflowId")
        )

        process_event(event)

        return ("OK", 200)

    except Exception as ex:
        logging.exception(
            "Failed processing Pub/Sub event"
        )

        return (f"Error: {str(ex)}", 500)


@app.route("/health", methods=["GET"])
def health():
    """
    Cloud Run health check endpoint.
    """
    return (
        {
            "status": "healthy",
            "service": "events-to-spanner"
        },
        200,
    )


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=8080
    )