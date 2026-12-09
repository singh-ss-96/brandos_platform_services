Below is the consolidated folder-by-folder file layout for a completely standalone Cloud-Run-fn-events-to-Spanner service.

Cloud-Run-fn-events-to-Spanner/
Cloud-Run-fn-events-to-Spanner/
│
├── src/
│   ├── main.py
│   ├── config.py
│   ├── event_processor.py
│   ├── spanner_client.py
│   └── workflow_repository.py
│
├── schemas/
│   ├── workflow_started.json
│   ├── workflow_completed.json
│   └── workflow_failed.json
│
├── terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── cloudrun.tf
│   ├── iam.tf
│   └── spanner.tf
│
├── tests/
│   ├── test_spanner_client.py
│   ├── test_repository.py
│   └── test_event_processor.py
│
├── scripts/
│   ├── create_spanner_tables.sql
│   └── seed_data.sql
│
├── docs/
│   ├── architecture.md
│   ├── deployment.md
│   └── operational-runbook.md
│
├── requirements.txt
├── Dockerfile
└── README.md

Cloud-Run-fn-events-to-Spanner/src/config.py
import os

PROJECT_ID = os.getenv("PROJECT_ID")

SPANNER_INSTANCE = os.getenv(
    "SPANNER_INSTANCE"
)

SPANNER_DATABASE = os.getenv(
    "SPANNER_DATABASE"
)

WORKFLOW_TABLE = os.getenv(
    "WORKFLOW_TABLE",
    "workflow_execution"
)

Cloud-Run-fn-events-to-Spanner/src/spanner_client.py
from google.cloud import spanner

from config import (
    PROJECT_ID,
    SPANNER_INSTANCE,
    SPANNER_DATABASE
)

client = spanner.Client(
    project=PROJECT_ID
)

instance = client.instance(
    SPANNER_INSTANCE
)

database = instance.database(
    SPANNER_DATABASE
)

Cloud-Run-fn-events-to-Spanner/src/workflow_repository.py
from spanner_client import database
from config import WORKFLOW_TABLE


class WorkflowRepository:

    @staticmethod
    def save_execution(
        workflow_id,
        workflow_name,
        status,
        payload,
        created_at
    ):
        with database.batch() as batch:
            batch.insert_or_update(
                table=WORKFLOW_TABLE,
                columns=(
                    "workflow_id",
                    "workflow_name",
                    "status",
                    "payload",
                    "created_at"
                ),
                values=[
                    (
                        workflow_id,
                        workflow_name,
                        status,
                        payload,
                        created_at
                    )
                ]
            )

Cloud-Run-fn-events-to-Spanner/src/event_processor.py
import json
from datetime import datetime

from workflow_repository import (
    WorkflowRepository
)


def process_event(event):

    workflow_id = event["workflowId"]

    workflow_name = event["workflowName"]

    status = event["status"]

    WorkflowRepository.save_execution(
        workflow_id=workflow_id,
        workflow_name=workflow_name,
        status=status,
        payload=json.dumps(event),
        created_at=datetime.utcnow()
    )

Cloud-Run-fn-events-to-Spanner/src/main.py
import base64
import json

from flask import Flask
from flask import request

from event_processor import process_event

app = Flask(__name__)


@app.route("/", methods=["POST"])
def receive_message():

    envelope = request.get_json()

    if not envelope:
        return ("Bad Request", 400)

    if "message" not in envelope:
        return ("Bad Request", 400)

    message = envelope["message"]

    payload = base64.b64decode(
        message["data"]
    ).decode("utf-8")

    event = json.loads(payload)

    process_event(event)

    return ("OK", 200)

Cloud-Run-fn-events-to-Spanner/terraform/variables.tf
variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "service_account_email" {
  type = string
}

variable "image_name" {
  type = string
}

variable "spanner_instance_name" {
  type = string
}

variable "spanner_database_name" {
  type = string
}

Cloud-Run-fn-events-to-Spanner/terraform/spanner.tf
data "google_spanner_instance" "this" {
  name = var.spanner_instance_name
}

data "google_spanner_database" "this" {
  instance = var.spanner_instance_name
  name     = var.spanner_database_name
}

Cloud-Run-fn-events-to-Spanner/terraform/cloudrun.tf
resource "google_cloud_run_v2_service" "event_writer" {

  name     = "events-to-spanner"
  location = var.region

  template {

    service_account = var.service_account_email

    containers {

      image = var.image_name

      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }

      env {
        name  = "SPANNER_INSTANCE"
        value = var.spanner_instance_name
      }

      env {
        name  = "SPANNER_DATABASE"
        value = var.spanner_database_name
      }

      env {
        name  = "WORKFLOW_TABLE"
        value = "workflow_execution"
      }
    }
  }
}

Cloud-Run-fn-events-to-Spanner/terraform/iam.tf
resource "google_project_iam_member" "spanner_user" {

  project = var.project_id

  role = "roles/spanner.databaseUser"

  member = "serviceAccount:${var.service_account_email}"
}

Cloud-Run-fn-events-to-Spanner/terraform/outputs.tf
output "cloudrun_service_name" {
  value = google_cloud_run_v2_service.event_writer.name
}

Cloud-Run-fn-events-to-Spanner/terraform/main.tf
terraform {

  required_version = ">= 1.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

Cloud-Run-fn-events-to-Spanner/scripts/create_spanner_tables.sql
CREATE TABLE workflow_execution (

  workflow_id STRING(64) NOT NULL,

  workflow_name STRING(128),

  status STRING(32),

  payload JSON,

  created_at TIMESTAMP OPTIONS (
      allow_commit_timestamp=true
  )

) PRIMARY KEY(workflow_id);

Cloud-Run-fn-events-to-Spanner/scripts/seed_data.sql
INSERT INTO workflow_execution (
    workflow_id,
    workflow_name,
    status,
    payload,
    created_at
)
VALUES (
    'WF001',
    'BrandOS-Initial-Test',
    'STARTED',
    JSON '{"source":"seed"}',
    PENDING_COMMIT_TIMESTAMP()
);

Cloud-Run-fn-events-to-Spanner/requirements.txt
flask==3.0.3
gunicorn==22.0.0
google-cloud-spanner==3.49.1
google-cloud-pubsub==2.23.0
google-cloud-logging==3.11.3
jsonschema==4.23.0

Cloud-Run-fn-events-to-Spanner/Dockerfile
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir \
    -r requirements.txt

COPY src/ .

CMD exec gunicorn \
    --bind :8080 \
    --workers 1 \
    --threads 8 \
    --timeout 0 \
    main:app

Cloud-Run-fn-events-to-Spanner/README.md
# Cloud-Run-fn-events-to-Spanner

This service subscribes to BrandOS events,
processes workflow events,
and persists execution state into Cloud Spanner.

## Event Flow

Pub/Sub
→ Cloud Run
→ Event Processor
→ Cloud Spanner

## Environment Variables

PROJECT_ID

SPANNER_INSTANCE

SPANNER_DATABASE

WORKFLOW_TABLE

## Deployment

Terraform deploys:

- Cloud Run Service
- IAM Permissions
- Spanner Connectivity

## Database

Table:

workflow_execution


This gives you a fully isolated Cloud-Run-fn-events-to-Spanner service under:

brandos-platform-services/
└── workflow-orchestrator/
    └── Cloud-Run-fn-events-to-Spanner/
