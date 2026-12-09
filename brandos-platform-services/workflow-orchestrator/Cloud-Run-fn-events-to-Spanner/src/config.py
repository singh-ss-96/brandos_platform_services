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