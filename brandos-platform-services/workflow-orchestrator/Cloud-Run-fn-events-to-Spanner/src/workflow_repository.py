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
