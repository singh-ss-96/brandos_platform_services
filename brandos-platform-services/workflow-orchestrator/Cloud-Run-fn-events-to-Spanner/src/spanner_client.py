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