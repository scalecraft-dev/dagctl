import typing as t
from datetime import datetime

import pandas as pd

from sqlmesh import ExecutionContext, model


@model(
    "e2e.py_numbers",
    kind="FULL",
    cron="@daily",
    start="1 day ago",
    columns={"n": "int", "squared": "int"},
)
def execute(
    context: ExecutionContext,
    start: datetime,
    end: datetime,
    execution_time: datetime,
    **kwargs: t.Any,
) -> pd.DataFrame:
    return pd.DataFrame({"n": range(5), "squared": [i * i for i in range(5)]})
