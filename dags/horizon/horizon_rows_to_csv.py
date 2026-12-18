# dagsmith: v1
'Convert a list of dicts to CSV text (helper for flows)\n\nConvert a list of dicts to CSV text (helper for flows)'
from __future__ import annotations

import os
import sys
from datetime import datetime

# Horizon task helper package lives in a zip so Airflow's DAG folder stays
# limited to the workflow files (and DagSmith only lists the workflows).
_HORIZON_LIB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".horizon_lib", "horizon_tasks.zip")
if _HORIZON_LIB not in sys.path:
    sys.path.insert(0, _HORIZON_LIB)

from horizon_tasks._compat import AirflowFailException, Param, dag, task  # noqa: E402
from horizon_tasks.runner import DEFAULT_CONN_ID, run_task  # noqa: E402

_ARGS = ('rows',)
_REQUIRED = ('rows',)


@dag(
    dag_id='horizon_rows_to_csv',
    description='Convert a list of dicts to CSV text (helper for flows)',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        'rows': Param(None, type=['null', 'array'], description='Required list[dict]'),
    },
)
def horizon_rows_to_csv():
    @task
    def rows_to_csv(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('rows_to_csv', **kwargs)

    rows_to_csv()


horizon_rows_to_csv()
