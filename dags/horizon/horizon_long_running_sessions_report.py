# dagsmith: v1
'Sessions that have been running longer than N hours\n\nSessions that have been running longer than N hours'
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

_ARGS = ('hours', 'resolve_names')
_REQUIRED = ()


@dag(
    dag_id='horizon_long_running_sessions_report',
    description='Sessions that have been running longer than N hours',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'hours': Param(24, type=['null', 'number'], description='Optional float (default: 24)'),
        'resolve_names': Param(False, type=['null', 'boolean'], description='Optional bool (default: False)'),
    },
)
def horizon_long_running_sessions_report():
    @task
    def long_running_sessions_report(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('long_running_sessions_report', params["conn_id"], **kwargs)

    long_running_sessions_report()


horizon_long_running_sessions_report()
