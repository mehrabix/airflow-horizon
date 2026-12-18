# dagsmith: v1
'Poll a machine until it reaches a state (for use inside flows)\n\nPoll a machine until it reaches a state (for use inside flows)'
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

_ARGS = ('machine_name', 'wanted_state', 'timeout_seconds', 'poll_seconds')
_REQUIRED = ('machine_name',)


@dag(
    dag_id='horizon_wait_for_machine_state',
    description='Poll a machine until it reaches a state (for use inside flows)',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'machine_name': Param(None, type=['null', 'string'], description='Required str'),
        'wanted_state': Param('AVAILABLE', type=['null', 'string'], description="Optional str (default: 'AVAILABLE')"),
        'timeout_seconds': Param(900, type=['null', 'integer'], description='Optional int (default: 900)'),
        'poll_seconds': Param(15, type=['null', 'integer'], description='Optional int (default: 15)'),
    },
)
def horizon_wait_for_machine_state():
    @task
    def wait_for_machine_state(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('wait_for_machine_state', params["conn_id"], **kwargs)

    wait_for_machine_state()


horizon_wait_for_machine_state()
