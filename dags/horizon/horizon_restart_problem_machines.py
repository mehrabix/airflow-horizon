# dagsmith: v1
'Restart every machine that is in an error state\n\nRestart every machine that is in an error state'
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

_ARGS = ('pool_name', 'dry_run')
_REQUIRED = ()


@dag(
    dag_id='horizon_restart_problem_machines',
    description='Restart every machine that is in an error state',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'pool_name': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'dry_run': Param(True, type=['null', 'boolean'], description='Optional bool (default: True)'),
    },
)
def horizon_restart_problem_machines():
    @task
    def restart_problem_machines(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('restart_problem_machines', params["conn_id"], **kwargs)

    restart_problem_machines()


horizon_restart_problem_machines()
