# dagsmith: v1
'Recover (repair)  machines by name or ID\n\nRecover (repair)  machines by name or ID'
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

_ARGS = ('machine_names', 'dry_run')
_REQUIRED = ('machine_names',)


@dag(
    dag_id='horizon_recover_machines',
    description='Recover (repair)  machines by name or ID',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'machine_names': Param(None, type=['null', 'array'], description='Required list[str]'),
        'dry_run': Param(False, type=['null', 'boolean'], description='Optional bool (default: False)'),
    },
)
def horizon_recover_machines():
    @task
    def recover_machines(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('recover_machines', params["conn_id"], **kwargs)

    recover_machines()


horizon_recover_machines()
