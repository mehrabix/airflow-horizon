# dagsmith: v1
'Entitle many users (one per line / comma separated) to a pool\n\nEntitle many users (one per line / comma separated) to a pool'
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

_ARGS = ('pool_name', 'users_text')
_REQUIRED = ('pool_name', 'users_text',)


@dag(
    dag_id='horizon_bulk_entitle_from_text',
    description='Entitle many users (one per line / comma separated) to a pool',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'pool_name': Param(None, type=['null', 'string'], description='Required str'),
        'users_text': Param(None, type=['null', 'string'], description='Required str'),
    },
)
def horizon_bulk_entitle_from_text():
    @task
    def bulk_entitle_from_text(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('bulk_entitle_from_text', params["conn_id"], **kwargs)

    bulk_entitle_from_text()


horizon_bulk_entitle_from_text()
