# dagsmith: v1
'List desktop pools\n\nList desktop pools. Optional filters are combined with AND; custom_filter accepts a raw Horizon filter object.'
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

_ARGS = ('name_contains', 'pool_type', 'source', 'enabled', 'custom_filter', 'max_results')
_REQUIRED = ()


@dag(
    dag_id='horizon_list_desktop_pools',
    description='List desktop pools',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["horizon", "vmware"],
    doc_md=__doc__,
    params={
        "conn_id": Param(DEFAULT_CONN_ID, type="string", description="Airflow Connection id for the Horizon Connection Server"),
        'name_contains': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'pool_type': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'source': Param(None, type=['null', 'string'], description='Optional Optional[str] (default: None)'),
        'enabled': Param(None, type=['null', 'boolean'], description='Optional Optional[bool] (default: None)'),
        'custom_filter': Param(None, type=['null', 'object'], description='Optional Optional[dict] (default: None)'),
        'max_results': Param(1000, type=['null', 'integer'], description='Optional int (default: 1000)'),
    },
)
def horizon_list_desktop_pools():
    @task
    def list_desktop_pools(**context):
        params = context["params"]
        missing = [key for key in _REQUIRED if params.get(key) is None]
        if missing:
            raise AirflowFailException(f"Missing required parameter(s): {missing}")
        kwargs = {key: params[key] for key in _ARGS}
        return run_task('list_desktop_pools', params["conn_id"], **kwargs)

    list_desktop_pools()


horizon_list_desktop_pools()
