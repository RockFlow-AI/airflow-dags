from datetime import timedelta

import pendulum
from airflow.models import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator

# FCN 存续事件每日兜底同步：order-processor 逐笔调金马 eventQuery 拉已成交订单的全量存续事件，发给 ledger 落库。
# 金马推送（/lifecycle/update/notify）是主路径，这里补推送丢失、推送时同步失败的订单；最后结算日过去 30 天
# （order.processor.fcn.lifecycle.sync.finished-grace-days）的订单不再扫。接口幂等：ledger 按全量快照处理，
# 重复同步不会重复建结算单、派息记录或重复发通知。
# 时间取美东 19:00（北京时间次日 07:00–08:00）：金马当天观察、定盘结果已出，运营上班前数据已齐。
# 接口同步逐笔执行，返回 {scanned, updated}（order-processor 日志 FCN lifecycle sync scanned）；
# 单笔失败不会让整批失败，由 order-processor 记连续失败次数并发飞书报警。
# 依赖 Airflow 连接 order-processor（http，host order-processor.sim、端口 80，同其他服务的写法），上线前需在 Airflow 配好。
# start_date 要早于手动触发的时间，否则手动触发的 run 不会生成任务、空跑成功；catchup=False 不会补跑历史。
fcn_lifecycle_sync = DAG(
    "fcn_lifecycle_sync",
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 1, tz='America/New_York'),
    schedule_interval='0 19 * * *',
    max_active_runs=1,
    default_args={
        "owner": "leishuxin",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
    }
)

SimpleHttpOperator(
    task_id='fcn_lifecycle_sync',
    method='POST',
    http_conn_id='order-processor',
    endpoint='/funds/inner/fcn/lifecycle/sync',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 1800},
    dag=fcn_lifecycle_sync,
)

fcn_product_demise_expired = DAG(
    "fcn_product_demise_expired",
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 15, tz='Asia/Shanghai'),
    schedule_interval='*/15 * * * *',
    max_active_runs=1,
    default_args={
        "owner": "yinxiang",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
    }
)

SimpleHttpOperator(
    task_id='fcn_product_demise_expired',
    method='POST',
    http_conn_id='flow-ticker-service',
    headers={'operator': 'airflow'},
    endpoint='/ticker/inner/fcn/products/demise-expired',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 1800},
    dag=fcn_product_demise_expired,
)

fcn_order_sync = DAG(
    "fcn_order_sync",
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 17, tz='Asia/Shanghai'),
    schedule_interval='*/10 * * * *',
    max_active_runs=1,
    default_args={
        "owner": "yinxiang",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
    }
)

SimpleHttpOperator(
    task_id='fcn_order_sync',
    method='POST',
    http_conn_id='order-processor',
    headers={'operator': 'airflow'},
    endpoint='/funds/inner/fcn/trade-orders/sync',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 1800},
    dag=fcn_order_sync,
)
