import pendulum
from datetime import timedelta

from airflow.models import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator

# Bobby 权益到期结算：预约的降级到点切档、续费失败到期失效、赠送到期，以及名额减少前 3 天的预告。
# 查询接口自己会按时间算出正确结果，这里负责落库和发变更通知，晚跑不影响用户看到的权益。
# 接口幂等，逐个用户独立事务；单个用户失败留给下一轮，看返回里的 failed。
bobby_entitlement_settle = DAG(
    "bobby_entitlement_settle",
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 31, tz='Asia/Hong_Kong'),
    # 错开 bobby_subscription_* 占用的 0、15、30、45、50 分。
    schedule_interval='3-59/10 * * * *',
    max_active_runs=1,
    default_args={
        "owner": "guohongtao",
        "depends_on_past": False,
        # 10 分钟后就有下一轮，不用多次重试。
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    }
)

SimpleHttpOperator(
    task_id='bobby_entitlement_settle',
    method='POST',
    http_conn_id='flow-shop.bobby',
    # limit 是每一类单轮最多处理的用户数，处理不完的留给下一轮。
    endpoint='/shop/inner/entitlements/settle?limit=200',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 300},
    dag=bobby_entitlement_settle,
)
