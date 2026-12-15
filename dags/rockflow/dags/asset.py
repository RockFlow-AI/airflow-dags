import pendulum
from airflow.models import DAG
from datetime import timedelta, datetime
from airflow.providers.http.operators.http import SimpleHttpOperator

# 定时任务 - 每天北京时间六点调用一次
asset = DAG(
    "asset",
    catchup=False,
    start_date=pendulum.datetime(2023, 6, 29, tz='Asia/Shanghai'),
    schedule_interval='0 18 * * *',
    default_args={
        "owner": "yuzhiqiang",
        "depends_on_past": False,
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
    }
)

SimpleHttpOperator(
    task_id='asset',
    method='POST',
    http_conn_id='flow-feed-portfolio',
    endpoint='/account/inner/calculate/asset',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 60},
    dag=asset,
)

# 刷新存钱罐资产
refresh_money_box = DAG(
    "refresh_money_box",
    catchup=False,
    start_date=pendulum.datetime(2023, 7, 12, tz='Asia/Shanghai'),
    schedule_interval='0 */6 * * *',
    default_args={
        "owner": "chengwei",
        "depends_on_past": False,
        "retries": 0,
    }
)

SimpleHttpOperator(
    task_id='refresh_money_box',
    method='POST',
    http_conn_id='flow-ledger',
    endpoint='/ledger/inner/money-box/refreshMoneyBox?date={date}'.format(date=datetime.now().strftime("%Y-%m-%d")),
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 600},
    dag=refresh_money_box,
)


asset_stat = DAG(
    "asset_stat",
    catchup=False,
    start_date=pendulum.datetime(2023, 7, 12, tz='America/New_York'),
    schedule_interval='30 20 * * *',
    default_args={
        "owner": "chengwei",
        "depends_on_past": False,
        "retries": 0,
    }
)

SimpleHttpOperator(
    task_id='asset_stat',
    method='PUT',
    http_conn_id='flow-ledger',
    endpoint='ledger/inner/accountAsset/stat/markets/US/{date}'.format(date=(datetime.now() + timedelta(days=-1)).strftime("%Y-%m-%d")),
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 600},
    dag=asset_stat,
)


yield_stat = DAG(
    "yield_stat",
    catchup=False,
    start_date=pendulum.datetime(2025, 4, 12, tz='America/New_York'),
    schedule_interval='0 20 * * *',
    default_args={
        "owner": "chengwei",
        "depends_on_past": False,
        "retries": 0,
    }
)

SimpleHttpOperator(
    task_id='yield_stat',
    method='PUT',
    http_conn_id='flow-ledger',
    endpoint='ledger/inner/accountAsset/stat/earningYield/markets/US',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 600},
    dag=yield_stat,
)


yield_stat_simulation = DAG(
    "yield_stat_simulation",
    catchup=False,
    start_date=pendulum.datetime(2025, 4, 12, tz='America/New_York'),
    schedule_interval='20 20 * * *',
    default_args={
        "owner": "chengwei",
        "depends_on_past": False,
        "retries": 0,
    }
)

SimpleHttpOperator(
    task_id='yield_stat_simulation',
    method='PUT',
    http_conn_id='flow-ledger-simulation',
    endpoint='ledger/inner/accountAsset/stat/earningYield/markets/US',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 600},
    dag=yield_stat_simulation,
)

# 存钱罐待成交汇总飞书提醒：港股交易日截止时间（Apollo ledger.money-box.cut-off-time，生产 09:30）一过，
# 把要去上手申购 / 赎回的金额、笔数和成交净值发到存钱罐群，运营照着去上手申赎，再到后台点成交。
# 非港股交易日 ledger 自己跳过不发。截止时间改了，这里的 cron 要跟着挪到截止时间之后。
# 投递走 user-notification：flow-notification 按 MONEY_BOX_PENDING 模板发到存钱罐群。模板没建时不发也不报错，
# 任务照样成功，所以看群里有没有收到，不看任务颜色。当天手工补发用 ?resend=true，否则被 12 小时限流吞掉。
money_box_pending_notify = DAG(
    "money_box_pending_notify",
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 15, tz='Asia/Shanghai'),
    schedule_interval='35 9 * * 1-5',
    max_active_runs=1,
    default_args={
        "owner": "guoshizhe",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }
)

SimpleHttpOperator(
    task_id='money_box_pending_notify',
    method='POST',
    http_conn_id='flow-ledger',
    endpoint='/ledger/inner/money-box/orders/pending/notify',
    response_check=lambda response: response.json()['code'] == 200,
    extra_options={"timeout": 60},
    dag=money_box_pending_notify,
)
