"""RockFlow App 用户日报。与 Bobby 日报（content_platform_dags.py）分开：单独的 DAG、单独的 image_tag，发版互不影响。"""
import os
from datetime import timedelta

import pendulum
from airflow.models import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret
from kubernetes.client import models as k8s

# 依赖数据库连接域名判断环境
_db_conn = os.environ.get("AIRFLOW_CONN_AIRFLOW_DB", "")
ENV = "prod" if "rds-prod.rds.rockflow.ai" in _db_conn else "airflow"

secret_file = Secret(
    deploy_type="volume",
    deploy_target="/root/.ssh",
    secret="prod-ssh-secret" if ENV == "prod" else "devpod-ssh-secret",
)
# TODO 上线前换成 content-platform-airflow 含 rf_daily_generate.py 的 40 位 commit sha（镜像打好之后再改）
image_tag = "REPLACE_WITH_COMMIT_SHA"
REGISTRY = {
    "prod": "rockflow-registry-vpc.ap-southeast-1.cr.aliyuncs.com",
    "airflow": "rockflow-registry.ap-southeast-1.cr.aliyuncs.com",
}[ENV]

# 调 Gemini 不存密钥：pod 用 k8s 身份 prod/rf-daily-report 换 Google 临时令牌（Workload Identity Federation，
# 和 bobby 的 rockbot 同一个 pool）。前提：prod 有这个 ServiceAccount
# （要带 imagePullSecrets registry-tmp，否则拉不了镜像），且它在 bobby-sg-prod-512208 有 roles/aiplatform.user
GCP_TOKEN_DIR = "/var/run/secrets/gcp"
gcp_wif_volume = k8s.V1Volume(
    name="gcp-wif",
    projected=k8s.V1ProjectedVolumeSource(
        sources=[
            k8s.V1VolumeProjection(
                service_account_token=k8s.V1ServiceAccountTokenProjection(
                    audience="//iam.googleapis.com/projects/874229350055/locations/global"
                             "/workloadIdentityPools/ack-sg/providers/ack-sg-prod",
                    expiration_seconds=3600,
                    path="token",
                )
            )
        ]
    ),
)
prod_only = {
    "service_account_name": "rf-daily-report",
    "volumes": [gcp_wif_volume],
    "volume_mounts": [k8s.V1VolumeMount(name="gcp-wif", mount_path=GCP_TOKEN_DIR, read_only=True)],
    "env_vars": [
        k8s.V1EnvVar(name="NAMESPACE", value=ENV),
        # 配置文件在镜像里，只写了去哪换令牌，不含密钥
        k8s.V1EnvVar(name="GOOGLE_APPLICATION_CREDENTIALS", value="/app/jobs/config/gcp_wif_prod.json"),
    ],
} if ENV == "prod" else {}

SHARDS = 5
ACTIVE_DAYS = 7  # 只给近 N 天活跃的用户出；0 为全部有持仓的用户

with DAG(
    "rf_daily_report_generate",
    tags=["content-platform-airflow-data", "rockflow-app"],
    catchup=False,
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    # Bobby 日报美东 20:00 开始，错开 20 分钟
    schedule_interval="20 20 * * *",
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "xiangpingjiang",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
):
    # 每片一个 pod，先出中文再翻英文；当天已出的卡会跳过，单片重跑安全
    for shard in range(SHARDS):
        KubernetesPodOperator(
            task_id=f"rf_daily_report_{shard}",
            name=f"rf-daily-report-{shard}",
            namespace=ENV,
            image=f"{REGISTRY}/packages/content-platform-airflow:{image_tag}",
            cmds=["python"],
            arguments=[
                "jobs/content_generate.py/rf_daily_generate.py",
                "--shard", str(shard),
                "--total", str(SHARDS),
                "--active-days", str(ACTIVE_DAYS),
            ],
            container_resources=k8s.V1ResourceRequirements(
                requests={"cpu": "500m", "memory": "512Mi"},
                limits={"cpu": "1", "memory": "1Gi"},
            ),
            get_logs=True,
            is_delete_operator_pod=True,
            secrets=[secret_file],
            **prod_only,
        )
