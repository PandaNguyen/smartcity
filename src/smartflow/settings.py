"""Địa chỉ hạ tầng (khớp infrastructure/docker-compose.yml), ghi đè bằng biến môi trường."""

import os

DEFAULT_KAFKA_BOOTSTRAP = "localhost:19092"
DEFAULT_DB_URL = "postgresql://smartflow:smartflow@localhost:15432/smartflow"
DEFAULT_FLINK_REST = "http://localhost:18081"


def kafka_bootstrap() -> str:
    return os.environ.get("SMARTFLOW_KAFKA_BOOTSTRAP", DEFAULT_KAFKA_BOOTSTRAP)


def db_url() -> str:
    return os.environ.get("SMARTFLOW_DB_URL", DEFAULT_DB_URL)


def flink_rest() -> str:
    return os.environ.get("SMARTFLOW_FLINK_REST", DEFAULT_FLINK_REST)
