import os
from pathlib import Path
from urllib.parse import quote

import requests
from dotenv import load_dotenv


load_dotenv(Path(__file__).resolve().parent / ".env")


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"{name} must be set in kafka-debezium/.env.")
    return value


def build_connector_config() -> tuple[str, dict[str, str]]:
    connector_name = os.getenv("CONNECTOR_NAME", "sqlserver-banking-connector").strip()
    if not connector_name:
        raise ValueError("CONNECTOR_NAME cannot be empty.")

    tables = os.getenv(
        "SQLSERVER_TABLES",
        "dbo.customers,dbo.accounts,dbo.transactions",
    ).strip()
    if not tables:
        raise ValueError("SQLSERVER_TABLES cannot be empty.")

    database = os.getenv("SQLSERVER_DATABASE", "Banking").strip()
    if not database:
        raise ValueError("SQLSERVER_DATABASE cannot be empty.")

    config = {
        "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
        "database.hostname": required_env("SQLSERVER_HOST"),
        "database.port": os.getenv("SQLSERVER_PORT", "1433").strip(),
        "database.user": required_env("SQLSERVER_USER"),
        "database.password": required_env("SQLSERVER_PASSWORD"),
        "database.names": database,
        "topic.prefix": os.getenv("TOPIC_PREFIX", "banking_server").strip(),
        "table.include.list": tables,
        "schema.history.internal.kafka.bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
        ).strip(),
        "schema.history.internal.kafka.topic": os.getenv(
            "SCHEMA_HISTORY_TOPIC", "schemahistory.banking"
        ).strip(),
        "snapshot.mode": "initial",
        "decimal.handling.mode": "string",
        "database.encrypt": os.getenv("SQLSERVER_ENCRYPT", "true").strip().lower(),
        "database.trustServerCertificate": os.getenv(
            "SQLSERVER_TRUST_SERVER_CERTIFICATE", "true"
        ).strip().lower(),
        "tombstones.on.delete": "false",
    }

    if not config["topic.prefix"]:
        raise ValueError("TOPIC_PREFIX cannot be empty.")
    if not config["database.port"]:
        raise ValueError("SQLSERVER_PORT cannot be empty.")
    if not config["schema.history.internal.kafka.bootstrap.servers"]:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS cannot be empty.")
    if not config["schema.history.internal.kafka.topic"]:
        raise ValueError("SCHEMA_HISTORY_TOPIC cannot be empty.")

    return connector_name, config


def post_connector() -> None:
    connect_url = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").strip().rstrip("/")
    if not connect_url:
        raise ValueError("KAFKA_CONNECT_URL cannot be empty.")

    connector_name, config = build_connector_config()
    connector_url = f"{connect_url}/connectors"
    response = requests.post(
        connector_url,
        json={"name": connector_name, "config": config},
        timeout=(5, 30),
    )

    if response.status_code == 201:
        print(f"Created Debezium connector '{connector_name}'.")
        return

    if response.status_code == 409:
        update_url = f"{connector_url}/{quote(connector_name, safe='')}/config"
        response = requests.put(update_url, json=config, timeout=(5, 30))
        if response.status_code in (200, 201):
            print(f"Updated existing Debezium connector '{connector_name}'.")
            return

    if not response.ok:
        raise RuntimeError(
            f"Kafka Connect rejected the connector configuration (HTTP {response.status_code}). "
            "Check Kafka Connect logs and the SQL Server connector settings."
        )

    raise RuntimeError(
        f"Unexpected response from Kafka Connect (HTTP {response.status_code})."
    )


if __name__ == "__main__":
    post_connector()
