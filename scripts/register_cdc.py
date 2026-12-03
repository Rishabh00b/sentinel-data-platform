"""Register or update the local PostgreSQL capture configuration."""
import os
import time
import httpx

def configure(client, password):
    name = "sentinel-postgres"
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "db", "database.port": "5432",
        "database.user": "sentinel", "database.password": password,
        "database.dbname": "sentinel", "plugin.name": "pgoutput",
        "slot.name": "sentinel_transactions", "publication.name": "sentinel_capture",
        "publication.autocreate.mode": "filtered", "table.include.list": "public.transactions",
        "topic.prefix": "sentinel", "tasks.max": "1",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false", "key.converter.schemas.enable": "false"
    }
    client.put(f"/connectors/{name}/config", json=config).raise_for_status()
    for _ in range(30):
        status = client.get(f"/connectors/{name}/status")
        if status.status_code == 200:
            tasks = status.json().get("tasks", [])
            if tasks and all(task["state"] == "RUNNING" for task in tasks):
                return
            if any(task["state"] == "FAILED" for task in tasks):
                raise RuntimeError("Capture task failed. Inspect Kafka Connect status locally.")
        time.sleep(1)
    raise TimeoutError("Connector did not become ready within 30 polls")

if __name__ == "__main__":
    with httpx.Client(base_url="http://127.0.0.1:8083", trust_env=False) as client:
        configure(client, os.environ["SENTINEL_PASSWORD"])
