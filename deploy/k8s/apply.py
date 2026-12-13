"""Bind external Compose dependencies into K3s and apply the EvoHelix Kustomization."""
import json
from pathlib import Path
import subprocess


HERE = Path(__file__).resolve().parent


def apply(document):
    subprocess.run(["kubectl", "apply", "-f", "-"], input=json.dumps(document), text=True, check=True)


def bind(name, port):
    cid = subprocess.check_output(
        ["docker", "compose", "-f", str(HERE.parent / "docker-compose.yml"),
         "-f", str(HERE.parent / "apps.yml"), "ps", "-q", name], text=True
    ).strip()
    if not cid:
        raise SystemExit(f"Start the Compose service {name!r} before binding it into K3s.")
    container = json.loads(subprocess.check_output(["docker", "inspect", cid], text=True))[0]
    addr = container["NetworkSettings"]["Networks"]["evohelix_default"]["IPAddress"]
    metadata = {"name": name, "namespace": "evohelix"}
    apply({"apiVersion": "v1", "kind": "Service", "metadata": metadata, "spec": {"ports": [{"port": port}]}})
    apply({"apiVersion": "v1", "kind": "Endpoints", "metadata": metadata,
           "subsets": [{"addresses": [{"ip": addr}], "ports": [{"port": port}]}]})


if __name__ == "__main__":
    subprocess.run(["kubectl", "apply", "-f", str(HERE / "base" / "namespaces.yaml")], check=True)
    for service, port in {"postgres": 5432, "kafka": 9092, "etcd": 2379, "minio": 9000, "redis": 6379,
                          "clickhouse": 8123, "prometheus": 9090, "mock-llm": 8080,
                          "mock-agent": 8082, "demo-tools": 8083}.items():
        bind(service, port)
    # Kafka's advertised broker hostname is 'kafka', including for the KEDA operator.
    apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": "kafka", "namespace": "keda"},
           "spec": {"type": "ExternalName", "externalName": "kafka.evohelix.svc.cluster.local"}})
    subprocess.run(["kubectl", "apply", "-k", str(HERE)], check=True)
