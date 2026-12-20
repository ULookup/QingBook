#!/usr/bin/env python3
"""Prepare a new, independent QingBook Compose installation. Never update a running one."""
import argparse
import base64
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess

from qb import FILES, INIT, Stack, require, require_unused

SOURCE = Path(__file__).resolve().parents[2]
DOMAINS = "user friend message_store conversation space recommendation calendar assistant config_center group receipt".split()
CACHES = ("conversation", "group", "message-store", "receipt")
NATS_ROLES = ("gateway", "auth", "push")
CREDENTIALS = {
    "local-init-only": "VM_MYSQL_ROOT",
    "local-auth-redis-only": "VM_AUTH_REDIS",
    "local-minio": "VM_MINIO_USER",
    "local-objects-only": "VM_MINIO_PASS",
    **{f"local-{name}-only": "VM_NATS_" + name.upper() for name in NATS_ROLES},
    **{f"local-{name}-only": "VM_DB_" + name.upper() for name in DOMAINS},
}


def cache_key(name):
    return "VM_CACHE_KEY_" + name.replace("-", "_").upper()


def credentials():
    names = [
        "QS_CONFIG_ADMIN_TOKEN", "QS_CONFIG_READ_TOKEN", "QS_MODERATION_TOKEN", "QS_INDEX_TOKEN",
        "QS_MEMORY_QDRANT_READ_KEY", "QS_MEMORY_QDRANT_WRITE_KEY", "QS_MEMORY_ENCODER_KEY",
        "QS_GRAFANA_PASSWORD", "VM_CACHE", "VM_DB_WORKER", *CREDENTIALS.values(),
        *map(cache_key, CACHES),
    ]
    values = {key: secrets.token_hex(32) for key in names}
    # NATS parses environment substitutions as configuration tokens. A hex
    # value starting with e.g. 1e3 may be interpreted as a number.
    for role in NATS_ROLES:
        key = "VM_NATS_" + role.upper()
        values[key] = "qb_" + values[key]
    values.update(QS_CONFIG_MASTER_KEY=base64.b64encode(secrets.token_bytes(32)).decode(),
                  QS_WRITE_KEYS="vm1:" + secrets.token_hex(32), VM_MINIO_USER="qb" + secrets.token_hex(8),
                  QS_OTLP_ENDPOINT="http://otel:4318/v1/traces")
    return values


def ref(key):
    return "${" + key + ":?missing " + key + "}"


def rewrite(value):
    if value == "redis://redis:6379":
        return "redis://:" + ref("VM_CACHE") + "@redis:6379"
    for default, key in CREDENTIALS.items():
        value = value.replace(default, ref(key))
    return value


def overlay(services, tag):
    # Keep only the differences from the resolved Compose files. Never serialize
    # their full environment, which already contains interpolated credentials.
    updates = {}
    for name, service in services.items():
        update = {} if name in INIT else {"restart": "unless-stopped"}
        if service["image"].startswith("qingbook/"):
            update["image"] = service["image"].split(":")[0] + ":" + tag
        env = {k: rewrite(v) for k, v in service.get("environment", {}).items()
               if isinstance(v, str) and rewrite(v) != v}
        if name in CACHES:
            env["QS_CACHE_KEY"] = ref(cache_key(name))
        if name == "mysql":
            env["QS_MYSQL_PRIVATE_INIT"] = "1"
            env.update({key: ref(key) for key in CREDENTIALS.values() if key.startswith("VM_DB_")})
            update["healthcheck"] = {"test": ["CMD-SHELL",
                'MYSQL_PWD="$$VM_DB_RECEIPT" mysql -h127.0.0.1 -uqs_receipt qs_receipt </dev/null']}
        if name == "memory-worker":
            env["QS_MYSQL_DSN"] = "qs_memory_worker:" + ref("VM_DB_WORKER") + "@tcp(mysql:3306)/qs_assistant"
        if name == "auth-redis":
            update["command"] = list(map(rewrite, service["command"]))
        if name == "redis":
            update["command"] = service["command"] + ["--requirepass", ref("VM_CACHE")]
        if name == "prometheus":
            update["volumes"] = ["qs-vm-prom:/prometheus"]
        if name == "grafana":
            update["volumes"] = ["qs-vm-grafana:/var/lib/grafana"]
        if env:
            update["environment"] = env
        if update:
            updates[name] = update
    return {"services": updates, "volumes": {"qs-vm-prom": {}, "qs-vm-grafana": {}}}


def prepare(root, project, tag, model):
    require(not root.is_relative_to(SOURCE), "部署目录必须位于仓库外。")
    require(re.fullmatch(r"[a-z0-9][a-z0-9_-]*", project), "项目名无效。")
    require(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}", tag), "镜像标签无效。")
    require(all((model / path).is_file() for path in
                ("config.json", "tokenizer.json", "1_Pooling/config.json", "model.safetensors")),
            "缺少 BGE 模型、分词器或池化配置。")
    require_unused(project)
    # New directory only. Never recreate credentials next to an old data volume.
    root.mkdir(mode=0o700, parents=True)
    (root / "private").mkdir(mode=0o700)
    values = credentials()
    with (root / "private/runtime.env").open("x") as stream:
        os.fchmod(stream.fileno(), 0o600)
        for key, value in values.items():
            stream.write(f"{key}={value}\n")
    for path in (*FILES, "compose.search.yaml", "compose.search-observe.yaml",
                 "deploy/mysql/init.sh", "deploy/nats/server.conf"):
        dest = root / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SOURCE / path, dest)
        dest.chmod(0o755 if path.endswith(".sh") else 0o644)
    observe = root / "deploy/observe"
    observe.mkdir()
    for name in ("prometheus.yml", "alerts.yml", "search-targets.yml", "writer-targets.yml",
                 "tempo.yml", "otel.yml", "datasources.yml", "dashboards.yml", "dashboard.json"):
        path = observe / name
        shutil.copyfile(SOURCE / "deploy/observe" / name, path)
        path.chmod(0o644)
    metadata = {"project": project, "tag": tag, "model": str(model)}
    (root / "vm.json").write_text(json.dumps(metadata) + "\n")
    stack = Stack(root)
    base = json.loads(stack.compose("config", "--format", "json", base=True, capture=True))
    data = json.dumps(overlay(base["services"], tag), indent=2)
    require(not any(value in data for value in values.values()), "覆盖文件中出现了明文配置。")
    (root / "compose.vm.json").write_text(data + "\n")
    final = stack.config()
    for name, spec in final["services"].items():
        runtime = json.dumps([spec.get(key) for key in ("environment", "command", "healthcheck")])
        require("local-" not in runtime, name + " 仍使用开发凭据。")
        require(all(p["host_ip"] == "127.0.0.1" for p in spec.get("ports", [])), name + " 端口未限定本机。")
    shutil.copyfile(SOURCE / "deploy/vm/qb.py", root / "qb")
    (root / "qb").chmod(0o700)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path)
    cli.add_argument("--project", default="qingbook-vm")
    cli.add_argument("--model-dir", type=Path, required=True)
    cli.add_argument("--tag", required=True, help="local QingBook image tag")
    args = cli.parse_args()
    try:
        prepare(args.directory.resolve(), args.project, args.tag, args.model_dir.resolve())
    except FileExistsError:
        raise SystemExit("目标目录已存在，不会覆盖配置。") from None
    except (OSError, subprocess.CalledProcessError) as err:
        raise SystemExit("准备失败，请检查 Docker、目录及 Compose 文件。 " + type(err).__name__) from None
    print("配置已准备。请在部署目录执行 ./qb up 启动。")


if __name__ == "__main__":
    main()
