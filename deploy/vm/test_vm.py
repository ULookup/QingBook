import contextlib
import io
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import prepare
import qb


class VMTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "instance"
        self.model = Path(tmp.name) / "model files"
        for name in ("config.json", "tokenizer.json", "1_Pooling/config.json", "model.safetensors"):
            path = self.model / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()

    def prepare(self):
        prepare.prepare(self.root, "qb-prepare-test", "test-version", self.model)

    def test_composed_installation(self):
        # Use real Compose interpolation without starting containers or requiring a daemon.
        with patch("subprocess.check_output", return_value=b""), patch.dict(os.environ, {
            "QS_CONFIG_MASTER_KEY": "wrong", "QS_READ_CACHE_URL": "redis://elsewhere",
            "VM_DB_ASSISTANT": "wrong", "COMPOSE_PROFILES": "replicas",
        }):
            self.prepare()
            stack = qb.Stack(self.root)
            services = stack.config()["services"]
            original = stack.file.read_bytes()
            with self.assertRaises(FileExistsError):
                self.prepare()
            self.assertTrue(original == stack.file.read_bytes())

        self.assertEqual(stack.file.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.root.stat().st_mode & 0o777, 0o700)
        overlay = (self.root / "compose.vm.json").read_text()
        self.assertFalse(any(value in overlay for value in stack.keys.values()))
        self.assertNotIn("message2", services)
        for name, spec in services.items():
            if spec["image"].startswith("qingbook/"):
                self.assertTrue(spec["image"].endswith(":test-version"), name)
            self.assertEqual(spec.get("restart") == "unless-stopped", name not in qb.INIT, name)
            self.assertTrue(all(p["host_ip"] == "127.0.0.1" for p in spec.get("ports", [])), name)

        def env(service, key):
            return services[service]["environment"][key]

        self.assertTrue(env("config-center", "QS_CONFIG_MASTER_KEY") == stack.keys["QS_CONFIG_MASTER_KEY"])
        self.assertTrue(env("mysql", "VM_DB_ASSISTANT") in env("assistant", "QS_MYSQL_DSN"))
        self.assertTrue(env("memory-worker", "QS_MYSQL_DSN").startswith("qs_memory_worker:"))
        self.assertFalse(env("memory-worker", "QS_MEMORY_QDRANT_KEY") == env("assistant", "QS_MEMORY_QDRANT_KEY"))
        self.assertEqual(len({env(name, "QS_CACHE_KEY") for name in prepare.CACHES}), 4)
        self.assertTrue(all(stack.keys["VM_CACHE"] in env(name, "QS_REDIS_URL") for name in prepare.CACHES))
        for role in ("gateway", "auth", "push"):
            password = env("nats", "NATS_" + role.upper() + "_PASS")
            self.assertTrue(password in env(role, "QS_NATS_URL"))

    def test_nats_credentials_are_strings_even_for_numeric_hex(self):
        with patch("secrets.token_hex", side_effect=lambda count: "1e" * count):
            values = prepare.credentials()
        for role in ("GATEWAY", "AUTH", "PUSH"):
            self.assertEqual(values["VM_NATS_" + role], "qb_" + "1e" * 32)

    def test_existing_volume(self):
        with patch("subprocess.check_output", side_effect=[b"", b"old-volume"]), self.assertRaises(SystemExit):
            self.prepare()
        self.assertFalse(self.root.exists())

    def test_private_sql_and_development_defaults(self):
        fake = self.model / "mysql"
        fake.write_text("#!/bin/sh\ncat\n")
        fake.chmod(0o700)
        env = dict(PATH=str(self.model) + ":" + os.environ["PATH"], MYSQL_ROOT_PASSWORD="unused",
                   QS_MYSQL_DOMAIN="group")

        def run():
            return subprocess.run(["sh", prepare.SOURCE / "deploy/mysql/init.sh"], env=env, capture_output=True)

        self.assertIn(b"local-group-only", run().stdout)
        env["QS_MYSQL_PRIVATE_INIT"] = "1"
        for bad in (None, "invalid", "'" * 64):
            if bad:
                env["VM_DB_GROUP"] = bad
            result = run()
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(result.stdout)
        env["VM_DB_GROUP"] = secrets.token_hex(32)
        result = run()
        self.assertTrue(result.returncode == 0 and env["VM_DB_GROUP"].encode() in result.stdout)

    def test_rotation_preserves_policy_and_version(self):
        stack = qb.Stack.__new__(qb.Stack)
        settings = dict(provider="openai-compatible", model="deepseek-flash", endpoint=qb.ENDPOINT,
                        enabled=True, history_search=False)
        old = dict(settings=settings, version=7, enabled=True, has_api_key=True)
        stack.admin = Mock(return_value=old)
        with self.assertRaises(SystemExit):
            stack.connect(False)
        stack.admin = Mock(side_effect=[old, {}, dict(old, version=8)])
        with patch("sys.stdin.isatty", return_value=True), patch("getpass.getpass", return_value=secrets.token_hex(24)), \
                contextlib.redirect_stdout(io.StringIO()):
            stack.connect(True)
        update = stack.admin.call_args_list[1].args[0]
        self.assertEqual(update["expected_version"], 7)
        self.assertEqual(update["settings"], settings)
