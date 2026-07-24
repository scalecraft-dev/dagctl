"""Tests for dagctl.yaml config file loading."""

import os
from pathlib import Path

import pytest

from dagctl._config_file import apply_config_to_kwargs, load_config


@pytest.fixture
def tmp_project(tmp_path):
    return tmp_path


def _write_yaml(project_path, content):
    (Path(project_path) / "dagctl.yaml").write_text(content)


class TestLoadConfig:
    def test_load_valid_yaml(self, tmp_project):
        _write_yaml(
            tmp_project,
            """\
dispatch: k8s
k8s:
  namespace: dagctl-workers
  image: my-registry/dagctl-worker:latest
  service_account: dagctl-worker
  cpu_request: "1"
  memory_request: "2Gi"
execution:
  max_retries: 5
  poll_interval_seconds: 120
""",
        )
        raw = load_config(str(tmp_project))
        assert raw["dispatch"] == "k8s"
        assert raw["k8s"]["namespace"] == "dagctl-workers"
        assert raw["k8s"]["image"] == "my-registry/dagctl-worker:latest"
        assert raw["execution"]["max_retries"] == 5

    def test_load_missing_file(self, tmp_project):
        raw = load_config(str(tmp_project))
        assert raw == {}

    def test_load_empty_file(self, tmp_project):
        _write_yaml(tmp_project, "")
        raw = load_config(str(tmp_project))
        assert raw == {}

    def test_load_non_dict_yaml(self, tmp_project):
        _write_yaml(tmp_project, "- item1\n- item2\n")
        raw = load_config(str(tmp_project))
        assert raw == {}


class TestApplyConfig:
    def test_yaml_values_mapped(self):
        raw = {
            "dispatch": "k8s",
            "k8s": {
                "namespace": "workers",
                "image": "img:latest",
                "service_account": "sa",
                "max_concurrent_jobs": 8,
                "batch_size_limit": 12,
            },
            "execution": {
                "max_retries": 5,
                "poll_interval_seconds": 120,
            },
        }
        result = apply_config_to_kwargs(raw, {})
        assert result["dispatch_mode"] == "k8s"
        assert result["k8s_namespace"] == "workers"
        assert result["k8s_image"] == "img:latest"
        assert result["k8s_service_account"] == "sa"
        assert result["max_concurrent_jobs"] == 8
        assert result["batch_size_limit"] == 12
        assert result["max_retries"] == 5
        assert result["poll_interval_seconds"] == 120

    def test_cli_overrides_yaml(self):
        raw = {
            "dispatch": "k8s",
            "k8s": {"namespace": "from-yaml"},
        }
        cli = {"k8s_namespace": "from-cli"}
        result = apply_config_to_kwargs(raw, cli)
        assert result["k8s_namespace"] == "from-cli"

    def test_cli_none_does_not_override(self):
        raw = {"k8s": {"namespace": "from-yaml"}}
        cli = {"k8s_namespace": None}
        result = apply_config_to_kwargs(raw, cli)
        assert result["k8s_namespace"] == "from-yaml"

    def test_empty_yaml_empty_cli(self):
        result = apply_config_to_kwargs({}, {})
        assert result == {}

    def test_partial_k8s_section(self):
        raw = {"k8s": {"namespace": "workers"}}
        result = apply_config_to_kwargs(raw, {})
        assert result == {"k8s_namespace": "workers"}
        assert "k8s_image" not in result

    def test_leader_election_section(self):
        raw = {
            "leader_election": {
                "enabled": True,
                "lease_name": "my-lease",
                "lease_duration": 45,
                "renew_deadline": 30,
                "retry_period": 10,
            }
        }
        result = apply_config_to_kwargs(raw, {})
        assert result["leader_election_enabled"] is True
        assert result["leader_lease_name"] == "my-lease"
        assert result["leader_lease_duration_seconds"] == 45
        assert result["leader_lease_renew_seconds"] == 30
        assert result["leader_retry_period_seconds"] == 10

    def test_health_section(self):
        raw = {"health": {"port": 9090}}
        result = apply_config_to_kwargs(raw, {})
        assert result["health_port"] == 9090

    def test_worker_env_section(self):
        raw = {
            "k8s": {
                "namespace": "workers",
                "worker_env": [
                    {"name": "FOO", "value": "bar"},
                    {"name": "SECRET", "valueFrom": {"secretKeyRef": {"name": "s", "key": "k"}}},
                ],
            }
        }
        result = apply_config_to_kwargs(raw, {})
        assert len(result["k8s_worker_env"]) == 2
        assert result["k8s_worker_env"][0]["name"] == "FOO"

    def test_unknown_keys_warns(self, caplog):
        import logging
        raw = {"dispatch": "k8s", "bogus_key": "value", "k8s": {"namespace": "w", "bad_field": "x"}}
        with caplog.at_level(logging.WARNING):
            apply_config_to_kwargs(raw, {})
        assert "unrecognized top-level key 'bogus_key'" in caplog.text
        assert "unrecognized key 'bad_field' in 'k8s'" in caplog.text

    def test_cli_overrides_leader_election(self):
        raw = {"leader_election": {"enabled": False}}
        cli = {"leader_election_enabled": True}
        result = apply_config_to_kwargs(raw, cli)
        assert result["leader_election_enabled"] is True
