"""Integration environment startup tests."""

import subprocess
from types import SimpleNamespace
from unittest.mock import patch

import pytest

# The integration Docker client connects at import time.
with patch("docker.from_env"):
    from tests.integration.modules import compose

PIPE_TIMEOUT = "failed to start io pipe copy: context deadline exceeded"


def test_startup_recovers_after_pipe_timeout(tmp_path, monkeypatch):
    failures = tmp_path / "stage-failures.jsonl"
    monkeypatch.setenv("INTEGRATION_STAGE_FAILURES", str(failures))
    error = subprocess.CalledProcessError(1, "up", stderr=PIPE_TIMEOUT)
    with (
        patch.object(
            compose, "_call_compose", side_effect=[error, None, None, None, None]
        ) as run,
        patch.object(compose.docker, "get_containers", return_value=[]),
        patch.object(compose.time, "sleep"),
    ):
        compose.startup_containers(SimpleNamespace(conf={"network_name": "worker"}))

    assert not failures.exists()
    assert run.call_args_list[0].kwargs["capture_stderr"]
    assert [c.kwargs["command"].split()[0] for c in run.call_args_list] == [
        "up",
        "logs",
        "kill",
        "down",
        "up",
    ]


@pytest.mark.parametrize(
    "stderr, attempts",
    [
        (PIPE_TIMEOUT, 3),
        ("failed to start io pipe copy: permission denied", 1),
        ("context deadline exceeded", 1),
        ("container zookeeper01 is unhealthy", 1),
    ],
)
def test_startup_failure(stderr, attempts, caplog):
    health = {"Status": "unhealthy", "Log": [{"Output": "probe timed out"}]}
    keeper = SimpleNamespace(name="zookeeper01", attrs={"State": {"Health": health}})
    error = subprocess.CalledProcessError(1, "up", stderr=stderr)
    with (
        patch.object(compose.docker, "get_containers", return_value=[keeper]),
        patch.object(
            compose, "_call_compose", side_effect=[error, None] * attempts
        ) as run,
        patch.object(compose, "shutdown_containers") as reset,
        patch.object(compose.time, "sleep"),
        pytest.raises(subprocess.CalledProcessError) as raised,
    ):
        compose.startup_containers(SimpleNamespace(conf={"network_name": "worker"}))

    assert raised.value is error
    assert reset.call_count == attempts - 1
    assert run.call_count == attempts * 2
    assert "zookeeper01" in caplog.text
    assert "probe timed out" in caplog.text
