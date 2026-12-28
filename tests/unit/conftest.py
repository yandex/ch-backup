"""Shared unit-test fixtures."""

import json
import shlex
from datetime import timedelta

import pytest

from ch_backup import logging
from ch_backup.util import utcnow


@pytest.fixture(name="messages")
def info_messages():
    records = []
    sink = logging.logger.add(
        lambda message: records.append(message.record), level="INFO"
    )
    try:
        yield records
    finally:
        logging.logger.remove(sink)


@pytest.fixture
def aws_profile(tmp_path):
    """Write a profile whose credential process returns the supplied test identity."""

    def make(key: str, token: str | None = None, *, expires: bool = False) -> str:
        """Create a separate profile for this storage."""
        profile = tmp_path / f"{key}.aws"
        data = {"Version": 1, "AccessKeyId": key, "SecretAccessKey": key + "-secret"}
        if token is not None:
            data["SessionToken"] = token
        if expires:
            data["Expiration"] = (utcnow() + timedelta(minutes=2)).isoformat()
        response = profile.with_suffix(".json")
        response.write_text(json.dumps(data))
        profile.write_text(
            f"[default]\ncredential_process = cat {shlex.quote(str(response))}\n"
        )
        return str(profile)

    return make
