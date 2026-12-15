"""
Variables that influence testing behavior are defined here.
"""

import os
import re
import sys
import uuid

from tests.integration.modules.utils import generate_random_string


def create():
    """
    Create test configuration (non-idempotent function).
    """
    # Docker network name. Also used as an instance and domain name.
    network_name = os.getenv("INTEGRATION_ENV_ID") or f"chb-{uuid.uuid4().hex}"
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", network_name):
        raise ValueError("INTEGRATION_ENV_ID must be a lowercase DNS label")

    clickhouse_instances = 2
    bucket = "ch-backup"
    cloud_storage_bucket = "cloud-storage"
    s3 = {
        "container": "seaweedfs01",
        "bucket": bucket,
        "cloud_storage_bucket": cloud_storage_bucket,
        "buckets": [bucket, f"{bucket}-copy"]
        + [
            f"{cloud_storage_bucket}-{num:02d}"
            for num in range(1, clickhouse_instances + 1)
        ],
        "port": 9000,
        "endpoint": "http://seaweedfs01:9000",
        "access_secret_key": generate_random_string(40),
        "access_key_id": generate_random_string(20),
        "proxy_resolver": {
            "uri": f"http://proxy-api01.{network_name}:8080",
            "proxy_port": 4080,
        },
        "boto_config": {
            "addressing_style": "auto",
            "region_name": "us-east-1",
        },
    }

    zk = {
        "uri": f"zookeeper01.{network_name}",
        "port": 2181,
        "secure_port": 2281,
        "secure": True,
        "user": "clickhouse",
        "password": "password.password.password",
        "shared_node": "shared",
    }

    return {
        "images_dir": "images",
        "staging_dir": "staging",
        "network_name": network_name,
        "s3": s3,
        "zk": zk,
        "ch_backup": {
            "encrypt_key": generate_random_string(32),
            "system_database": "_system",
        },
        "ch_version": os.getenv("CLICKHOUSE_VERSION"),
        "default_feature_flags": ["zookeeper"],
        # A dict with all services that are going to interact in this
        # testing environment.
        "services": {
            "clickhouse": {
                "db": {
                    "user": "reader",
                    "password": "reader_password",
                },
                "expose": {
                    "http": 8123,
                    "clickhouse": 9000,
                    "ssh": 22,
                },
                "docker_instances": clickhouse_instances,
                "depends_on": {
                    "seaweedfs": "service_healthy",
                    "proxy": "service_started",
                    "proxy-api": "service_started",
                    "zookeeper": "service_healthy",
                },
                "external_links": [f'{zk["uri"]}:zookeeper'],
                "args": {
                    "PYTHON_VERSION": ".".join(map(str, sys.version_info[:2])),
                    "CLICKHOUSE_VERSION": "$CLICKHOUSE_VERSION",
                    "DEV_MODE": "$DEV_MODE",
                },
            },
            "seaweedfs": {
                "expose": {
                    "http": s3["port"],
                },
            },
            "proxy": {
                "container": "proxy01",
                "expose": {
                    "tcp": 4080,
                },
            },
            "broken-proxy": {
                "expose": {
                    "http": 4080,
                },
            },
            "proxy-api": {
                "expose": {
                    "http": 8080,
                },
                "environment": [f"NETWORK={network_name}"],
            },
            "zookeeper": {
                "expose": {
                    "tcp": 2181,
                    "tls": 2281,
                },
                "args": {
                    "CLICKHOUSE_VERSION": "$CLICKHOUSE_VERSION",
                },
                "healthcheck": {
                    "test": [
                        "CMD-SHELL",
                        "printf mntr | nc -w 2 127.0.0.1 2181 "
                        "| grep -q '^zk_server_state[[:space:]]'",
                    ],
                    # Allow for leader election and probe scheduling on busy runners.
                    "start_period": "10s",
                    "interval": "1s",
                    "timeout": "5s",
                    "retries": 30,
                },
            },
        },
    }
