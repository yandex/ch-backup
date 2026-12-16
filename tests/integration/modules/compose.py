"""
Docker Compose interface.
"""

import logging
import os
import shlex
import shutil
import subprocess
import sys
import time

import yaml

from tests.integration.diagnostics import print_untrusted

from . import docker, utils
from .typing import ContextT

COMPOSE_UP_DOWN_TIMEOUT = 30
COMPOSE_UP_RETRIES = 2
COMPOSE_DOWN_RETRIES = 3
COMPOSE_RETRY_DELAY = 2
MISSING_EXIT_EVENT = "tried to kill container, but did not receive an exit event"


@utils.env_stage("create", fail=True)
def build_images(context: ContextT) -> None:
    """
    Build docker images.
    """
    _call_compose(context.conf, command="build")


@utils.env_stage("start", fail=True)
def startup_containers(context: ContextT) -> None:
    """
    Start up docker containers.
    """
    for attempt in range(COMPOSE_UP_RETRIES + 1):
        if _try_start_containers(context, attempt):
            return
        logging.warning(
            "Container I/O pipe setup timed out, retrying Compose up (%d/%d)",
            attempt + 1,
            COMPOSE_UP_RETRIES,
        )
        # Other services may already be running with partially initialized data.
        shutdown_containers(context)
        time.sleep(COMPOSE_RETRY_DELAY)


def _try_start_containers(context: ContextT, attempt: int) -> bool:
    """Return False only when a clean retry is possible."""
    project_name = _project_name(context.conf)
    try:
        _call_compose(
            context.conf,
            project_name=project_name,
            command=f"up -d --timeout {COMPOSE_UP_DOWN_TIMEOUT}",
            capture_stderr=True,
        )
    except subprocess.CalledProcessError as error:
        # Behave may remove containers after a failed setup hook.
        _log_failed_health_checks(context)
        if attempt < COMPOSE_UP_RETRIES and any(
            "failed to start io pipe copy" in line
            and "context deadline exceeded" in line
            for line in (error.stderr or "").splitlines()
        ):
            return False

        try:
            _call_compose(
                context.conf,
                project_name=project_name,
                command="logs --no-color --timestamps",
            )
        except Exception:
            logging.exception("Failed to collect container startup logs")
        # Behave reports the exception after Compose's output has scrolled past.
        stderr_lines = (error.stderr or "").strip().splitlines()
        if stderr_lines:
            raise RuntimeError(
                f"Docker Compose startup failed: {stderr_lines[-1]}"
            ) from error
        raise
    return True


def _log_failed_health_checks(context: ContextT) -> None:
    try:
        for container in docker.get_containers(context):
            health = container.attrs["State"].get("Health")
            if health and health["Status"] == "unhealthy":
                print_untrusted(
                    f"Failed health checks for {container.name}: {health['Log']}"
                )
    except Exception:
        logging.exception("Failed to collect container health checks")


@utils.env_stage("stop", fail=True)
def shutdown_containers(context: ContextT) -> None:
    """
    Shutdown and remove docker containers.
    """
    project_name = _project_name(context.conf)
    try:
        _call_compose(context.conf, project_name=project_name, command="kill")
    except subprocess.CalledProcessError:
        # Even a failed kill must be followed by removal. Starting the next
        # scenario with surviving containers would reuse its predecessor's data.
        logging.exception("Container kill failed; attempting Compose down")
    command = f"down --volumes --remove-orphans --timeout {COMPOSE_UP_DOWN_TIMEOUT}"
    for attempt in range(COMPOSE_DOWN_RETRIES + 1):
        try:
            _call_compose(
                context.conf,
                project_name=project_name,
                command=command,
                capture_stderr=True,
            )
        except subprocess.CalledProcessError as error:
            if attempt == COMPOSE_DOWN_RETRIES or MISSING_EXIT_EVENT not in (
                error.stderr or ""
            ):
                raise
            logging.warning(
                "Docker did not confirm container exit; retrying Compose down (%d/%d)",
                attempt + 1,
                COMPOSE_DOWN_RETRIES,
            )
            time.sleep(COMPOSE_RETRY_DELAY)
        else:
            break
    remaining = docker.get_containers(context)
    if remaining:
        raise RuntimeError(
            "Containers survived environment reset: "
            + ", ".join(container.name for container in remaining)
        )


@utils.env_stage("create", fail=True)
def create_config(context: ContextT) -> None:
    """
    Generate docker-compose.yml file.
    """
    compose_config = _generate_compose_config(context)
    _write_compose_config(context, compose_config)


def _generate_compose_config(context: ContextT) -> dict:
    """
    Create docker compose config.
    """
    config = context.conf
    services = config["services"]
    network_name = config["network_name"]

    compose_conf: dict = {
        "networks": {
            "test-net": {
                "name": network_name,
                "external": True,
            },
        },
        "services": {},
    }

    # Generate service config for each image`s instance
    # Also relative to config file location.
    for name, props in services.items():
        instances = props.get("docker_instances", 1)
        if not instances:
            continue
        # This num is also used in hostnames, later in
        # generate_service_dict()
        for num in range(1, instances + 1):
            instance_name = f"{name}{num:02d}"
            service_conf = _generate_service_config(config, instance_name, props)
            # Fill in local placeholders with own context.
            # Useful when we need to reference stuff like
            # hostname or domainname inside of the other config value.
            service_conf = utils.format_object(service_conf, **service_conf)
            compose_conf["services"].update({instance_name: service_conf})

    return compose_conf


def _generate_service_config(
    config: dict, instance_name: str, instance_config: dict
) -> dict:
    """
    Generates a single service config based on name and
    instance config.

    All paths are relative to the location of compose-config.yaml
    (which is ./staging/compose-config.yaml by default)
    """
    staging_dir = config["staging_dir"]
    network_name = config["network_name"]

    volumes = [
        "../:/code:rw",
        "../ch_backup:/var/tmp/ch-backup/ch_backup:rw",
    ]
    if os.path.exists(os.path.join(staging_dir, f"images/{instance_name}/config")):
        volumes.append(f"./images/{instance_name}/config:/config:rw")

    # Take care of port forwarding
    ports_list = []
    for port in instance_config.get("expose", {}).values():
        ports_list.append(port)

    dependencies = {}
    for dependency, condition in instance_config.get("depends_on", {}).items():
        for num in range(
            1, config["services"][dependency].get("docker_instances", 1) + 1
        ):
            dependencies[f"{dependency}{num:02d}"] = {"condition": condition}

    service = {
        "build": {
            "context": "..",
            "dockerfile": f"{staging_dir}/images/{instance_name}/Dockerfile",
            "args": instance_config.get("args", []),
        },
        "image": f"{instance_name}:{network_name}",
        "hostname": instance_name,
        "domainname": network_name,
        "depends_on": dependencies,
        # Networks. We use external anyway.
        "networks": instance_config.get("networks", ["test-net"]),
        "environment": instance_config.get("environment", []),
        # Nice container name with domain name part.
        # This results, however, in a strange rdns name:
        # the domain part will end up there twice.
        # Does not affect A or AAAA, though.
        "container_name": f"{instance_name}.{network_name}",
        # Reap orphaned children from commands executed during the scenario.
        "init": True,
        "labels": {"ch-backup.integration.environment": network_name},
        # Ports exposure
        "ports": ports_list,
        "volumes": volumes + instance_config.get("volumes", []),
        # https://github.com/moby/moby/issues/12080
        "tmpfs": "/var/run",
        "external_links": instance_config.get("external_links", []),
    }

    if "healthcheck" in instance_config:
        service["healthcheck"] = instance_config["healthcheck"]

    return service


def _write_compose_config(context: ContextT, compose_config: dict) -> None:
    """
    Dumps compose config into a file in Yaml format.
    """
    config_path = _config_path(context.conf)

    os.makedirs(os.path.dirname(config_path), exist_ok=True)
    with open(config_path, "w", encoding="utf-8") as file:
        yaml.dump(compose_config, stream=file, default_flow_style=False, indent=4)

    try:
        _validate_config(context)
    except subprocess.CalledProcessError as err:
        raise RuntimeError(f"Config validation failed with: {err}")


def _validate_config(context: ContextT) -> None:
    """
    Perform config validation by calling `docker-compose config`
    """
    _call_compose(context.conf, command="config")


def _call_compose(
    conf: dict, *, command: str, project_name: str = None, capture_stderr: bool = False
) -> None:
    """
    Execute Docker Compose command.
    """
    docker_compose = "docker-compose"
    if shutil.which(docker_compose) is None:
        docker_compose = "docker compose"

    shell_command = shlex.split(docker_compose) + ["--file", _config_path(conf)]
    if project_name:
        shell_command += ["-p", project_name]
    shell_command += shlex.split(command)

    # Note: build paths are resolved relative to config file location.
    if capture_stderr:
        result = subprocess.run(
            shell_command,
            check=False,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            errors="replace",
        )
        print(result.stderr, end="", file=sys.stderr, flush=True)
        result.check_returncode()
    else:
        subprocess.check_call(shell_command)


def _config_path(config: dict) -> str:
    """
    Return file path to docker compose config file.
    """
    return os.path.join(config["staging_dir"], "docker-compose.yml")


def _project_name(conf):
    return conf["network_name"]
