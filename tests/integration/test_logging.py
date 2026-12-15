# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Integration tests for charm logging forwarding to Loki via loki_push_api."""

import json
import time
import urllib.parse

import jubilant
from conftest import APP_NAME, GIT_SYNC_IMAGE


def _query_loki_streams(
    juju: jubilant.Juju,
    logql: str,
    start_ns: int,
    loki_unit: str = "loki/0",
) -> list[dict]:
    """Query Loki's query_range API from inside the Loki unit."""
    encoded_query = urllib.parse.quote(logql, safe="")
    url = f"http://localhost:3100/loki/api/v1/query_range?query={encoded_query}&start={start_ns}&limit=500"
    raw = juju.ssh(loki_unit, f"curl -s '{url}'")
    payload = json.loads(raw)
    assert payload.get("status") == "success", f"Unexpected Loki response: {raw}"
    return payload.get("data", {}).get("result", [])


def test_logging_integration_forwards_to_loki_and_stops_on_removal(
    juju: jubilant.Juju,
    charm,
):
    """Verify provider-configurator charm logs reach Loki and stop after relation removal."""
    juju.deploy(
        charm,
        app=APP_NAME,
        resources={"git-sync-image": GIT_SYNC_IMAGE},
    )
    juju.deploy("loki-k8s", app="loki", channel="3.7/stable", trust=True)
    juju.deploy("opentelemetry-collector-k8s", app="otelcol", channel="0.130/stable", trust=True)
    juju.integrate("otelcol:send-loki-logs", "loki:logging")

    try:
        juju.integrate(f"{APP_NAME}:logging", "otelcol:receive-loki-logs")
        juju.wait(
            lambda status: (
                jubilant.all_active(status, "otelcol", "loki")
                and jubilant.all_agents_idle(status, APP_NAME, "otelcol", "loki")
                and "logging" in status.apps[APP_NAME].relations
            ),
            error=jubilant.any_error,
            successes=3,
            delay=5,
        )

        # Wait until Loki's ingester ring is actually ready to accept pushes (HTTP 200).
        for _ in range(24):
            status_code = juju.ssh(
                "loki/0", "curl -s -o /dev/null -w '%{http_code}' http://localhost:3100/ready"
            ).strip()
            if status_code == "200":
                break
            time.sleep(5)
        else:
            raise AssertionError("Loki did not become ready to ingest logs")

        # Trigger a fresh config-changed hook after Loki and logging relation are ready.
        start_ns = time.time_ns()
        juju.config(APP_NAME, {"airflow_provider_configurations_sync_period": "30s"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(status, APP_NAME),
            error=jubilant.any_error,
        )

        logql = f'{{juju_model="{juju.model}", juju_application="{APP_NAME}", job="charm-logs"}}'
        found_logs = False
        for _ in range(18):
            streams = _query_loki_streams(juju, logql, start_ns)
            for stream in streams:
                labels = stream.get("stream", {})
                assert labels.get("juju_model") == juju.model
                assert labels.get("juju_model_uuid")
                assert labels.get("juju_application") == APP_NAME
                assert labels.get("juju_charm") == APP_NAME
                assert labels.get("juju_unit") == f"{APP_NAME}/0"
                assert labels.get("job") == "charm-logs"
                if any(
                    "airflow_provider_configurations_file_path" in v[1]
                    for v in stream.get("values", [])
                ):
                    found_logs = True
            if found_logs:
                break
            time.sleep(5)
        assert found_logs, (
            f"Expected real charm_logging record in Loki for {APP_NAME} under {logql}"
        )

        # Remove the logging relation and verify subsequent hooks stop forwarding logs.
        juju.remove_relation(f"{APP_NAME}:logging", "otelcol:receive-loki-logs")
        juju.wait(
            lambda status: (
                jubilant.all_agents_idle(status, APP_NAME, "otelcol")
                and "logging" not in status.apps[APP_NAME].relations
            ),
            error=jubilant.any_error,
        )

        after_remove_ns = time.time_ns()
        juju.config(APP_NAME, {"airflow_provider_configurations_sync_period": "60s"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(status, APP_NAME),
            error=jubilant.any_error,
        )
        time.sleep(15)
        assert _query_loki_streams(juju, logql, after_remove_ns) == []
    finally:
        for app in (APP_NAME, "otelcol", "loki"):
            juju.remove_application(app, force=True)
