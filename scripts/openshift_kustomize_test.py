"""Regression tests for the OpenShift KubeRay manifests."""

from pathlib import Path
import os
import shutil
import subprocess

import yaml


REPO_ROOT = Path(__file__).absolute().parent.parent


def kustomize_command():
    """Return an available Kustomize command for local and CI environments."""
    configured_binary = os.environ.get("KUSTOMIZE_BIN")
    if configured_binary:
        return [configured_binary, "build"]

    local_binary = REPO_ROOT / "ray-operator/bin/kustomize"
    if local_binary.is_file() and os.access(str(local_binary), os.X_OK):
        return [str(local_binary), "build"]

    kubectl = shutil.which("kubectl")
    if kubectl:
        return [kubectl, "kustomize"]

    raise RuntimeError("Neither Kustomize nor kubectl kustomize is available")


def render_openshift_overlay():
    """Render the OpenShift overlay and return its Kubernetes objects."""
    result = subprocess.run(
        kustomize_command() + [str(REPO_ROOT / "ray-operator/config/openshift")],
        check=True,
        capture_output=True,
        text=True,
    )
    return [obj for obj in yaml.safe_load_all(result.stdout) if obj]


def test_kuberay_operator_selector_preserves_rhoai_351_labels():
    """The selector must stay compatible with the RHOAI 3.5.1 Deployment."""
    deployment = next(
        obj
        for obj in render_openshift_overlay()
        if obj.get("kind") == "Deployment"
        and obj.get("metadata", {}).get("name") == "kuberay-operator"
    )

    expected_labels = {
        "app.kubernetes.io/name": "kuberay",
        "app.kubernetes.io/component": "kuberay-operator",
        "app.kubernetes.io/part-of": "ray",
        "app.opendatahub.io/ray": "true",
    }

    assert deployment["spec"]["selector"]["matchLabels"] == expected_labels
    assert deployment["spec"]["template"]["metadata"]["labels"] == expected_labels


def test_kuberay_operator_service_uses_https_metrics_port():
    """OpenShift overlay must not advertise stale HTTP metrics on 8080 (RHOAIENG-102096)."""
    service = next(
        obj
        for obj in render_openshift_overlay()
        if obj.get("kind") == "Service"
        and obj.get("metadata", {}).get("name") == "kuberay-operator"
    )

    annotations = service["metadata"].get("annotations", {})
    assert annotations.get("prometheus.io/port") == "8443"
    assert annotations.get("prometheus.io/scheme") == "https"
    assert annotations.get("prometheus.io/scrape") == "true"

    port_names = {port["name"]: port for port in service["spec"]["ports"]}
    assert "monitoring-port" not in port_names
    assert port_names["https"]["port"] == 8443
    assert port_names["https"]["targetPort"] == 8443


def test_kuberay_operator_metrics_networkpolicy_present():
    """Operator metrics NetworkPolicy must ship in the OpenShift overlay (RHOAIENG-96339 / 102096)."""
    policy = next(
        obj
        for obj in render_openshift_overlay()
        if obj.get("kind") == "NetworkPolicy"
        and obj.get("metadata", {}).get("name") == "kuberay-operator-allow-metrics-traffic"
    )

    assert policy["spec"]["policyTypes"] == ["Ingress"]
    ingress = policy["spec"]["ingress"]

    metrics_rule = next(
        rule
        for rule in ingress
        if any(
            port.get("port") == 8443 and port.get("protocol") == "TCP"
            for port in rule.get("ports", [])
        )
    )
    monitoring_namespaces = {
        selector["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
        for selector in metrics_rule.get("from", [])
        if "namespaceSelector" in selector
    }
    assert monitoring_namespaces == {
        "openshift-monitoring",
        "openshift-user-workload-monitoring",
        "redhat-ods-monitoring",
    }

    health_ports = {
        port["port"]
        for rule in ingress
        if "from" not in rule
        for port in rule.get("ports", [])
    }
    assert 8082 in health_ports
    assert 9443 in health_ports


def test_kuberay_operator_history_related_images_from_params():
    """OpenShift overlay must wire History Server and collector RELATED_IMAGE_* env vars."""
    deployment = next(
        obj
        for obj in render_openshift_overlay()
        if obj.get("kind") == "Deployment"
        and obj.get("metadata", {}).get("name") == "kuberay-operator"
    )
    env = {
        item["name"]: item["value"]
        for item in deployment["spec"]["template"]["spec"]["containers"][0]["env"]
        if "value" in item
    }
    params_path = REPO_ROOT / "ray-operator/config/openshift/params.env"
    params = dict(
        line.split("=", 1)
        for line in params_path.read_text(encoding="utf-8").splitlines()
        if "=" in line and not line.strip().startswith("#")
    )

    assert env["RELATED_IMAGE_RAY_HISTORY_SERVER"] == params["ray-history-server-image"]
    assert env["RELATED_IMAGE_RAY_HISTORY_COLLECTOR"] == params["ray-history-collector-image"]
    assert "odh-history-server" in env["RELATED_IMAGE_RAY_HISTORY_SERVER"]
    assert "odh-collector" in env["RELATED_IMAGE_RAY_HISTORY_COLLECTOR"]
