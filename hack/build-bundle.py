#!/usr/bin/env python3
"""Generate an SDK-free registry+v1 OLM bundle for etcd-multicluster-member-operator.

Usage:
  python3 hack/build-bundle.py VERSION MANAGER_IMAGE@sha256:... [OUT_DIR] [REPLACES_CSV]

Reads:
  - config/crd/bases/etcd-multicluster.managed.openshift.io_members.yaml
  - config/rbac/role.yaml (manager ClusterRole)
  - config/rbac/metrics_auth_role.yaml (metrics authn/authz ClusterRole)
  - config/rbac/leader_election_role.yaml (namespace Role; leases + events only)
  - config/rbac/control_role.yaml (ClusterRole bound to remote control planes)
  - config/priorityclass/priorityclass.yaml (etcd-multicluster-member PriorityClass)
  - config/network-policy/allow-metrics-traffic.yaml
  - config/assets/etcd-multicluster-member-operator-icon.png
"""
import base64
import datetime
import json
import pathlib
import re
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
REPO_URL = "https://github.com/openshift/etcd-multicluster-member-operator"
UMBRELLA_URL = "https://github.com/openshift/etcd-multicluster-operator"
PKG = "etcd-multicluster-member-operator"
CHANNELS = "alpha"
DEFAULT_CHANNEL = "alpha"
OPERATOR_NAMESPACE = "etcd-multicluster-member-operator"
SA_NAME = "etcd-multicluster-member-operator-controller-manager"

CRDS = [
    ("members.etcd-multicluster.managed.openshift.io", "v1alpha1", "Member"),
]


def yq_json_docs(path: pathlib.Path):
    out = subprocess.check_output(["yq", "-o=json", ".", str(path)], text=True)
    dec = json.JSONDecoder()
    docs = []
    idx = 0
    n = len(out)
    while idx < n:
        while idx < n and out[idx].isspace():
            idx += 1
        if idx >= n:
            break
        obj, end = dec.raw_decode(out, idx)
        docs.append(obj)
        idx = end
    return docs


def main():
    if len(sys.argv) not in (3, 4, 5):
        sys.exit("usage: build-bundle.py VERSION MANAGER_IMAGE@sha256:... [OUT_DIR] [REPLACES_CSV]")

    version = sys.argv[1].lstrip("v")
    manager_img = sys.argv[2]
    out = pathlib.Path(sys.argv[3]) if len(sys.argv) >= 4 else ROOT / "dist" / "bundle"
    replaces = sys.argv[4] if len(sys.argv) == 5 else ""

    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.]+)?", version):
        sys.exit(f"invalid semver version: {version}")
    if "@sha256:" not in manager_img:
        sys.exit(f"manager image must be digest-pinned: {manager_img}")

    rbac_path = ROOT / "config" / "rbac" / "role.yaml"
    metrics_auth_path = ROOT / "config" / "rbac" / "metrics_auth_role.yaml"
    leader_path = ROOT / "config" / "rbac" / "leader_election_role.yaml"
    control_role_path = ROOT / "config" / "rbac" / "control_role.yaml"
    priority_class_path = ROOT / "config" / "priorityclass" / "priorityclass.yaml"
    netpol_metrics_path = ROOT / "config" / "network-policy" / "allow-metrics-traffic.yaml"
    netpol_webhook_path = ROOT / "config" / "network-policy" / "allow-webhook-traffic.yaml"
    icon_path = ROOT / "config" / "assets" / "etcd-multicluster-member-operator-icon.png"
    crd_paths = sorted(
        (ROOT / "config" / "crd" / "bases").glob("etcd-multicluster.managed.openshift.io_*.yaml")
    )

    for p in (
        rbac_path,
        metrics_auth_path,
        leader_path,
        control_role_path,
        priority_class_path,
        netpol_metrics_path,
        netpol_webhook_path,
        icon_path,
    ):
        if not p.exists():
            sys.exit(f"missing required input {p}; run `make manifests` first")
    if len(crd_paths) != len(CRDS):
        sys.exit(f"expected {len(CRDS)} CRD in config/crd/bases, found {len(crd_paths)}")

    # ClusterPermissions: omit validatingwebhookconfigurations because OLM
    # manages the ValidatingWebhookConfiguration and its caBundle via
    # spec.webhookdefinitions when installed through OLM.
    cluster_rules = []
    for path in (rbac_path, metrics_auth_path):
        for doc in yq_json_docs(path):
            if doc.get("kind") != "ClusterRole":
                continue
            for rule in doc.get("rules") or []:
                groups = rule.get("apiGroups") or []
                resources = rule.get("resources") or []
                if groups == ["admissionregistration.k8s.io"] and resources == [
                    "validatingwebhookconfigurations"
                ]:
                    continue
                cluster_rules.append(rule)

    # Permissions (namespace-scoped): ONLY leader-election leases + events.
    # Deliberately omit webhook_cert_role.yaml (secrets) and legacy configmaps:
    # under Classic OLM AllNamespaces mode, CSV permissions are promoted to a
    # ClusterRole, so secret writes must never appear here.
    namespace_rules = []
    for doc in yq_json_docs(leader_path):
        if doc.get("kind") != "Role":
            continue
        for rule in doc.get("rules") or []:
            resources = rule.get("resources") or []
            if resources == ["configmaps"]:
                continue
            namespace_rules.append(rule)

    if not cluster_rules:
        sys.exit("expected ClusterRole rules in config/rbac/role.yaml")
    if not namespace_rules:
        sys.exit("expected Role rules in config/rbac/leader_election_role.yaml")

    icon_b64 = base64.b64encode(icon_path.read_bytes()).decode("ascii")

    if out.exists():
        shutil.rmtree(out)
    (out / "manifests").mkdir(parents=True)
    (out / "metadata").mkdir(parents=True)

    for crd in crd_paths:
        shutil.copy2(crd, out / "manifests" / crd.name)

    # Bundle the data-plane PriorityClass (cluster-scoped) and remote
    # control-plane ClusterRole alongside the operator.
    shutil.copy2(priority_class_path, out / "manifests" / "etcd-multicluster-member-priorityclass.yaml")
    shutil.copy2(control_role_path, out / "manifests" / "etcd-multicluster-control-clusterrole.yaml")

    # Bundle both metrics and webhook NetworkPolicies with namespace stripped
    # (OLM places them in the CSV's target namespace) and podSelector aligned
    # with the CSV Deployment. Without allow-webhook-traffic, bundling
    # allow-metrics-traffic switches the pod to default-deny ingress and blocks
    # port 9443 on ROSA HCP / OVN-Kubernetes.
    for pol_path, suffix in (
        (netpol_metrics_path, "allow-metrics-traffic"),
        (netpol_webhook_path, "allow-webhook-traffic"),
    ):
        pols = [d for d in yq_json_docs(pol_path) if d and d.get("kind") == "NetworkPolicy"]
        if len(pols) != 1:
            sys.exit(f"expected 1 NetworkPolicy in {pol_path}, found {len(pols)}")
        pol = pols[0]
        pol.setdefault("metadata", {}).pop("namespace", None)
        pol["metadata"]["name"] = f"{PKG}-{suffix}"
        pol["spec"]["podSelector"]["matchLabels"] = {
            "control-plane": "controller-manager",
            "app.kubernetes.io/name": "operator",
        }
        (out / "manifests" / f"{PKG}-{suffix}-networkpolicy.json").write_text(
            json.dumps(pol, indent=2) + "\n"
        )

    csv_name = f"{PKG}.v{version}"

    alm_examples = [
        {
            "apiVersion": "etcd-multicluster.managed.openshift.io/v1alpha1",
            "kind": "Member",
            "metadata": {"name": "quorum1-dp1-a", "namespace": "quorum1"},
            "spec": {
                "quorumName": "quorum1",
                "memberName": "quorum1-dp1-a",
                "image": "registry.redhat.io/openshift4/ose-etcd-rhel9@sha256:0000000000000000000000000000000000000000000000000000000000000000",
                "initialClusterToken": "quorum1",
                "tls": {
                    "caSecretName": "quorum1-ca",
                    "certSecretName": "quorum1-dp1-a-tls",
                },
            },
        }
    ]

    labels = {
        "control-plane": "controller-manager",
        "app.kubernetes.io/name": "operator",
    }

    csv_description = (
        "## About etcd-multicluster Member Operator\n\n"
        "The etcd-multicluster Member Operator runs on each data-plane OpenShift or "
        "Kubernetes cluster and turns each projected `Member` custom resource into a single "
        "mTLS etcd quorum member pod, Service, and persistent data volume. Data-plane "
        "clusters remain cloud-IAM-free and require no cert-manager installation.\n\n"
        "## Features and Usage\n\n"
        "- **Per-member lifecycle:** reconciles a `Member` CR into an etcd pod with "
        "bootstrap/re-advertise gating, NodePort client/peer Services (`externalTrafficPolicy: Local`), "
        "PVC or hostPath storage, and attested HyperShift-parity workload tuning.\n"
        "- **Admission validation:** enforces `Member` immutability and shape invariants "
        "fail-closed via an OLM-managed validating admission webhook.\n"
        "- **Data hygiene:** runs a leader-elected retained-claim sweep and clean finalizer "
        "teardown so retired member WAL directories never contaminate replacements.\n"
        "- **FIPS 140-3 baseline:** built on Red Hat Hardened Images with Go's certified "
        "FIPS 140-3 module enabled and verified at startup (`--require-fips=true`).\n\n"
        "## Prerequisites\n\n"
        "1. OpenShift 4.18+ (including ROSA HCP) or Kubernetes with OLM installed.\n"
        "2. Bind your remote management cluster's control identity to the bundled "
        "`ClusterRole/etcd-multicluster-control`.\n"
        f"3. See the [ROSA HCP Installation Guide]({UMBRELLA_URL}/blob/main/docs/INSTALL-ROSA.md) "
        "for end-to-end management and data-plane setup.\n"
    )

    csv = {
        "apiVersion": "operators.coreos.com/v1alpha1",
        "kind": "ClusterServiceVersion",
        "metadata": {
            "name": csv_name,
            "annotations": {
                "alm-examples": json.dumps(alm_examples),
                "capabilities": "Basic Install",
                "categories": "Database, OpenShift Optional",
                "containerImage": manager_img,
                "createdAt": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "description": "Data-plane operator reconciling multi-cluster etcd Member workloads on OpenShift and Kubernetes.",
                "operatorframework.io/suggested-namespace": OPERATOR_NAMESPACE,
                "operators.operatorframework.io/builder": "etcd-multicluster-member-operator-hack",
                "repository": REPO_URL,
                "support": "Red Hat",
            },
        },
        "spec": {
            "version": version,
            "displayName": "etcd Multicluster Member Operator",
            "description": csv_description,
            "icon": [
                {
                    "base64data": icon_b64,
                    "mediatype": "image/png",
                }
            ],
            "keywords": ["etcd", "multicluster", "quorum", "openshift", "rosa", "member"],
            "links": [
                {"name": "Repository", "url": REPO_URL},
                {"name": "Umbrella Project", "url": UMBRELLA_URL},
                {"name": "ROSA HCP Install Guide", "url": f"{UMBRELLA_URL}/blob/main/docs/INSTALL-ROSA.md"},
            ],
            "maintainers": [
                {"name": "Stephen Cuppett", "email": "scuppett@redhat.com"},
            ],
            "maturity": "alpha",
            "provider": {"name": "Red Hat", "url": UMBRELLA_URL},
            "installModes": [
                {"type": "OwnNamespace", "supported": True},
                {"type": "SingleNamespace", "supported": False},
                {"type": "MultiNamespace", "supported": False},
                {"type": "AllNamespaces", "supported": True},
            ],
            "webhookdefinitions": [
                {
                    "admissionReviewVersions": ["v1"],
                    "containerPort": 9443,
                    "deploymentName": SA_NAME,
                    "failurePolicy": "Fail",
                    "generateName": "vmember-v1alpha1.kb.io",
                    "objectSelector": {},
                    "rules": [
                        {
                            "apiGroups": ["etcd-multicluster.managed.openshift.io"],
                            "apiVersions": ["v1alpha1"],
                            "operations": ["CREATE", "UPDATE"],
                            "resources": ["members"],
                        }
                    ],
                    "sideEffects": "None",
                    "targetPort": 9443,
                    "type": "ValidatingAdmissionWebhook",
                    "webhookPath": "/validate-etcd-multicluster-managed-openshift-io-v1alpha1-member",
                }
            ],
            "install": {
                "strategy": "deployment",
                "spec": {
                    "permissions": [
                        {
                            "serviceAccountName": SA_NAME,
                            "rules": namespace_rules,
                        }
                    ],
                    "clusterPermissions": [
                        {
                            "serviceAccountName": SA_NAME,
                            "rules": cluster_rules,
                        }
                    ],
                    "deployments": [
                        {
                            "name": SA_NAME,
                            "spec": {
                                "replicas": 1,
                                "selector": {"matchLabels": labels},
                                "template": {
                                    "metadata": {
                                        "labels": labels,
                                        "annotations": {
                                            "openshift.io/required-scc": "restricted-v2",
                                        },
                                    },
                                    "spec": {
                                        "serviceAccountName": SA_NAME,
                                        "securityContext": {
                                            "runAsNonRoot": True,
                                            "seccompProfile": {"type": "RuntimeDefault"},
                                        },
                                        "containers": [
                                            {
                                                "name": "manager",
                                                "image": manager_img,
                                                "command": ["/manager"],
                                                "args": [
                                                    "--leader-elect",
                                                    "--metrics-bind-address=:8443",
                                                    "--health-probe-bind-address=:8081",
                                                    "--require-fips=true",
                                                    "--webhook-port=9443",
                                                    "--webhook-cert-path=/apiserver.local.config/certificates",
                                                    "--webhook-cert-name=apiserver.crt",
                                                    "--webhook-cert-key=apiserver.key",
                                                ],
                                                "ports": [
                                                    {"name": "health", "containerPort": 8081, "protocol": "TCP"},
                                                    {"name": "metrics", "containerPort": 8443, "protocol": "TCP"},
                                                    {"name": "webhook-server", "containerPort": 9443, "protocol": "TCP"},
                                                ],
                                                "livenessProbe": {
                                                    "httpGet": {"path": "/healthz", "port": 8081},
                                                    "initialDelaySeconds": 15,
                                                    "periodSeconds": 20,
                                                },
                                                "readinessProbe": {
                                                    "httpGet": {"path": "/readyz", "port": 8081},
                                                    "initialDelaySeconds": 5,
                                                    "periodSeconds": 10,
                                                },
                                                "resources": {
                                                    # Busy-cluster OOM posture (ADR-0047): requests only, no limit.
                                                    "requests": {"cpu": "100m", "memory": "256Mi"},
                                                },
                                                "securityContext": {
                                                    "allowPrivilegeEscalation": False,
                                                    "readOnlyRootFilesystem": True,
                                                    "capabilities": {"drop": ["ALL"]},
                                                },
                                            }
                                        ],
                                    },
                                },
                            },
                        }
                    ],
                },
            },
            "customresourcedefinitions": {
                "owned": [
                    {
                        "name": "members.etcd-multicluster.managed.openshift.io",
                        "version": "v1alpha1",
                        "kind": "Member",
                        "displayName": "etcd Member",
                        "description": "A single etcd quorum member reconciled on this data plane.",
                        "specDescriptors": [
                            {
                                "path": "quorumName",
                                "displayName": "Quorum Name",
                                "description": "Name of the owning multi-cluster etcd quorum.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "memberName",
                                "displayName": "Member Name",
                                "description": "Unique etcd member name within the quorum.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "image",
                                "displayName": "Operand Image",
                                "description": "Digest-pinned etcd operand container image.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "advertisement.address",
                                "displayName": "Advertised Address",
                                "description": "Adopted node IP address advertised to quorum peers and clients.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "zone",
                                "displayName": "Availability Zone",
                                "description": "Target availability zone when clusterZone placement is active.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "effectiveConfig.backendQuota",
                                "displayName": "Backend Quota",
                                "description": "Effective etcd backend quota for this member.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                        ],
                        "statusDescriptors": [
                            {
                                "path": "conditions",
                                "displayName": "Conditions",
                                "description": "Current lifecycle, bootstrap and attestation conditions.",
                                "x-descriptors": ["urn:alm:descriptor:io.kubernetes.conditions"],
                            },
                            {
                                "path": "serverVersion",
                                "displayName": "etcd Server Version",
                                "description": "Measured etcd binary version reported at pod start.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "nodeIP",
                                "displayName": "Observed Node IP",
                                "description": "Node IP currently hosting the scheduled member pod.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "clientNodePort",
                                "displayName": "Client NodePort",
                                "description": "Allocated NodePort serving mTLS client traffic.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:number"],
                            },
                            {
                                "path": "peerNodePort",
                                "displayName": "Peer NodePort",
                                "description": "Allocated NodePort serving mTLS peer raft traffic.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:number"],
                            },
                        ],
                    }
                ]
            },
            "relatedImages": [{"name": "manager", "image": manager_img}],
        },
    }
    if replaces:
        csv["spec"]["replaces"] = replaces

    (out / "manifests" / f"{PKG}.clusterserviceversion.yaml").write_text(json.dumps(csv, indent=2) + "\n")

    annotations = {
        "operators.operatorframework.io.bundle.mediatype.v1": "registry+v1",
        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
        "operators.operatorframework.io.bundle.metadata.v1": "metadata/",
        "operators.operatorframework.io.bundle.package.v1": PKG,
        "operators.operatorframework.io.bundle.channels.v1": CHANNELS,
        "operators.operatorframework.io.bundle.channel.default.v1": DEFAULT_CHANNEL,
        "com.redhat.openshift.versions": "v4.18",
    }
    (out / "metadata" / "annotations.yaml").write_text(json.dumps({"annotations": annotations}, indent=2) + "\n")

    arch_labels = {
        "operatorframework.io/arch.amd64": "supported",
        "operatorframework.io/arch.arm64": "supported",
        "operatorframework.io/os.linux": "supported",
    }
    oci_labels = {
        "org.opencontainers.image.source": REPO_URL,
        "org.opencontainers.image.title": f"{PKG}-bundle",
        "org.opencontainers.image.version": f"v{version}",
        "org.opencontainers.image.description": f"OLM registry+v1 bundle for {PKG}",
    }
    all_labels = {**annotations, **arch_labels, **oci_labels}
    containerfile = (
        "FROM scratch\n"
        + "".join(f'LABEL {k}="{v}"\n' for k, v in all_labels.items())
        + "COPY manifests /manifests\nCOPY metadata /metadata\n"
    )
    (out / "Containerfile").write_text(containerfile)
    print(f"Generated OLM bundle {csv_name} at {out} ({len(CRDS)} CRD)")


if __name__ == "__main__":
    main()
