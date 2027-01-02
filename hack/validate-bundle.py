#!/usr/bin/env python3
"""Validate generated registry+v1 OLM bundle for etcd-multicluster-member-operator.

Usage:
  python3 hack/validate-bundle.py [BUNDLE_DIR]
"""
import json
import pathlib
import sys

PKG = "etcd-multicluster-member-operator"
SA_NAME = "etcd-multicluster-member-operator-controller-manager"
EXPECTED_CRDS = {
    "members.etcd-multicluster.managed.openshift.io": "Member",
}
MAX_ICON_BYTES = 10 * 1024


def main():
    bundle_dir = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path("dist/bundle")
    csv_path = bundle_dir / "manifests" / f"{PKG}.clusterserviceversion.yaml"
    ann_path = bundle_dir / "metadata" / "annotations.yaml"
    cf_path = bundle_dir / "Containerfile"

    for p in (csv_path, ann_path, cf_path):
        if not p.exists():
            sys.exit(f"missing bundle artifact: {p}")

    csv = json.loads(csv_path.read_text())
    ann = json.loads(ann_path.read_text())["annotations"]
    cf = cf_path.read_text()

    errors = []

    csv_ann = csv["metadata"].get("annotations") or {}
    for key in (
        "alm-examples",
        "capabilities",
        "categories",
        "containerImage",
        "createdAt",
        "description",
        "operatorframework.io/suggested-namespace",
        "repository",
        "support",
    ):
        if not csv_ann.get(key):
            errors.append(f"CSV missing annotation {key}")

    desc = csv["spec"].get("description") or ""
    for heading in ("## About", "## Features and Usage", "## Prerequisites"):
        if heading not in desc:
            errors.append(f"CSV spec.description missing required section {heading!r}")

    provider = (csv["spec"].get("provider") or {}).get("name") or ""
    if provider != "Red Hat":
        errors.append(f"CSV spec.provider.name is {provider!r}, want 'Red Hat'")
    if csv_ann.get("support") != "Red Hat":
        errors.append(f"CSV support annotation is {csv_ann.get('support')!r}, want 'Red Hat'")

    icons = csv["spec"].get("icon") or []
    if not icons:
        errors.append("CSV missing spec.icon")
    for icon in icons:
        if icon.get("mediatype") != "image/png":
            errors.append(f"CSV icon mediatype is {icon.get('mediatype')!r}, want image/png")
        size = len(icon.get("base64data") or "") * 3 // 4
        if size == 0:
            errors.append("CSV icon has no data")
        if size > MAX_ICON_BYTES:
            errors.append(f"CSV icon is {size} bytes, over the {MAX_ICON_BYTES} byte OperatorHub limit")

    manifests_dir = bundle_dir / "manifests"
    shipped = sorted(p.name for p in manifests_dir.glob("etcd-multicluster.managed.openshift.io_*.yaml"))
    if len(shipped) != len(EXPECTED_CRDS):
        errors.append(f"bundle ships {len(shipped)} CRDs, want {len(EXPECTED_CRDS)}: {shipped}")
    owned = (csv["spec"].get("customresourcedefinitions") or {}).get("owned") or []
    got = {c.get("name"): c.get("kind") for c in owned}
    if got != EXPECTED_CRDS:
        errors.append(f"CSV owned CRDs are {got}, want {EXPECTED_CRDS}")
    for crd in owned:
        if not crd.get("specDescriptors") or not crd.get("statusDescriptors"):
            errors.append(f"CSV owned CRD {crd.get('name')} missing specDescriptors or statusDescriptors")

    # Extra bundled manifests: PriorityClass, control ClusterRole, metrics + webhook NetworkPolicies
    for fname in (
        "etcd-multicluster-member-priorityclass.yaml",
        "etcd-multicluster-control-clusterrole.yaml",
        f"{PKG}-allow-metrics-traffic-networkpolicy.json",
        f"{PKG}-allow-webhook-traffic-networkpolicy.json",
    ):
        if not (manifests_dir / fname).exists():
            errors.append(f"bundle missing required manifest {fname}")

    # Webhook definitions must be declared via OLM webhookdefinitions
    whs = csv["spec"].get("webhookdefinitions") or []
    if len(whs) != 1 or whs[0].get("deploymentName") != SA_NAME:
        errors.append(f"CSV webhookdefinitions invalid: {whs}")

    # Digest-pinned images
    if "@sha256:" not in csv_ann.get("containerImage", ""):
        errors.append(f"containerImage is not digest-pinned: {csv_ann.get('containerImage')}")
    related = csv["spec"].get("relatedImages") or []
    if not related:
        errors.append("CSV spec.relatedImages is empty")
    for img in related:
        if "@sha256:" not in img.get("image", ""):
            errors.append(f"relatedImage {img.get('name')} is not digest-pinned: {img.get('image')}")

    # Security invariants: zero wildcards, bind/escalate, or secrets in CSV permissions
    install_spec = csv["spec"]["install"]["spec"]
    for scope_key in ("permissions", "clusterPermissions"):
        for perm in install_spec.get(scope_key) or []:
            for rule in perm.get("rules") or []:
                for field in ("apiGroups", "resources", "verbs"):
                    vals = rule.get(field) or []
                    if "*" in vals:
                        errors.append(f"CSV {scope_key} contains wildcard in {field}: {rule}")
                for bad_verb in ("bind", "escalate"):
                    if bad_verb in (rule.get("verbs") or []):
                        errors.append(f"CSV {scope_key} contains forbidden verb {bad_verb}: {rule}")
                if scope_key == "permissions" and "secrets" in (rule.get("resources") or []):
                    errors.append(f"CSV permissions must not grant secrets (promoted under AllNamespaces): {rule}")

    # Deployment checks: exact name, OLM cert path, FIPS, restricted-v2, no memory limit
    deployments = install_spec.get("deployments") or []
    if len(deployments) != 1:
        errors.append(f"CSV has {len(deployments)} deployments, want 1")
    else:
        dep = deployments[0]
        if dep.get("name") != SA_NAME:
            errors.append(f"CSV deployment name is {dep.get('name')!r}, want {SA_NAME!r}")
        tmpl = dep["spec"]["template"]
        scc = ((tmpl.get("metadata") or {}).get("annotations") or {}).get("openshift.io/required-scc")
        if scc != "restricted-v2":
            errors.append(f"CSV pod missing openshift.io/required-scc=restricted-v2 (got {scc!r})")
        if "runAsUser" in ((tmpl.get("spec") or {}).get("securityContext") or {}):
            errors.append("CSV pod securityContext must not pin runAsUser (breaks restricted-v2)")
        container = tmpl["spec"]["containers"][0]
        args = container.get("args") or []
        for req_arg in (
            "--require-fips=true",
            "--webhook-cert-path=/apiserver.local.config/certificates",
            "--webhook-cert-name=apiserver.crt",
            "--webhook-cert-key=apiserver.key",
        ):
            if req_arg not in args:
                errors.append(f"CSV manager args missing {req_arg}")
        if (container.get("resources") or {}).get("limits"):
            errors.append("CSV manager must not set memory/cpu limits (ADR-0047 busy-cluster OOM posture)")

    # Bundle annotations & arch/OS labels
    if not ann.get("com.redhat.openshift.versions"):
        errors.append("metadata/annotations.yaml missing com.redhat.openshift.versions")
    for lbl in (
        'com.redhat.openshift.versions="',
        'operatorframework.io/arch.amd64="supported"',
        'operatorframework.io/arch.arm64="supported"',
        'operatorframework.io/os.linux="supported"',
    ):
        if lbl not in cf:
            errors.append(f"Bundle Containerfile missing required label {lbl}")

    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)

    print(f"Bundle validation PASSED ({csv['metadata']['name']}, {len(related)} digest-pinned relatedImages)")


if __name__ == "__main__":
    main()
