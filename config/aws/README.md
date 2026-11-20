# AWS artifacts owned by the member operator

The member operator and the member pods it manages need **zero IAM
permissions** (#45, note 25321100):

- The operator's ServiceAccount carries no IRSA role annotation and is not
  wired to EKS pod identity.
- Member pods get no web-identity or role environment variables and no
  projected service-account token minted for AWS STS. Everything an etcd
  member does stays inside the cluster network.
- The planes run on the account's EKS Auto Mode node role; this repository
  adds nothing to it.

The single AWS artifact this repository owns is the EKS **access entry**
that admits the control operator to a data plane (#18, ADR-0035):

- `access-entry.json.tpl` is the `--cli-input-json` document for
  `aws eks create-access-entry`.
- The principal is the **data-plane administration role** defined in the
  control-operator repository (`control-operator/config/aws/iam/`), whose
  permissions are exactly the AWS calls the control operator's own code
  makes. The control operator assumes it and is admitted here; the member
  operator never does.
- Entry type `STANDARD` maps the principal to username
  `etcd-multicluster-control` and group `etcd-multicluster-control`. The
  group is what `config/rbac/control_role_binding.yaml` binds to the
  ClusterRole in `config/rbac/control_role.yaml` — that ClusterRole is the
  entire in-cluster surface the control operator gets on a plane.

## Placeholders

| Placeholder | Meaning |
|---|---|
| `${CLUSTER_NAME}` | The data-plane EKS cluster the entry admits the principal to |
| `${DATAPLANE_ADMIN_ROLE_ARN}` | ARN of the control operator's data-plane administration role |

The superproject's `scripts/aws/iam-render.sh` renders the template from
the site binding (no policy JSON is inlined anywhere), and the rendered
document is applied with `aws eks create-access-entry --cli-input-json`.

## Contract enforcement

`test/contract` (run by `make test`) asserts that the access entry's
username and group equal the Group subject of
`config/rbac/control_role_binding.yaml`, and that no file under `config/`
grants IAM to the operator or member pods in any of the shapes listed
above.
