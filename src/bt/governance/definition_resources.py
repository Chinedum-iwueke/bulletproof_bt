"""Resource bounds for complete scientific artifacts, not prose truncation rules."""
import json
from bt.governance.data_requirements import RequirementsError

ARTIFACT_BYTES = 3 * 1048576


def require_definition_resources(value):
    try:
        size = len(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                              allow_nan=True).encode())
    except (ValueError, TypeError) as exc:
        raise RequirementsError("Method definitions must be JSON serializable") from exc
    if size > ARTIFACT_BYTES:
        raise RequirementsError('method_resource_budget_exceeded: partition or retrieve complete definitions; never truncate')
