#!/usr/bin/env python3
"""Reduce a single Kubernetes JSON object to shareable, typed measurements."""

import argparse
import json
import re
import sys


def count(value):
    return value if type(value) is int and value >= 0 else None


def choice(value, allowed):
    return value if value in allowed.split() else None


def measurements(obj, expected_vac=None):
    kind = obj["kind"]
    if expected_vac is not None and (kind != "PersistentVolumeClaim" or not expected_vac):
        raise ValueError("Expected a PVC and a nonempty target")
    status = obj.get("status", {})
    spec = obj.get("spec", {})
    if kind == "Deployment":
        return {
            "desired": count(spec.get("replicas", 1)),
            "updated": count(status.get("updatedReplicas")),
            "available": count(status.get("availableReplicas")),
            "ready": count(status.get("readyReplicas")),
        }
    if kind == "Pod":
        containers = []
        for item in status.get("containerStatuses", []):
            digest = re.search(r"(?:^|[@/])(sha256:[0-9a-f]{64})$", item.get("imageID", ""))
            containers.append({
                "component": choice(item.get("name"), "vsphere-syncer vsphere-csi-controller "
                                    "vsphere-csi-node csi-resizer csi-provisioner csi-attacher "
                                    "csi-snapshotter node-driver-registrar liveness-probe"),
                "digest": digest.group(1) if digest else None,
                "ready": item.get("ready") is True,
                "restarts": count(item.get("restartCount")),
            })
        return {"containers": containers}
    if kind == "PersistentVolumeClaim":
        requested = spec.get("volumeAttributesClassName")
        current = status.get("currentVolumeAttributesClassName")
        size = status.get("capacity", {}).get("storage", "")
        result = {
            "phase": choice(status.get("phase"), "Pending Bound Lost"),
            "capacity": size if re.fullmatch(r"\d+(?:\.\d+)?(?:[KMGTPE]i?)?", size) else None,
            "vacConverged": bool(current and requested == current),
            "modifyStatusPresent": status.get("modifyVolumeStatus") is not None,
        }
        if expected_vac is not None:
            result["vacMatchesTarget"] = requested == current == expected_vac
        return result
    if kind == "CnsVolumePolicySync":
        summary = status.get("summary", {})
        result = {key: count(summary.get(key)) for key in (
            "scanned", "inSync", "planned", "inProgress", "succeeded",
            "failed", "skipped", "unresolved", "unmatched"
        )}
        result["phase"] = choice(status.get("phase"), "Pending Scanning Modifying Completed Failed")
        return result
    if kind == "CnsVolumePolicySyncItem":
        return {"state": choice(status.get("state"),
                                "Planned AwaitingGuest InProgress Succeeded Failed Skipped Unresolved")}
    raise ValueError("Unsupported resource")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--expected-vac", help="Compare PVC spec and status with this target")
    args = parser.parse_args()
    try:
        print(json.dumps(measurements(json.load(sys.stdin), args.expected_vac), sort_keys=True))
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        sys.exit("Expected one supported Kubernetes JSON object. No evidence emitted.")
