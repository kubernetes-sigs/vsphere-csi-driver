#!/usr/bin/env python3
"""Render a guarded JSON Patch for one WCP capability or CSI flag. No network access."""

import argparse
import json
import sys


def build(obj, *, uid, key, before, after, namespace=None, configmap=None):
    meta = obj["metadata"]
    version = meta["resourceVersion"]
    if (not uid or meta["uid"] != uid or meta.get("deletionTimestamp")
            or not isinstance(version, str) or not version or not key
            or before not in ("true", "false") or after not in ("true", "false")
            or before == after):
        raise ValueError("Invalid transition or stale identity")

    def test(path, value):
        return {"op": "test", "path": path, "value": value}

    patch = [test("/metadata/uid", uid), test("/metadata/resourceVersion", version)]
    if configmap is None and namespace is None:
        if (obj["kind"] != "Capabilities" or meta["name"] != "supervisor-capabilities"
                or meta.get("namespace") or obj["apiVersion"].split("/")[0] != "iaas.vmware.com"):
            raise ValueError("Expected Supervisor capabilities")
        entries = obj["spec"]["supervisor"]
        index, = (n for n, entry in enumerate(entries) if entry["name"] == key)
        base = "/spec/supervisor/" + str(index)
        patch.append(test(base + "/name", key))
        path = base + "/enabled"
        old, new = before == "true", after == "true"
        if entries[index]["enabled"] is not old:
            raise ValueError("Unexpected capability state")
    else:
        if (not namespace or not configmap or obj["kind"] != "ConfigMap"
                or obj["apiVersion"] != "v1" or meta["name"] != configmap
                or meta["namespace"] != namespace or obj.get("immutable")
                or obj["data"][key] != before):
            raise ValueError("Unexpected ConfigMap or flag state")
        path = "/data/" + key.replace("~", "~0").replace("/", "~1")
        old, new = before, after

    return patch + [test(path, old), {"op": "replace", "path": path, "value": new}]


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--uid", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--before", required=True, choices=("true", "false"))
    parser.add_argument("--after", required=True, choices=("true", "false"))
    parser.add_argument("--namespace", help="Required with --configmap")
    parser.add_argument("--configmap", help="Exact CSI ConfigMap name for a string flag")
    args = parser.parse_args()
    try:
        patch = build(json.load(sys.stdin), **vars(args))
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
        parser.exit(1, "No patch. Recheck object identity, unique key, schema and prior value.\n")
    print(json.dumps(patch))


if __name__ == "__main__":
    main()
