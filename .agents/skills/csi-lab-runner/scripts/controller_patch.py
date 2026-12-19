#!/usr/bin/env python3
"""Render a strategic merge patch from one fresh Deployment. Makes no API calls."""

import argparse
import json
import sys


HOST = "kubernetes.io/hostname"


def build(obj, *, uid, container, from_image, to_image, pin=None, unpin=None):
    meta, spec = obj["metadata"], obj["spec"]
    template = spec["template"]["spec"]
    if (obj.get("kind") != "Deployment" or obj.get("apiVersion") != "apps/v1"
            or not uid or meta["uid"] != uid or not meta["resourceVersion"]
            or meta.get("deletionTimestamp")):
        raise ValueError("Deployment identity changed or unavailable")
    matches = [c for c in template["containers"] if c["name"] == container]
    if not from_image or len(matches) != 1 or matches[0]["image"] != from_image:
        raise ValueError("Unexpected starting image or container")
    if not to_image or any(char.isspace() for char in to_image):
        raise ValueError("Invalid target image")
    changes = {"containers": [{"name": container, "image": to_image}]}
    if pin is not None or unpin is not None:
        if spec.get("replicas", 1) != 1:
            raise ValueError("Placement changes require one replica")
        selector = template.get("nodeSelector") or {}
        if pin and unpin is None and HOST not in selector:
            changes["nodeSelector"] = {HOST: pin}
        elif unpin and pin is None and selector.get(HOST) == unpin:
            changes["nodeSelector"] = {HOST: None}
        else:
            raise ValueError("Unexpected hostname selector")
    return {
        "metadata": {"uid": uid, "resourceVersion": meta["resourceVersion"]},
        "spec": {"template": {"spec": changes}},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("uid", "container", "from-image", "to-image"):
        parser.add_argument("--" + name, required=True)
    host = parser.add_mutually_exclusive_group()
    host.add_argument("--pin", metavar="HOSTNAME_LABEL")
    host.add_argument("--unpin", metavar="RUN_ADDED_HOSTNAME_LABEL")
    args = parser.parse_args()
    try:
        patch = build(json.load(sys.stdin), **vars(args))
    except (KeyError, ValueError, TypeError, AttributeError, RecursionError):
        parser.exit(1, "No patch. Recheck Deployment UID, image, replica count and hostname selector.\n")
    print(json.dumps(patch))


if __name__ == "__main__":
    main()
