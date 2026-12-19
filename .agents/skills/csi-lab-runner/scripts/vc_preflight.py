#!/usr/bin/env python3
"""Check one authorized VC appliance root login. Never pass a literal password."""

import argparse
import ipaddress
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile


def read_root_password(args):
    if args.root_password_env is not None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", args.root_password_env):
            raise ValueError("Expected a variable name.")
        value = os.environ.get(args.root_password_env, "")
    else:
        path = Path(args.root_password_file).expanduser()
        if any((folder / ".git").exists() for folder in path.resolve().parents):
            raise ValueError("Keep the file outside the checkout.")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as source:
            info = os.fstat(source.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077):
                raise ValueError("Expected an owner-only regular file.")
            value = source.read(4097)
            if len(value) > 4096:
                raise ValueError("Root password file is too large.")
            value = value.decode("utf-8").removesuffix("\n").removesuffix("\r")
    if not value or any(c in value for c in "\r\n\0"):
        raise ValueError("Expected one nonempty line.")
    return value


def check(address, root_password):
    # OpenSSH calls this private shim only for the password prompt. The shim
    # contains no credential, and ssh receives neither shell input nor a TTY.
    with tempfile.TemporaryDirectory(prefix="csi-vc-") as temp:
        askpass = Path(temp) / "askpass"
        askpass.write_text("#!/bin/sh\nprintf '%s\\n' \"$CSI_LOGIN_INPUT\"\n", encoding="ascii")
        askpass.chmod(0o700)
        env = {
            "PATH": os.defpath, "LC_ALL": "C", "DISPLAY": ":0",
            "SSH_ASKPASS": str(askpass), "SSH_ASKPASS_REQUIRE": "force",
            "CSI_LOGIN_INPUT": root_password,
        }
        result = subprocess.run(
            ["/usr/bin/ssh", "-F", "/dev/null", "-T",
             "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
             "-o", "PreferredAuthentications=password", "-o", "NumberOfPasswordPrompts=1",
             "-o", "ConnectTimeout=10", "root@" + address, "help"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE, env=env, timeout=20, check=False,
        )
    if result.returncode == 0:
        return "VC login and read-only help command succeeded. Cluster access still needs verification."
    if b"Host key verification failed" in result.stderr:
        raise SystemExit("Verify appliance identity and the trusted host key before reconnecting.")
    if b"Permission denied" in result.stderr:
        raise SystemExit("VC login denied. Confirm the supplied reference and authorized access.")
    raise SystemExit("VC login or appliance help failed. Check reachability and the supported shell.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--vc", type=ipaddress.ip_address, required=True)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--root-password-file", metavar="PATH",
                       help="Owner-only file containing the VC root password.")
    group.add_argument("--root_password", "--root-password-env", dest="root_password_env",
                       metavar="NAME", help="Name of the environment variable holding the VC root password.")
    args = parser.parse_args()
    try:
        root_password = read_root_password(args)
    except (OSError, ValueError, RuntimeError):
        parser.exit(2, "Check the named variable or private single-line file outside the checkout.\n")
    try:
        print(check(str(args.vc), root_password))
    except (OSError, subprocess.TimeoutExpired):
        parser.exit(1, "Could not complete the VC check. Verify OpenSSH and lab connectivity.\n")


if __name__ == "__main__":
    main()
