"""Fail if a socket-protocol crate or the sync engine reaches the HTTP stack.

bifrost-smtp and bifrost-imap speak SMTP, LMTP, IMAP and ManageSieve over
their own sockets. The account plumbing they share with the HTTP clients
(credentials, token sources, bandwidth budgets, the transport error) lives in
bifrost-net-core so they need not compile reqwest, hyper or h2. imap's default
`dav` feature composes CardDAV and CalDAV, which are HTTP, so imap is checked
with default features off. bifrost-sync uses net-core for bandwidth controls.

Each shape is resolved on its own (`cargo tree -p`), over normal edges only,
so neither a sibling member nor a dev-dependency can enable a feature that
pulls the stack in. A positive control (imap with `dav`) proves the check can
see the stack at all, so an empty answer is never vacuous.

Prints "http-free ok" on success; anything else is a failure.
"""

import subprocess
import sys

FORBIDDEN = {"reqwest", "hyper", "hyper-util", "h2"}

# (label, cargo tree args, must the stack be present?)
SHAPES = [
    ("bifrost-smtp, all features", ["-p", "bifrost-smtp", "--all-features"], False),
    ("bifrost-imap, no default features", ["-p", "bifrost-imap", "--no-default-features"], False),
    ("bifrost-sync, all features", ["-p", "bifrost-sync", "--all-features"], False),
    ("bifrost-imap with dav (control)", ["-p", "bifrost-imap"], True),
]


def reachable(args):
    out = subprocess.run(
        ["cargo", "tree", "-e", "normal", "--target", "all", "--prefix", "none", "-f", "{p}", *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return {line.split()[0] for line in out.splitlines() if line.strip()}


def main():
    failed = False
    for label, args, expected in SHAPES:
        found = sorted(reachable(args) & FORBIDDEN)
        if expected and not found:
            print(f"{label}: control found none of {sorted(FORBIDDEN)}; the check is blind")
            failed = True
        elif not expected and found:
            print(f"{label}: reaches {found}")
            failed = True
    if failed:
        return 1
    print("http-free ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
