"""Render synthetic frames only. Production ownership and device output are unavailable."""

from __future__ import annotations

import argparse
import socket
import sys
from pathlib import Path

from . import ClientError, Preview
from .client import run


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--fd", type=int, required=True, help="connected Unix stream descriptor")
    parser.add_argument("--preview", type=Path, required=True, help="private synthetic BGRA file")
    parser.add_argument("--events-fd", type=int, help="optional synthetic ARM32 input pipe")
    parser.add_argument("--touch-mode", choices=("mt", "abs"), default="mt")
    args = parser.parse_args()
    try:
        preview = Preview(args.preview)
        with socket.socket(fileno=args.fd) as channel:
            run(channel, preview, events_fd=args.events_fd, touch_mode=args.touch_mode)
    except (ClientError, OSError, ValueError) as error:
        print(str(error) if isinstance(error, ClientError) else "preview_failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
