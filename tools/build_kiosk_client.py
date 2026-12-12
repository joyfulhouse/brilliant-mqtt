"""Build a deterministic candidate inventory, never an activation grant."""

import argparse
import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path
from typing import Any

NAME = "brilliant-ha-kiosk-client-0.1.0"
LAUNCHER = b"""#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec /data/switch-embedded/env/bin/python3 -E -s -m brilliant_kiosk_client "$@"
"""


def bundle(client: Path) -> tuple[bytes, dict[str, Any]]:
    sources = sorted(client.glob("*.py"))
    names = {source.name for source in sources}
    if client.is_symlink() or not {"__init__.py", "__main__.py"} <= names:
        raise ValueError("missing client")
    members = [("bin/ha-kiosk-client", LAUNCHER, 0o755)]
    for source in sources:
        if source.is_symlink() or not source.is_file() or not source.stem.isidentifier():
            raise ValueError("invalid client source")
        members.append(("brilliant_kiosk_client/" + source.name, source.read_bytes(), 0o644))
    stream = io.BytesIO()
    inventory = []
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        for name, data, mode in members:
            item = tarfile.TarInfo(name)
            item.size = len(data)
            item.mode = mode
            archive.addfile(item, io.BytesIO(data))
            inventory.append(
                dict(
                    path=name,
                    size_bytes=len(data),
                    sha256=hashlib.sha256(data).hexdigest(),
                    mode=mode,
                )
            )
    compressed = io.BytesIO()
    with gzip.GzipFile(fileobj=compressed, mode="wb", mtime=0, compresslevel=9) as output:
        output.write(stream.getvalue())
    payload = compressed.getvalue()
    return payload, dict(
        sha256=hashlib.sha256(payload).hexdigest(), size_bytes=len(payload), files=inventory
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    payload, inventory = bundle(Path(__file__).resolve().parents[1] / "src/brilliant_kiosk_client")
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / f"{NAME}.tar.gz").write_bytes(payload)
    (args.output / f"{NAME}.json").write_text(
        json.dumps(inventory, sort_keys=True, indent=2) + "\n"
    )


if __name__ == "__main__":
    main()
