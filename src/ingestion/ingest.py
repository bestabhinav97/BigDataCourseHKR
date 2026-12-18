"""Ingest the original UC San Diego Amazon archives into Docker Compose HDFS.

Run with the namenode and datanode services up:
    python3 src/ingestion/ingest.py
"""

import json
from pathlib import Path, PurePosixPath
import subprocess
from tempfile import TemporaryDirectory
from typing import BinaryIO
from uuid import uuid4


PROJECT_ROOT = Path(__file__).resolve().parents[2]
MANIFEST = PROJECT_ROOT / "config" / "amazon_sources.json"
LOCAL_RAW = PROJECT_ROOT / "data" / "amazon" / "raw"
HDFS_RAW = "/data/amazon/raw"
HDFS_STAGING = "/data/amazon/.ingestion"


def hdfs(
    *args: str,
    stdin: BinaryIO | None = None,
    capture: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", *args],
        cwd=PROJECT_ROOT,
        stdin=stdin,
        stdout=subprocess.PIPE if capture else None,
        text=True,
        check=check,
    )


def require_size(path: Path | str, actual: int, expected: int) -> None:
    if actual != expected:
        raise RuntimeError(f"{path} has {actual:,} bytes. Expected {expected:,} bytes.")


def get_local_archive(url: str, archive: Path, expected_size: int) -> None:
    if archive.exists():
        require_size(archive, archive.stat().st_size, expected_size)
        print(f"Reusing {archive.name} from local storage", flush=True)
        return

    print(f"Downloading {archive.name}", flush=True)
    with TemporaryDirectory(prefix=".download-", dir=LOCAL_RAW) as staging:
        partial = Path(staging) / archive.name
        subprocess.run(
            [
                "curl", "--fail", "--location", "--retry", "3",
                "--connect-timeout", "20", "--speed-limit", "1024",
                "--speed-time", "90", "--output", str(partial), url,
            ],
            check=True,
        )
        require_size(partial, partial.stat().st_size, expected_size)
        partial.replace(archive)


def existing_hdfs_entries() -> dict[str, int | None]:
    listing = hdfs("-ls", HDFS_RAW, capture=True).stdout
    entries = {}
    for line in listing.splitlines():
        fields = line.split(maxsplit=7)
        if len(fields) == 8:
            filename = PurePosixPath(fields[7]).name
            entries[filename] = int(fields[4]) if fields[0].startswith("-") else None
    return entries


def upload_archive(archive: Path, expected_size: int) -> None:
    staging_path = f"{HDFS_STAGING}/{uuid4().hex}-{archive.name}"
    final_path = f"{HDFS_RAW}/{archive.name}"
    print(f"Uploading {archive.name} to HDFS", flush=True)
    try:
        with archive.open("rb") as stream:
            hdfs("-put", "-d", "-", staging_path, stdin=stream)
        staged_size = int(hdfs("-stat", "%b", staging_path, capture=True).stdout.strip())
        require_size(staging_path, staged_size, expected_size)
        hdfs("-mv", staging_path, final_path)
    except BaseException:
        hdfs("-rm", "-f", staging_path, check=False)
        raise


def main() -> None:
    sources = json.loads(MANIFEST.read_text(encoding="utf-8"))
    LOCAL_RAW.mkdir(parents=True, exist_ok=True)
    hdfs("-mkdir", "-p", HDFS_RAW, HDFS_STAGING)
    existing = existing_hdfs_entries()
    total_bytes = 0

    for source in sources:
        filename = source["filename"]
        expected_size = source["size_bytes"]
        if filename in existing:
            size = existing[filename]
            if size is None:
                raise RuntimeError(f"{HDFS_RAW}/{filename} already exists as a non-file entry.")
            require_size(f"{HDFS_RAW}/{filename}", size, expected_size)
            print(f"Already in HDFS: {filename}", flush=True)
        else:
            archive = LOCAL_RAW / filename
            get_local_archive(source["url"], archive, expected_size)
            upload_archive(archive, expected_size)
            print(f"Verified in HDFS: {filename} ({expected_size:,} bytes)", flush=True)
        total_bytes += expected_size

    print(f"{len(sources)} archives in HDFS at {HDFS_RAW} ({total_bytes:,} bytes).")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Ingestion failed: {error}") from None
