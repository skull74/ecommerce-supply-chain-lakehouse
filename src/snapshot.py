import hashlib
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

PIPELINE_VERSION = "1"


def inventory(raw, required, optional):
    sources = {name: raw / filename for name, filename in required.items()}
    missing = [path.name for path in sources.values() if not path.is_file()]
    if missing:
        raise FileNotFoundError("Missing Olist CSV files: " + ", ".join(missing))
    for name, filename in optional.items():
        path = raw / filename
        if path.is_file():
            sources[name] = path
    return sources


def fingerprints(sources):
    return {
        name: {"filename": path.name, "sha256": file_sha256(path)}
        for name, path in sorted(sources.items())
    }


def file_sha256(path):
    with path.open("rb") as source:
        digest = hashlib.sha256()
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
        return digest.hexdigest()


def snapshot_id(source_metadata):
    content = json.dumps(
        {"pipeline_version": PIPELINE_VERSION, "sources": source_metadata}, sort_keys=True
    ).encode("utf-8")
    return hashlib.sha256(content).hexdigest()[:24]


def publish(stage, destination):
    try:
        stage.rename(destination)
    except OSError:
        # Another process may have published an identical batch while this run was building it.
        if not (destination / "manifest.json").is_file():
            raise


def write_latest(output, batch_id):
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=output, delete=False) as handle:
        temporary = Path(handle.name)
        json.dump({"snapshot_id": batch_id, "path": f"snapshots/{batch_id}"}, handle)
        handle.write("\n")
    try:
        os.replace(temporary, output / "latest.json")
    finally:
        temporary.unlink(missing_ok=True)
