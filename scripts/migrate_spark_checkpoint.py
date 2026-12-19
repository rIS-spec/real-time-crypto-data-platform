"""Run once from the Windows checkout after building the upgraded Spark image."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = "spark_consumer"
PARENT = "/tmp/spark_checkpoints"
# Run inside a disposable Spark container. Copy hidden CRC files too.
COPY = """
from pathlib import Path
import hashlib
import shutil
import sys

def files(folder):
    return {p.relative_to(folder): hashlib.sha256(p.read_bytes()).digest()
            for p in folder.rglob('*') if p.is_file()}

source, parent = map(Path, sys.argv[1:])
target = parent / 'crypto'
expected = files(source)
if not all(Path(f) in expected for f in ['metadata', '.metadata.crc']):
    raise SystemExit('Backup metadata missing')
if not all(any(p.parts[0] == d and p.name.isdigit() for p in expected)
           for d in ['commits', 'offsets', 'sources']):
    raise SystemExit('Incomplete checkpoint structure')
if not target.exists():
    temp = parent / '.crypto-copy'
    shutil.copytree(source, temp, copy_function=shutil.copyfile)
    if files(temp) != expected:
        raise SystemExit('Checkpoint verification failed')
    temp.rename(target)
if files(target) != expected:
    raise SystemExit('Different checkpoint already exists. No overwrite.')
print('Verified', len(expected), 'files in the volume. Query ID:', (target / 'metadata').read_text())
"""


def docker(*args, capture=False):
    return subprocess.run(["docker", *args], cwd=ROOT, check=True,
                          stdout=subprocess.PIPE if capture else None, text=True).stdout


def main():
    info = json.loads(docker("inspect", CONTAINER, capture=True))[0]
    project = info["Config"]["Labels"]["com.docker.compose.project"]
    cid = docker("compose", "ps", "--all", "--quiet", "spark", capture=True).strip()
    if not cid or not info["Id"].startswith(cid):
        sys.exit("Spark container does not match this Compose project.")
    if any(m["Destination"] in ("/tmp", PARENT, PARENT + "/crypto") for m in info["Mounts"]):
        sys.exit("Checkpoint already mounted. This migration is only for the old container.")
    if info["State"]["Running"]:
        docker("compose", "stop", "-t", "60", "spark")
    if docker("inspect", "--format={{.State.Status}}", CONTAINER, capture=True).strip() != "exited":
        sys.exit("Spark must be stopped before copying.")
    base = Path(tempfile.mkdtemp(prefix="crypto-spark-backup-", dir=ROOT.parent))
    backup = base / "crypto"
    print("Keeping backup outside Git at", base, flush=True)
    docker("cp", CONTAINER + ":" + PARENT + "/crypto", str(base))
    meta = json.loads((backup / "metadata").read_bytes())
    print("Original query ID:", meta["id"], flush=True)
    docker("compose", "-p", project, "run", "--rm", "--no-deps", "-T", "-v",
           str(backup) + ":/checkpoint-backup:ro", "--entrypoint", "python3",
           "spark", "-c", COPY, "/checkpoint-backup", PARENT)
    print("Checkpoint verified. Original container is stopped. Ready for Spark replacement.")


if __name__ == "__main__":
    main()
