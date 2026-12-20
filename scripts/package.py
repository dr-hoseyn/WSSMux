"""Package an already built musl executable and its corresponding Git sources."""
import argparse
import gzip
import hashlib
import io
from pathlib import Path
import struct
import subprocess
import tarfile
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
MACHINES = {"x86_64": 62, "aarch64": 183}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def validate(binary, arch):
    if len(binary) < 64 or binary[:7] != b"\x7fELF\x02\x01\x01":
        raise ValueError("expected a 64-bit little-endian ELF executable")
    kind, machine = struct.unpack_from("<HH", binary, 16)
    if kind not in (2, 3) or machine != MACHINES[arch]:
        raise ValueError(f"expected a Linux {arch} executable")
    entry, offset, sections = struct.unpack_from("<QQQ", binary, 24)
    size, width, count, sh_size, sh_count = struct.unpack_from("<5H", binary, 52)
    if size != 64 or width != 56 or not count or offset < size or offset + width * count > len(binary):
        raise ValueError("invalid ELF program header table")
    if sections or sh_count:
        if not sections or not sh_count or sh_size != 64 or sections + sh_count * sh_size > len(binary):
            raise ValueError("invalid ELF section header table")

    executable_entry = False
    for i in range(count):
        tag, flags, start, address, _, length, memory, _ = struct.unpack_from(
            "<II6Q", binary, offset + width * i)
        if length and start + length > len(binary):
            raise ValueError("truncated ELF segment")
        if tag == 1:  # PT_LOAD
            if length > memory:
                raise ValueError("ELF load segment exceeds memory size")
            if flags & 1 and address <= entry < address + length:
                executable_entry = True
        elif tag == 3:  # PT_INTERP
            raise ValueError("unexpected dynamic interpreter")
        elif tag == 2:  # Static PIE may contain PT_DYNAMIC, but cannot require shared libraries.
            if length % 16:
                raise ValueError("invalid ELF dynamic table")
            for pos in range(start, start + length, 16):
                kind, = struct.unpack_from("<Q", binary, pos)
                if kind == 0:
                    break
                if kind == 1:  # DT_NEEDED
                    raise ValueError("unexpected shared library dependency")
            else:
                raise ValueError("unterminated ELF dynamic table")
    if not executable_entry:
        raise ValueError("entry point outside file-backed executable segments")


def checksum(path):
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_name(path.name + ".sha256").write_bytes(f"{digest}  {path.name}\n".encode())


def package(arch, binary, dest):
    validate(binary, arch)
    commit = git("rev-parse", "HEAD").decode().strip()
    git("diff", "--quiet", commit, "--")
    stamp = int(git("show", "-s", "--format=%ct", commit))
    source = git("archive", "--format=zip", "--prefix=WSSMux/", commit)
    files = {"wssmux": binary, "REVISION": (commit + "\n").encode()}
    with zipfile.ZipFile(io.BytesIO(source)) as repo:
        for name in ("LICENSE", "README.md", "scripts/install.sh", "scripts/wssmux@.service",
                     "scripts/wait_pool.py",
                     "configs/server.toml", "configs/client.toml", "configs/client-loss.toml",
                     "configs/server-mixed.toml", "configs/client-mixed.toml",
                     "docs/cargo-audit.json"):
            files[name] = repo.read("WSSMux/" + name)
        for name in sorted(repo.namelist()):
            if name.startswith("WSSMux/docs/") and name.endswith(".md"):
                files[name.removeprefix("WSSMux/")] = repo.read(name)
    dest.mkdir(parents=True, exist_ok=True)
    combined = dest / "WSSMux-source.zip"
    for other in MACHINES.keys() - {arch}:
        previous = dest / f"wssmux-linux-{other}.tar.gz"
        if previous.exists():
            with tarfile.open(previous, "r:gz") as archive:
                revision = archive.getmember("REVISION")
                if not revision.isfile() or archive.extractfile(revision).read(128) != files["REVISION"]:
                    raise ValueError("use a new destination for a different binary revision")
            if not combined.is_file() or combined.read_bytes() != source:
                raise ValueError("use a new destination for a different source revision")
    # Prepare the full set before replacing any existing output. Each rename
    # stays on the destination filesystem. Publish the manifests last.
    with tempfile.TemporaryDirectory(dir=dest) as directory:
        stage = Path(directory)
        write_archives(stage, source, arch, files, stamp)
        for path in sorted(stage.iterdir(), key=lambda p: p.suffix == ".sha256"):
            path.replace(dest / path.name)
    print(f"Packaged {commit} for {arch}")


def write_archives(stage, source, arch, files, stamp):
    src = stage / "WSSMux-source.zip"
    src.write_bytes(source)
    checksum(src)
    archive = stage / f"wssmux-linux-{arch}.tar.gz"
    with archive.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w") as tar:
            for name, content in files.items():
                entry = tarfile.TarInfo(name)
                entry.mtime = stamp
                entry.size = len(content)
                entry.mode = 0o755 if name in ("wssmux", "scripts/install.sh") else 0o644
                tar.addfile(entry, io.BytesIO(content))
    checksum(archive)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arch", choices=MACHINES)
    parser.add_argument("binary", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    package(args.arch, args.binary.read_bytes(), args.destination)
