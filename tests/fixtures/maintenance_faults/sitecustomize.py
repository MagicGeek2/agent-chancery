"""Test-side faults at OS boundaries while running the installed CLI."""

import json
import os
from pathlib import Path
import shutil
import stat


def _stage(words, stage):
    if isinstance(words, dict):
        return any(_stage(value, stage) for value in words.values())
    return type(words) is str and words == stage


def _path(value, directory_fd):
    path = Path(os.fsdecode(value))
    if path.is_absolute() or directory_fd is None:
        return path.resolve()
    # POSIX projects that rename relative to an open directory are supported
    # when the host exposes its descriptor paths.
    try:
        for namespace in ("/proc/self/fd", "/dev/fd"):
            link = Path(namespace) / str(directory_fd)
            if link.is_symlink():
                return (link.resolve() / path).resolve()
    except OSError:
        pass
    return path.resolve()


def _cut_renames(root, cut, witness):
    pending = None
    real_fsync = os.fsync

    def wrap(original):
        def invoke(source, target, *args, **kwargs):
            nonlocal pending
            old = _path(source, kwargs.get("src_dir_fd"))
            new = _path(target, kwargs.get("dst_dir_fd"))
            result = original(source, target, *args, **kwargs)
            hit = cut == "old-moved" and old == root / "store"
            hit |= cut == "new-moved" and new == root / "store"
            if cut in {"prepared", "installed"} and new == root / "maintenance.json":
                hit = _stage(json.loads(new.read_bytes()), cut)
            if hit:
                pending = {"cut": cut, "source": old.name, "target": new.name}
            return result

        return invoke

    def synced(descriptor):
        real_fsync(descriptor)
        if pending is not None and stat.S_ISDIR(os.fstat(descriptor).st_mode):
            with witness.open("x", encoding="utf-8") as stream:
                json.dump(pending, stream)
                stream.flush()
                real_fsync(stream.fileno())
            os._exit(93)

    os.rename = wrap(os.rename)
    os.replace = wrap(os.replace)
    os.fsync = synced


def _zero_available(witness):
    real_statvfs = os.statvfs
    real_disk_usage = shutil.disk_usage

    def seen():
        witness.touch(exist_ok=True)

    def fake_statvfs(path):
        facts = list(real_statvfs(path))
        facts[3:5] = [0, 0]  # f_bfree and f_bavail
        seen()
        return os.statvfs_result(facts)

    def fake_disk_usage(path):
        facts = real_disk_usage(path)
        seen()
        return type(facts)(facts.total, facts.total, 0)

    os.statvfs = fake_statvfs
    shutil.disk_usage = fake_disk_usage


if _fault := os.environ.get("CHANCERY_TEST_MAINTENANCE_FAULT"):
    _witness = Path(os.environ["CHANCERY_TEST_MAINTENANCE_WITNESS"])
    if _fault == "zero-available":
        _zero_available(_witness)
    else:
        _cut_renames(Path(os.environ["CHANCERY_TEST_MAINTENANCE_ROOT"]).resolve(), _fault, _witness)
