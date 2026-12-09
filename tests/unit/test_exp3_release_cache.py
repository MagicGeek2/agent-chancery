"""Exercise authenticated release imports and their source fallback."""

from base64 import urlsafe_b64encode
from hashlib import sha256
import importlib
from importlib import metadata
import json
import marshal
import os
import sys

import pytest

import chancery
from chancery.api import release_cache
from chancery.api.source import CapturingLoader, SourceIdentity


NAME = "chancery.exp3_fixture"
ORIGINAL = b"VALUE = 'original'\n"
CHANGED = b"VALUE = 'modified'\n"


def replace(path, data):
    path.chmod(0o600)
    path.write_bytes(data)
    path.chmod(0o400)


@pytest.fixture
def release(tmp_path, monkeypatch):
    install = tmp_path / "install"
    release = install / "releases/test"
    product = release / "lib/site-packages/chancery"
    product.mkdir(parents=True)
    source = product / "exp3_fixture.py"
    source.write_bytes(ORIGINAL)
    dist = product.parent / "agent_chancery-test.dist-info"
    dist.mkdir()
    (dist / "WHEEL").touch()
    digest = urlsafe_b64encode(sha256(ORIGINAL).digest()).decode().rstrip("=")
    (dist / "RECORD").write_text(f"chancery/exp3_fixture.py,sha256={digest},{len(ORIGINAL)}\n")
    monkeypatch.setattr(release_cache, "_layout", lambda: (install, release, product))
    monkeypatch.setattr(metadata, "distribution", lambda _: metadata.Distribution.at(dist))
    monkeypatch.setattr(chancery, "__path__", [str(product), *chancery.__path__])
    yield install, release, dist, source
    sys.modules.pop(NAME, None)
    if hasattr(chancery, "exp3_fixture"):
        delattr(chancery, "exp3_fixture")


@pytest.mark.parametrize("change", ["none", "source", "forged", "corrupt", "missing_pyc", "missing_entry",
                                    "manifest", "missing_manifest", "abi", "optimization", "magic", "installation"])
def test_release_identity_cache_hits_and_fails_closed(release, monkeypatch, change):
    install, root, _, source = release
    assert release_cache.seal() == 1
    cache_dir = root / "chancery-source-cache"
    pin = install / "source-cache-pins/test"
    manifest = cache_dir / "manifest.json"
    pyc = cache_dir / f"{NAME}.pyc"
    if change == "source":
        stamp = source.stat()
        source.write_bytes(CHANGED)
        os.utime(source, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    elif change == "forged":
        code = compile(b"VALUE = 'forged'\n", str(source), "exec")
        replace(pyc, pyc.read_bytes()[:16] + marshal.dumps(code))
    elif change == "corrupt":
        replace(pyc, pyc.read_bytes()[:-5])
    elif change == "missing_pyc":
        pyc.unlink()
    elif change == "missing_manifest":
        manifest.unlink()
    elif change != "none":
        document = json.loads(manifest.read_bytes())
        if change == "missing_entry":
            del document["modules"][NAME]
        elif change == "manifest":
            document["modules"][NAME]["pyc_sha256"] = "0" * 64
        elif change == "installation":
            document["installation"][0] += "-moved"
        else:
            key = {"abi": 1, "magic": 2, "optimization": 3}[change]
            document["abi"][key] = "mismatch"
        data = json.dumps(document).encode()
        replace(manifest, data)
        if change != "manifest":
            replace(pin, sha256(data).hexdigest().encode())

    calls = []
    compile_source = CapturingLoader.source_to_code

    def observe(self, data, path, **kwargs):
        calls.append(data)
        return compile_source(self, data, path, **kwargs)

    monkeypatch.setattr(CapturingLoader, "source_to_code", observe)
    identity = SourceIdentity(release_cache.ReleaseCache.open())
    identity.start()
    try:
        module = importlib.import_module(NAME)
        source.write_bytes(b"VALUE = 'changed after load'\n")
        row = next(row for row in identity.evidence()["modules"] if row["module"] == NAME)
    finally:
        identity.close()
    executed = CHANGED if change == "source" else ORIGINAL
    assert module.VALUE == ("modified" if change == "source" else "original")
    assert row["sha256"] == sha256(executed).hexdigest()
    assert calls == ([] if change == "none" else [executed])
    assert row["capture_kind"] == ("verified_release_bytecode" if change == "none" else "loaded_source_bytes")


def test_release_seal_rejects_editable_and_modified_wheel(release):
    _, _, dist, source = release
    provenance = dist / "direct_url.json"
    provenance.write_text('{"dir_info":{"editable":true}}')
    with pytest.raises(ValueError, match="non-editable"):
        release_cache.seal()
    provenance.unlink()
    source.write_bytes(CHANGED)
    with pytest.raises(ValueError, match="RECORD does not match"):
        release_cache.seal()
    assert release_cache.ReleaseCache.open() is None


def test_seal_reports_a_cache_left_behind_before_the_pin(release):
    install, root, _, _ = release
    directory = root / "chancery-source-cache"
    directory.mkdir()
    artifact = directory / "interrupted.pyc"
    artifact.write_bytes(b"partial")
    with pytest.raises(ValueError, match="already has a chancery-source-cache directory"):
        release_cache.seal()
    assert artifact.read_bytes() == b"partial" and not (install / "source-cache-pins/test").exists()


def test_write_exclusive_flushes_before_fsync(tmp_path, monkeypatch):
    path = tmp_path / "manifest"
    synced = []
    fsync = os.fsync

    def capture(fd):
        synced.append(os.fstat(fd).st_size)
        fsync(fd)

    monkeypatch.setattr(os, "fsync", capture)
    release_cache._write_exclusive(path, b"manifest")
    assert synced == [8] and path.read_bytes() == b"manifest"


def test_write_exclusive_releases_fd_if_fdopen_fails(tmp_path, monkeypatch):
    path = tmp_path / "manifest"
    descriptors = []

    def fail(fd, _mode):
        descriptors.append(fd)
        raise ValueError("injected fdopen failure")

    monkeypatch.setattr(os, "fdopen", fail)
    with pytest.raises(ValueError, match="injected"):
        release_cache._write_exclusive(path, b"manifest")
    assert not path.exists()
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(descriptors[0])
