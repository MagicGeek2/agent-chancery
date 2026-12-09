"""Seal and verify CPython bytecode for a staged, non-editable release."""

from base64 import urlsafe_b64encode
from hashlib import sha256
from importlib import util
import json
import marshal
import os
from pathlib import Path
import stat
import sys
import sysconfig
from types import CodeType


_CACHE_NAME = "chancery-source-cache"
_PIN_DIR = "source-cache-pins"


def _abi():
    return [sys.implementation.cache_tag, sysconfig.get_config_var("SOABI"),
            util.MAGIC_NUMBER.hex(), sys.flags.optimize]


def _layout():
    release = Path(sys.prefix).resolve(strict=True)
    install = release.parent.parent
    product = Path(__file__).resolve(strict=True).parents[1]
    if (release.parent.name != "releases" or not product.is_relative_to(release)
            or product.parent != Path(sysconfig.get_path("purelib")).resolve()):
        raise ValueError("Use the Python interpreter inside a managed wheel release")
    return install, release, product


def _directory_id(path):
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o022):
        raise ValueError("Managed release directories must belong to the installer and exclude other writers")
    return [info.st_dev, info.st_ino]


def _installation_id(install, release, product):
    package_parents = [parent for parent in product.parents if parent.is_relative_to(release)]
    directories = [install, release.parent, *reversed(package_parents), product]
    return [str(product), [_directory_id(path) for path in directories]]


def _protected_bytes(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o222:
            raise ValueError("Cache artifacts must be installer-owned read-only regular files")
        return stream.read()


def _module(relative):
    parts = relative.with_suffix("").parts
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(("chancery", *parts))


def _header(source):
    return util.MAGIC_NUMBER + b"\x03\x00\x00\x00" + util.source_hash(source)


class ReleaseCache:
    def __init__(self, product, directory, entries):
        self.product = str(product)
        self.directory = directory
        self.entries = entries

    @classmethod
    def open(cls):
        if sys.implementation.name != "cpython":
            return None
        try:
            install, release, product = _layout()
            pins = install / _PIN_DIR
            _directory_id(pins)
            pin = _protected_bytes(pins / release.name)
            directory = release / _CACHE_NAME
            _directory_id(directory)
            manifest = _protected_bytes(directory / "manifest.json")
            if sha256(manifest).hexdigest().encode() != pin:
                return None
            document = json.loads(manifest)
            if (document["version"] != 1 or document["abi"] != _abi()
                    or document["installation"] != _installation_id(install, release, product)
                    or not isinstance(document["modules"], dict)):
                return None
            return cls(product, directory, document["modules"])
        except (OSError, ValueError, KeyError, TypeError):
            return None

    def code(self, name, path, source, source_sha256):
        entry = self.entries.get(name)
        if not isinstance(entry, dict):
            return None
        relative = entry.get("path")
        if (not isinstance(relative, str) or path != os.path.join(self.product, relative)
                or entry.get("source_sha256") != source_sha256):
            return None
        try:
            pyc = _protected_bytes(self.directory / (name + ".pyc"))
            if sha256(pyc).hexdigest() != entry.get("pyc_sha256") or pyc[:16] != _header(source):
                return None
            code = marshal.loads(pyc[16:])
            if isinstance(code, CodeType) and code.co_filename == path:
                return code
        except (OSError, ValueError, TypeError, EOFError):
            pass
        return None


def _wheel_sources(product):
    from importlib import metadata

    distribution = metadata.distribution("agent-chancery")
    direct_url = json.loads(distribution.read_text("direct_url.json") or "{}")
    if direct_url.get("dir_info", {}).get("editable") or distribution.read_text("WHEEL") is None:
        raise ValueError("Source sealing requires a non-editable wheel installation")
    expected = {}
    for item in distribution.files or ():
        if item.parts[0] != "chancery" or item.suffix != ".py":
            continue
        path = Path(distribution.locate_file(item))
        relative = path.relative_to(product)
        if not item.hash or item.hash.mode != "sha256" or path.resolve(strict=True) != path:
            raise ValueError(f"Wheel RECORD does not verify {relative}")
        source = path.read_bytes()
        digest = sha256(source).digest()
        if urlsafe_b64encode(digest).rstrip(b"=").decode() != item.hash.value:
            raise ValueError(f"Wheel RECORD does not match {relative}")
        expected[relative] = source, digest.hex()
    if not expected or expected.keys() != {path.relative_to(product) for path in product.rglob("*.py")}:
        raise ValueError("Wheel RECORD does not cover the installed Chancery package")
    return expected


def _write_exclusive(path, content):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
    try:
        try:
            stream = os.fdopen(fd, "wb")
        except BaseException:
            os.close(fd)
            raise
        with stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        path.unlink()
        raise


def seal():
    """Generate a cache from wheel RECORD and publish its pin after all files exist."""
    if sys.implementation.name != "cpython":
        raise ValueError("Source sealing requires CPython")
    install, release, product = _layout()
    installation = _installation_id(install, release, product)
    sources = _wheel_sources(product)
    pins = install / _PIN_DIR
    pins.mkdir(mode=0o700, exist_ok=True)
    _directory_id(pins)
    directory = release / _CACHE_NAME
    pin = pins / release.name
    if pin.exists() or pin.is_symlink():
        raise ValueError("This release already has a source cache pin")
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError as exc:
        raise ValueError("This release already has a chancery-source-cache directory") from exc
    entries = {}
    try:
        for relative, (source, digest) in sorted(sources.items()):
            name = _module(relative)
            if name in entries:
                raise ValueError(f"Duplicate module in wheel RECORD: {name}")
            code = compile(source, str(product / relative), "exec", dont_inherit=True, optimize=sys.flags.optimize)
            pyc = _header(source) + marshal.dumps(code)
            _write_exclusive(directory / (name + ".pyc"), pyc)
            entries[name] = {"path": relative.as_posix(), "source_sha256": digest,
                             "pyc_sha256": sha256(pyc).hexdigest()}
        manifest = json.dumps({"version": 1, "abi": _abi(), "installation": installation, "modules": entries},
                              sort_keys=True, separators=(",", ":")).encode()
        _write_exclusive(directory / "manifest.json", manifest)
        _write_exclusive(pin, sha256(manifest).hexdigest().encode())
    except Exception:
        for artifact in directory.iterdir():
            artifact.unlink()
        directory.rmdir()
        raise
    return len(entries)
