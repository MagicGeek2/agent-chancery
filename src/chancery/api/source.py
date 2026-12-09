"""Identify the source actually compiled into this MCP process."""

import hashlib
from importlib.machinery import PathFinder, SourceFileLoader
import json
from pathlib import Path
import sys
from threading import Lock


class CapturingLoader(SourceFileLoader):
    def __init__(self, name, path, identity):
        super().__init__(name, path)
        self.identity = identity

    def get_code(self, fullname):
        source = self.get_data(self.path)
        digest = hashlib.sha256(source).hexdigest()
        cache = self.identity.release_cache
        if cache is not None and (code := cache.code(fullname, self.path, source, digest)) is not None:
            self.identity.capture_digest(fullname, self.path, digest, "verified_release_bytecode")
            return code
        code = self.source_to_code(source, self.path)
        self.identity.capture_digest(fullname, self.path, digest, "loaded_source_bytes")
        return code


def _is_product(name):
    return name == "chancery" or name.startswith("chancery.")


def _loaded():
    for name, module in sys.modules.copy().items():
        if name == "__main__":
            name = getattr(getattr(module, "__spec__", None), "name", name)
        if _is_product(name) and module:
            yield name, module


class SourceIdentity:
    def __init__(self, release_cache=None):
        self.release_cache = release_cache
        self._entries = {}
        self._lock = Lock()

    def start(self):
        for name, module in _loaded():
            source_path = getattr(module, "__file__", None)
            if source_path and source_path.endswith(".py"):
                try:
                    source = Path(source_path).read_bytes()
                except OSError:
                    continue
                self.capture(name, source_path, source, "startup_source_snapshot")
        sys.meta_path.insert(0, self)

    def close(self):
        sys.meta_path.remove(self)

    def find_spec(self, fullname, path=None, target=None):
        if not _is_product(fullname):
            return None
        spec = PathFinder.find_spec(fullname, path, target)
        if spec and isinstance(spec.loader, SourceFileLoader):
            spec.loader = CapturingLoader(fullname, spec.origin, self)
        return spec

    def capture(self, name, path, source, kind):
        self.capture_digest(name, path, hashlib.sha256(source).hexdigest(), kind)

    def capture_digest(self, name, path, digest, kind):
        with self._lock:
            self._entries[name] = {
                "module": name,
                "path": path,
                "sha256": digest,
                "capture_kind": kind,
            }

    def evidence(self):
        loaded = {name for name, _ in _loaded()}
        with self._lock:
            modules = [self._entries[name] for name in sorted(loaded & self._entries.keys())]
            untracked = sorted(loaded - self._entries.keys())
        encoded = json.dumps(modules, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
        digest = hashlib.sha256(encoded).hexdigest()
        return {
            "algorithm": "sha256",
            "source_set_sha256": digest,
            "modules": modules,
            "untracked_loaded_modules": untracked,
        }
