from pathlib import Path
from types import SimpleNamespace

import pytest

from chancery.state import StateError, _ensure_dir, maintenance
from chancery.state.archive import read_archive
from chancery.state.generation import open_state


def test_space_combines_apfs_volumes_within_one_container(monkeypatch, tmp_path):
    first, second = tmp_path / "first-volume", tmp_path / "second-volume"
    mounts = {first: SimpleNamespace(stat=lambda: SimpleNamespace(st_dev=1)),
              second: SimpleNamespace(stat=lambda: SimpleNamespace(st_dev=2))}
    mib = 1024 * 1024
    monkeypatch.setattr(maintenance, "_existing", mounts.__getitem__)
    monkeypatch.setattr(maintenance, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(maintenance.shutil, "disk_usage", lambda _: SimpleNamespace(free=5 * mib))
    monkeypatch.setattr(maintenance, "_apfs_space", lambda _: ("shared", 5 * mib))
    allocations = [("backup", first, 3 * mib), ("restoration", second, 3 * mib)]
    with pytest.raises(StateError, match="backup, restoration: .* in APFS container"):
        maintenance._space(allocations, 0)
    monkeypatch.setattr(maintenance, "_apfs_space", lambda path: (path.stat().st_dev, 5 * mib))
    maintenance._space(allocations, 0)


def test_restore_rejects_a_replaced_manifest_before_writing_members(tmp_path):
    root = tmp_path / "state"
    with open_state(root):
        pass
    archive = maintenance._modeb_operate(root, "backup", tmp_path / "backups", None, None, {})["backup"]
    swapped = read_archive(Path(archive))
    swapped["orchestration_required"][0]["bytes"] -= 1
    extract = tmp_path / "scratch"
    _ensure_dir(extract)
    with pytest.raises(StateError, match="State backup changed between verification and extraction"):
        read_archive(Path(archive), extract, expected_manifest=swapped)
    assert not list(extract.iterdir())
