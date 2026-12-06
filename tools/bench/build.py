"""Build and install a source snapshot from the offline uv cache."""

import os
from pathlib import Path
import shutil
import subprocess

def run(command, environment, cwd, quiet=False):
    result = subprocess.run(command, env=environment, cwd=cwd, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True)
    if result.returncode:
        raise RuntimeError(f"{Path(command[0]).name} exited {result.returncode}: {result.stderr[-2500:]}")
    if not quiet and result.stderr:
        print(result.stderr[-1000:], flush=True)
    return result.stdout.strip()


def install_wheel(source, root, environment, package_dir, interpreter, *, target=None):
    uv = shutil.which("uv")
    if uv is None or not interpreter.is_file():
        raise RuntimeError("uv and a prepared Python interpreter are required for the offline wheel")
    local_cache = root / "uv-cache"
    existing_cache = Path(run([uv, "cache", "dir"], os.environ, root))
    if not existing_cache.is_dir():
        raise ValueError("the offline uv cache is missing")
    if os.uname().sysname == "Darwin":
        local_cache.mkdir()
        run(["cp", "-cR", str(existing_cache) + "/.", str(local_cache)], environment, root)
    else:
        shutil.copytree(existing_cache, local_cache, symlinks=True)
    env = {**environment, "UV_CACHE_DIR": str(local_cache),
           "UV_PYTHON_DOWNLOADS": "never", "UV_LINK_MODE": "copy"}
    build_source = root / "build-source"
    build_source.mkdir()
    for name in ("pyproject.toml", "LICENSE"):
        shutil.copyfile(source / name, build_source / name)
    shutil.copytree(source / package_dir, build_source / package_dir, ignore=shutil.ignore_patterns("__pycache__"))
    for name in ("bin", "resources"):
        if (source / name).is_dir():
            shutil.copytree(source / name, build_source / name)
    dist = root / "wheel"
    run([uv, "build", "--offline", "--wheel", "--python", str(interpreter), "-o", str(dist), str(build_source)],
        env, root, quiet=True)
    wheel, = dist.glob("*.whl")
    target = target or root / "wheel-env"
    run([uv, "venv", "--offline", "--python", str(interpreter), str(target)], env, root, quiet=True)
    python = target / "bin/python"
    run([uv, "pip", "install", "--offline", "--python", str(python), str(wheel)], env, root, quiet=True)
    return python

