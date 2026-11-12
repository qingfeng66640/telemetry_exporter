"""独立观测库的路径隔离：打开文件之前排除源库及事实Spool。"""
from __future__ import annotations

import os
from pathlib import Path


_SIDECARS = ("", "-wal", "-shm", ".lock")


def validate_observation_path(
    path: str | Path, *, spool_path: str | Path, source_path: str | Path | None,
) -> Path:
    """拒绝同路径、符号链接、hardlink和SQLite附属文件，不创建文件。"""
    target = Path(path).resolve()
    forbidden = [Path(spool_path).resolve()]
    if source_path is not None:
        forbidden.append(Path(source_path).resolve())
    for base in forbidden:
        for suffix in _SIDECARS:
            candidate = Path(str(base) + suffix).resolve()
            if os.path.normcase(str(target)) == os.path.normcase(str(candidate)):
                raise ValueError("observation_path_conflict")
            if target.exists() and candidate.exists() and target.samefile(candidate):
                raise ValueError("observation_path_conflict")
    return target
