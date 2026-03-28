"""Runtime configuration for TileHarvester.

All path resolution happens at instantiation time (inside ``main()``), not at
module import time, so imports are always safe regardless of the working
directory.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from importlib.resources import files as _pkg_files
from importlib.resources.abc import Traversable
from pathlib import Path


@dataclass
class DownloadConfig:
    """All runtime parameters and derived paths for one TileHarvester session.

    Parameters
    ----------
    output_root : Path, optional
        Root directory for all outputs.  Defaults to ``<cwd>/output`` and is
        evaluated at instantiation time, not at import time.
    environment : str, optional
        Euclid TAP environment name (default: ``"IDR"``).
    workers : int, optional
        Number of parallel download workers (default: 4).
    batch_size : int, optional
        Tiles per TAP job when batching (default: 1).
    limit : int or None, optional
        ``TOP N`` row limit for testing (default: no limit).
    job_timeout : int, optional
        Per-job wall-clock timeout in minutes (default: 60).
    force : bool, optional
        Re-download tiles that already exist on disk (default: False).
    show_progress : bool, optional
        Write the progress HTML file (default: True).
    open_browser : bool, optional
        Open the progress HTML in a browser at startup (default: False).
    """

    output_root:  Path       = field(default_factory=lambda: Path.cwd() / "output")
    environment:  str        = "IDR"
    workers:      int        = 4
    batch_size:   int        = 1
    limit:        int | None = None
    job_timeout:  int        = 60
    force:        bool       = False
    show_progress: bool      = True
    open_browser:  bool      = False

    # Package-data paths — set in __post_init__, excluded from __init__.
    query_file:             Traversable = field(init=False, repr=False)
    progress_template_path: Traversable = field(init=False, repr=False)

    def __post_init__(self) -> None:
        _data = _pkg_files("tileharvester").joinpath("data")
        self.query_file             = _data.joinpath("query.sql")
        self.progress_template_path = _data.joinpath("progress_template.html")

    # ------------------------------------------------------------------
    # Derived paths (computed on access so output_root is always current)
    # ------------------------------------------------------------------

    @property
    def tiles_dir(self) -> Path:
        """``<output_root>/tiles``"""
        return self.output_root / "tiles"

    @property
    def manifest_path(self) -> Path:
        """``<output_root>/tiles/manifest.json``"""
        return self.tiles_dir / "manifest.json"

    @property
    def progress_path(self) -> Path:
        """``<output_root>/download_progress.html``"""
        return self.output_root / "download_progress.html"

    @property
    def progress_data_path(self) -> Path:
        """``<output_root>/download_progress.json`` — polled by the HTML page for live updates."""
        return self.output_root / "download_progress.json"

    @property
    def run_log_path(self) -> Path:
        """``<output_root>/run_log.json``"""
        return self.output_root / "run_log.json"

    @property
    def job_timeout_secs(self) -> int:
        """``job_timeout`` converted to seconds."""
        return self.job_timeout * 60
