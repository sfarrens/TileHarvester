"""Download worker functions and the DownloadSession state container.

``DownloadSession`` replaces the 12-parameter signatures of ``download_tile``
and ``download_batch``, grouping all shared session state into one object.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import astropy.table
from astroquery.esa.euclid.core import EuclidClass

from ._config import DownloadConfig
from ._exceptions import JobTimedOut
from ._manifest import save_manifest, sha256
from ._progress import write_progress_html
from ._query import build_query
from ._tap import _submit_job_direct, _wait_and_fetch


# ---------------------------------------------------------------------------
# Parquet writer
# ---------------------------------------------------------------------------

def _write_parquet(table: astropy.table.Table, path: Path) -> None:
    """Write an Astropy Table to a Parquet file, handling empty-table edge cases.

    Astropy (via PyArrow) cannot serialise a zero-length table that contains
    an ``object``-dtype column because the element type is unknown.  This
    wrapper casts any such column to ``str`` before writing so that the schema
    is preserved even for tiles with no matching sources.

    Parameters
    ----------
    table : astropy.table.Table
        Table to write.
    path : Path
        Destination Parquet file path.
    """
    if len(table) == 0:
        for col in table.colnames:
            if table[col].dtype == object:
                table[col] = table[col].astype(str)
    table.write(str(path), format="parquet", overwrite=True)


# ---------------------------------------------------------------------------
# Session container
# ---------------------------------------------------------------------------

@dataclass
class DownloadSession:
    """All shared state for one TileHarvester download session.

    Passed to ``download_tile`` and ``download_batch`` instead of individual
    parameters.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.
    cfg : DownloadConfig
        Runtime configuration (paths, limits, timeouts).
    sql_template : str
        ADQL query template string read from ``cfg.query_file``.
    manifest : dict
        Shared manifest dict, pre-loaded and updated in place.
    all_tiles : list[int]
        Complete ordered tile list for this session (including skipped tiles).
    start_time : datetime
        UTC timestamp when the download session began.
    progress : dict or None
        Shared progress dict for HTML rendering, or ``None`` if progress
        output is disabled.
    launch_lock : threading.Lock
        Serialises calls to ``_submit_job_direct`` to avoid HTTP session races.
    manifest_lock : threading.Lock
        Serialises manifest reads/writes and progress HTML updates.
    """

    euclid:        EuclidClass
    cfg:           DownloadConfig
    sql_template:  str
    manifest:      dict
    all_tiles:     list[int]
    start_time:    datetime
    progress:      dict | None = None
    launch_lock:   threading.Lock = field(default_factory=threading.Lock)
    manifest_lock: threading.Lock = field(default_factory=threading.Lock)
    stop_event:    threading.Event = field(default_factory=threading.Event)


# ---------------------------------------------------------------------------
# Per-tile download worker
# ---------------------------------------------------------------------------

def download_tile(
    session:    DownloadSession,
    tile_index: int,
) -> tuple[int, dict]:
    """Download one tile and write it to ``<tiles_dir>/tile_<index>.parquet``.

    If a manifest entry with a ``job_id`` already exists for this tile (from
    a previous run that submitted a job but lost the connection before
    downloading results), the saved ID is reused and no new query is
    submitted.

    The ``launch_lock`` serialises job submission to avoid HTTP session
    races; result polling runs concurrently across threads.

    Parameters
    ----------
    session : DownloadSession
        Shared session state.
    tile_index : int
        Index of the tile to download.

    Returns
    -------
    tuple[int, dict]
        ``(n_rows, metadata)`` where ``metadata`` is ready to store in the
        manifest.
    """
    cfg      = session.cfg
    out_path = cfg.tiles_dir / f"tile_{tile_index}.parquet"
    query    = build_query(session.sql_template, tile_index, cfg.limit)
    tile_key = str(tile_index)
    suffix   = f"top{cfg.limit}" if cfg.limit else "all"
    job_name = f"tile-{tile_index}-{suffix}"

    # Reuse a previously saved job ID if available.
    with session.manifest_lock:
        saved_job_id = session.manifest.get(tile_key, {}).get("job_id")

    def _update(status: str, **kwargs) -> None:
        with session.manifest_lock:
            if session.progress is not None:
                session.progress[tile_index] = {"status": status, **kwargs}
                snapshot = dict(session.progress)
            else:
                snapshot = None
        if snapshot is not None:
            write_progress_html(cfg, session.all_tiles, snapshot, session.start_time)

    if saved_job_id:
        print(f"  Reusing job {saved_job_id} for tile {tile_index}; "
              f"retrieving results…", flush=True)
        _update("retrieving", job_id=saved_job_id)
    else:
        if session.stop_event.is_set():
            raise RuntimeError(
                f"Tile {tile_index} not submitted — download stopped due to quota error."
            )
        with session.launch_lock:
            saved_job_id = _submit_job_direct(session.euclid, query, job_name)

        with session.manifest_lock:
            session.manifest[tile_key] = {"status": "pending", "job_id": saved_job_id}
            save_manifest(session.manifest, cfg.manifest_path)
        _update("submitted", job_id=saved_job_id)
        print(f"  Submitted job {saved_job_id} for tile {tile_index}", flush=True)

    try:
        table, timing = _wait_and_fetch(session.euclid, saved_job_id,
                                        job_timeout_secs=cfg.job_timeout_secs)
    except JobTimedOut as exc:
        with session.manifest_lock:
            if session.manifest.get(tile_key, {}).get("status") == "pending":
                session.manifest.pop(tile_key, None)
                save_manifest(session.manifest, cfg.manifest_path)
        raise RuntimeError(str(exc)) from exc

    _write_parquet(table, out_path)

    metadata = {
        "filename":      out_path.name,
        "sha256":        sha256(out_path),
        "rows":          len(table),
        "columns":       len(table.colnames),
        "bytes":         out_path.stat().st_size,
        "job_id":        saved_job_id,
        "downloaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        **timing,
    }
    return len(table), metadata


# ---------------------------------------------------------------------------
# Batch download worker
# ---------------------------------------------------------------------------

def download_batch(
    session:      DownloadSession,
    tile_indices: list[int],
    batch_num:    int = 0,
) -> dict[int, tuple[int, dict]]:
    """Submit one TAP job for multiple tiles and split results by tile index.

    A single ADQL ``IN (...)`` query is submitted for all ``tile_indices``.
    Once the job completes the result table is partitioned on the
    ``tile_index`` column and each partition is written to its own Parquet
    file, exactly as if each tile had been downloaded individually.

    The job ID is saved to the manifest for every tile in the batch
    immediately after submission, so a lost connection during result
    retrieval can be recovered by re-running the same command.

    Parameters
    ----------
    session : DownloadSession
        Shared session state.
    tile_indices : list[int]
        Tile indices to include in this batch.
    batch_num : int, optional
        1-based batch number used to form the job name (default: 0, meaning
        no number prefix).

    Returns
    -------
    dict[int, tuple[int, dict]]
        Mapping of ``tile_index → (n_rows, metadata)`` for every tile in
        the batch.
    """
    cfg      = session.cfg
    query    = build_query(session.sql_template, tile_indices, cfg.limit)
    suffix   = f"top{cfg.limit}" if cfg.limit else "all"
    num_pfx  = f"{batch_num}-" if batch_num else ""
    job_name = f"batch-{num_pfx}{len(tile_indices)}tiles-{suffix}"
    leader   = str(tile_indices[0])

    # Recovery: reuse a previously saved job ID if all tiles in this batch
    # share the same pending entry from a prior interrupted run.
    with session.manifest_lock:
        leader_entry = session.manifest.get(leader, {})
        if (leader_entry.get("status") == "pending"
                and leader_entry.get("job_id")
                and sorted(leader_entry.get("batch_tiles", [])) == sorted(tile_indices)):
            saved_job_id = leader_entry["job_id"]
        else:
            saved_job_id = None

    def _update_all(status: str, **kwargs) -> None:
        with session.manifest_lock:
            if session.progress is not None:
                for t in tile_indices:
                    session.progress[t] = {"status": status, **kwargs}
                snapshot = dict(session.progress)
            else:
                snapshot = None
        if snapshot is not None:
            write_progress_html(cfg, session.all_tiles, snapshot, session.start_time)

    if saved_job_id:
        print(f"  Reusing job {saved_job_id} for batch of "
              f"{len(tile_indices)} tiles; retrieving results…", flush=True)
        _update_all("retrieving", job_id=saved_job_id)
    else:
        if session.stop_event.is_set():
            raise RuntimeError(
                f"Batch {tile_indices[0]}…{tile_indices[-1]} not submitted — "
                f"download stopped due to quota error."
            )
        with session.launch_lock:
            saved_job_id = _submit_job_direct(session.euclid, query, job_name)

        with session.manifest_lock:
            for t in tile_indices:
                session.manifest[str(t)] = {
                    "status":      "pending",
                    "job_id":      saved_job_id,
                    "batch_tiles": tile_indices,
                }
            save_manifest(session.manifest, cfg.manifest_path)
        _update_all("submitted", job_id=saved_job_id)
        print(f"  Submitted batch job {saved_job_id} for "
              f"{len(tile_indices)} tiles", flush=True)

    try:
        table, timing = _wait_and_fetch(session.euclid, saved_job_id,
                                        job_timeout_secs=cfg.job_timeout_secs)
    except JobTimedOut as exc:
        with session.manifest_lock:
            for t in tile_indices:
                if session.manifest.get(str(t), {}).get("status") == "pending":
                    session.manifest.pop(str(t), None)
            save_manifest(session.manifest, cfg.manifest_path)
        raise RuntimeError(str(exc)) from exc

    if "tile_index" not in table.colnames:
        raise RuntimeError(
            "Batch result does not contain a 'tile_index' column; "
            "cannot split results. Check the query template."
        )

    results: dict[int, tuple[int, dict]] = {}
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for tile in tile_indices:
        mask       = table["tile_index"] == tile
        tile_table = table[mask]
        out_path   = cfg.tiles_dir / f"tile_{tile}.parquet"
        _write_parquet(tile_table, out_path)
        metadata = {
            "filename":      out_path.name,
            "sha256":        sha256(out_path),
            "rows":          len(tile_table),
            "columns":       len(tile_table.colnames),
            "bytes":         out_path.stat().st_size,
            "job_id":        saved_job_id,
            "downloaded_at": now,
            **timing,
        }
        results[tile] = (len(tile_table), metadata)

    return results
