"""Command-line interface for TileHarvester.

All argument parsing, command dispatch, and the top-level download loop live
here.  ``main()`` is the entry point registered in ``pyproject.toml``.
"""

from __future__ import annotations

import argparse
import json
import sys
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

from ._config import DownloadConfig
from ._formatting import fmt_bytes, fmt_duration
from ._manifest import already_downloaded, load_manifest, save_manifest, sha256, verify_manifest
from ._progress import append_run_log, write_progress_html
from ._tap import _delete_job, _get_conn, fetch_all_tiles, login
from ._workers import DownloadSession, download_batch, download_tile

_EPILOG = """\
Examples
--------
# Full download — already-downloaded tiles are skipped automatically:
tileharvester

# Download tiles from a JSON list:
tileharvester --tile-list config/euclid_tr1_b_south_v1_1.json

# Re-download and overwrite specific tiles:
tileharvester --tiles 102011938 --force

# Adjust parallelism and batch size:
tileharvester --workers 8 --batch-size 10

# Test with a few tiles, 100 rows each:
tileharvester --tiles 102009510 102016034 --limit 100

# Use a different environment:
tileharvester --environment IDR
"""


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    """Parse command-line arguments.

    Returns
    -------
    argparse.Namespace
        Parsed argument values.
    """
    p = argparse.ArgumentParser(
        description="Download Euclid DR1 lensing catalogue tile by tile into Parquet.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=_EPILOG,
    )
    p.add_argument(
        "--workers",
        type=int,
        default=4,
        metavar="N",
        help="Number of parallel tile downloads (default: 4)",
    )
    p.add_argument(
        "--limit",
        type=int,
        default=None,
        metavar="N",
        help="Max rows per tile query — useful for testing (default: no limit)",
    )

    tile_group = p.add_mutually_exclusive_group()
    tile_group.add_argument(
        "--tiles",
        nargs="+",
        type=int,
        default=None,
        metavar="TILE_INDEX",
        help="Download only these tile indices (default: all tiles)",
    )
    tile_group.add_argument(
        "--tile-list",
        type=Path,
        default=None,
        metavar="JSON_FILE",
        help="JSON file containing a list of tile indices to download",
    )

    p.add_argument(
        "--force",
        action="store_true",
        help="Re-submit fresh queries and overwrite tiles that already exist on disk, "
             "ignoring any previously saved job IDs",
    )
    p.add_argument(
        "--verify",
        action="store_true",
        help="Check all tiles in manifest against their SHA-256 checksums and exit",
    )
    p.add_argument(
        "--verbose",
        action="store_true",
        help="With --verify: print one line per tile in addition to the summary",
    )
    p.add_argument(
        "--environment",
        default="IDR",
        help="Euclid TAP environment (default: IDR)",
    )
    p.add_argument(
        "--output",
        type=Path,
        default=None,
        metavar="DIR",
        help="Root output directory (default: <cwd>/output)",
    )
    p.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable progress HTML generation",
    )
    p.add_argument(
        "--open-browser",
        action="store_true",
        help="Open the progress HTML in a browser automatically",
    )
    p.add_argument(
        "--add-job",
        nargs=2,
        metavar=("TILE_INDEX", "JOB_ID"),
        help="Add a pending manifest entry for a tile with a known server job ID and exit",
    )
    p.add_argument(
        "--job-timeout",
        type=int,
        default=60,
        metavar="MINUTES",
        help="Minutes to wait for a single TAP job before treating it as lost and "
             "clearing it for resubmission (default: 60)",
    )
    p.add_argument(
        "--batch-size",
        type=int,
        default=1,
        metavar="N",
        help="Number of tiles to combine into a single TAP job (default: 1). "
             "Results are still written as individual per-tile Parquet files.",
    )
    p.add_argument(
        "--delete-jobs",
        nargs="+",
        metavar="JOB_ID",
        help='Delete TAP jobs on the server. Pass explicit job IDs, or the single '
             'keyword "completed" to delete every job associated with a successfully '
             'downloaded tile in the manifest.',
    )
    return p.parse_args()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def load_tile_list(path: Path) -> list[int]:
    """Load tile indices from a JSON file.

    Parameters
    ----------
    path : Path
        Path to a JSON file containing a list of integer tile indices.

    Returns
    -------
    list[int]
        Tile indices read from the file.

    Raises
    ------
    SystemExit
        If the file does not exist or does not contain a JSON array.
    """
    if not path.exists():
        sys.exit(f"Error: tile list file not found: {path}")
    tiles = json.loads(path.read_text())
    if not isinstance(tiles, list):
        sys.exit(f"Error: {path} must contain a JSON array of tile indices.")
    return [int(t) for t in tiles]


# ---------------------------------------------------------------------------
# Sub-command handlers
# ---------------------------------------------------------------------------

def _cmd_verify(cfg: DownloadConfig, args: argparse.Namespace) -> None:
    """Run the ``--verify`` command and exit."""
    tiles = None
    if args.tile_list:
        tiles = load_tile_list(args.tile_list)
    elif args.tiles:
        tiles = args.tiles
    verify_manifest(cfg.tiles_dir, cfg.manifest_path, verbose=args.verbose, tiles=tiles)


def _cmd_add_job(cfg: DownloadConfig, args: argparse.Namespace) -> None:
    """Run the ``--add-job`` command and exit."""
    tile_index, job_id = int(args.add_job[0]), args.add_job[1]
    cfg.tiles_dir.mkdir(parents=True, exist_ok=True)
    manifest = load_manifest(cfg.manifest_path)
    existing = manifest.get(str(tile_index))
    if existing and existing.get("status") != "pending":
        print(f"Tile {tile_index} already has a completed manifest entry.")
        print("  Use --force together with --add-job to overwrite, "
              "or edit manifest.json directly.")
        return
    manifest[str(tile_index)] = {"status": "pending", "job_id": job_id}
    save_manifest(manifest, cfg.manifest_path)
    print(f"Added pending entry for tile {tile_index} with job ID {job_id}.")


def _cmd_delete_jobs(
    cfg:    DownloadConfig,
    args:   argparse.Namespace,
    euclid,
) -> None:
    """Run the ``--delete-jobs`` command and exit."""
    conn     = _get_conn(euclid)
    manifest = load_manifest(cfg.manifest_path)

    # Build a reverse map so successful deletions can be stamped in the manifest.
    job_to_tiles: dict[str, list[str]] = {}
    for tile_key, entry in manifest.items():
        if isinstance(entry, dict) and entry.get("job_id"):
            job_to_tiles.setdefault(entry["job_id"], []).append(tile_key)

    if len(args.delete_jobs) == 1 and args.delete_jobs[0].lower() == "completed":
        # Only include jobs that completed and have not been deleted yet.
        seen: set[str] = set()
        job_ids: list[str] = []
        for entry in manifest.values():
            if (isinstance(entry, dict)
                    and "filename" in entry
                    and entry.get("job_id")
                    and not entry.get("job_deleted_at")):
                jid = entry["job_id"]
                if jid not in seen:
                    job_ids.append(jid)
                    seen.add(jid)
        if not job_ids:
            print("No undeleted completed job IDs found in manifest.")
            return
        answer = input(
            f"About to delete {len(job_ids)} job(s) from the ESA SAS server. "
            f"Continue? [y/N] "
        )
        if answer.strip().lower() != "y":
            print("Aborted.")
            return
    else:
        job_ids = args.delete_jobs

    deleted = failed = 0
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for job_id in job_ids:
        if _delete_job(conn, job_id):
            print(f"  Deleted  {job_id}")
            deleted += 1
            for tile_key in job_to_tiles.get(job_id, []):
                manifest[tile_key]["job_deleted_at"] = now
        else:
            print(f"  Failed   {job_id}")
            failed += 1

    save_manifest(manifest, cfg.manifest_path)
    print(f"\nDeleted {deleted}/{len(job_ids)} job(s)"
          + (f"  ({failed} failed)" if failed else "") + ".")


def _cmd_download(
    cfg:    DownloadConfig,
    args:   argparse.Namespace,
    euclid,
    tiles:  list[int],
) -> None:
    """Run the main download loop."""
    done      = set() if args.force else already_downloaded(cfg.tiles_dir)
    remaining = [t for t in tiles if t not in done]

    if not args.force:
        manifest_now = load_manifest(cfg.manifest_path)

        # Repair: a tile whose parquet file exists but whose manifest entry is
        # still "pending" means a previous run wrote the file but crashed before
        # saving the manifest.  Backfill the metadata now so --verify is clean.
        repaired: list[int] = []
        for tile in tiles:
            if tile in done:
                entry = manifest_now.get(str(tile), {})
                if isinstance(entry, dict) and entry.get("status") == "pending":
                    path = cfg.tiles_dir / f"tile_{tile}.parquet"
                    manifest_now[str(tile)] = {
                        "filename":      path.name,
                        "sha256":        sha256(path),
                        "rows":          None,   # row count unavailable without re-reading
                        "bytes":         path.stat().st_size,
                        "job_id":        entry.get("job_id"),
                        "downloaded_at": datetime.now(timezone.utc).strftime(
                            "%Y-%m-%dT%H:%M:%SZ"
                        ),
                        "_repaired":     True,
                    }
                    repaired.append(tile)
        if repaired:
            save_manifest(manifest_now, cfg.manifest_path)
            print(f"Repaired {len(repaired)} manifest entry/entries where the file "
                  f"existed but the manifest was still pending.")

        # Prompt to re-download tiles whose checksum no longer matches.
        for tile in tiles:
            if tile in done:
                entry  = manifest_now.get(str(tile), {})
                stored = entry.get("sha256")
                if stored and not entry.get("_repaired"):
                    path = cfg.tiles_dir / f"tile_{tile}.parquet"
                    if sha256(path) != stored:
                        answer = input(
                            f"Tile {tile} has changed since last download. "
                            f"Re-download? [y/N] "
                        )
                        if answer.strip().lower() == "y":
                            remaining.append(tile)

    skipped = len(tiles) - len(remaining)
    if skipped:
        print(f"Skipping {skipped} tile(s) already on disk "
              f"(use --force to overwrite).")

    if not remaining:
        print("Nothing to do — all tiles already downloaded.")
        return

    batch_size = max(1, args.batch_size)
    if batch_size > 1:
        chunks    = [remaining[i:i + batch_size]
                     for i in range(0, len(remaining), batch_size)]
        n_workers = min(args.workers, len(chunks))
        print(f"Downloading {len(remaining)} tile(s) in {len(chunks)} batch(es) "
              f"of up to {batch_size} with {n_workers} worker(s) → {cfg.tiles_dir}")
    else:
        chunks    = [[t] for t in remaining]
        n_workers = min(args.workers, len(remaining))
        print(f"Downloading {len(remaining)} tile(s) with {n_workers} worker(s) "
              f"→ {cfg.tiles_dir}")

    start_time    = datetime.now(timezone.utc)
    show_progress = not args.no_progress

    if show_progress:
        progress: dict | None = {t: {"status": "skipped"} for t in tiles if t not in remaining}
        for t in remaining:
            progress[t] = {"status": "queued"}
    else:
        progress = None

    if show_progress:
        cfg.output_root.mkdir(parents=True, exist_ok=True)
        write_progress_html(cfg, tiles, progress, start_time)
        print(f"Progress: {cfg.progress_path}", flush=True)
        if args.open_browser:
            webbrowser.open(cfg.progress_path.as_uri())

    manifest = load_manifest(cfg.manifest_path)

    # When forcing re-download, clear manifest entries so old job IDs are not
    # reused and fresh queries are submitted instead of polling (possibly
    # expired) previous jobs.
    if args.force:
        for tile in remaining:
            manifest.pop(str(tile), None)
        save_manifest(manifest, cfg.manifest_path)

    session = DownloadSession(
        euclid       = euclid,
        cfg          = cfg,
        sql_template = cfg.query_file.read_text(),
        manifest     = manifest,
        all_tiles    = tiles,
        start_time   = start_time,
        progress     = progress,
    )

    total_rows      = 0
    failed_tiles: list[int] = []
    completed_tiles = 0

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        if batch_size > 1:
            futures = {
                pool.submit(download_batch, session, chunk, i + 1): chunk
                for i, chunk in enumerate(chunks)
            }
            for future in as_completed(futures):
                chunk = futures[future]
                completed_tiles += len(chunk)
                prefix = (f"[{completed_tiles}/{len(remaining)}] "
                          f"Batch ({chunk[0]}…{chunk[-1]})")
                try:
                    batch_results = future.result()
                    batch_rows    = sum(n for n, _ in batch_results.values())
                    total_rows   += batch_rows
                    with session.manifest_lock:
                        for tile, (n, meta) in batch_results.items():
                            manifest[str(tile)] = meta
                        save_manifest(manifest, cfg.manifest_path)
                        if show_progress:
                            for tile, (n, meta) in batch_results.items():
                                progress[tile] = {"status": "completed", **meta}
                            write_progress_html(cfg, tiles, progress, start_time)
                    print(f"{prefix}  {batch_rows:,} rows"
                          f"  (total so far: {total_rows:,})", flush=True)
                except Exception as exc:
                    if show_progress:
                        with session.manifest_lock:
                            for tile in chunk:
                                progress[tile] = {"status": "failed", "error": str(exc)}
                            write_progress_html(cfg, tiles, progress, start_time)
                    print(f"{prefix}  FAILED — {exc}", file=sys.stderr, flush=True)
                    failed_tiles.extend(chunk)
        else:
            futures_single = {
                pool.submit(download_tile, session, tile): tile
                for tile in remaining
            }
            for future in as_completed(futures_single):
                tile = futures_single[future]
                completed_tiles += 1
                prefix = f"[{completed_tiles}/{len(remaining)}] Tile {tile}"
                try:
                    n, meta = future.result()
                    total_rows += n
                    with session.manifest_lock:
                        manifest[str(tile)] = meta
                        save_manifest(manifest, cfg.manifest_path)
                        if show_progress:
                            progress[tile] = {"status": "completed", **meta}
                            write_progress_html(cfg, tiles, progress, start_time)
                    print(f"{prefix}  {n:,} rows  sha256={meta['sha256'][:12]}…"
                          f"  (total so far: {total_rows:,})", flush=True)
                except Exception as exc:
                    if show_progress:
                        with session.manifest_lock:
                            progress[tile] = {"status": "failed", "error": str(exc)}
                            write_progress_html(cfg, tiles, progress, start_time)
                    print(f"{prefix}  FAILED — {exc}", file=sys.stderr, flush=True)
                    failed_tiles.append(tile)

    # Run log — append before final HTML write so the entry appears.
    run_end      = datetime.now(timezone.utc)
    runtime_secs = round((run_end - start_time).total_seconds(), 1)
    manifest_now = load_manifest(cfg.manifest_path)

    run_jobs: dict[str, float] = {}
    run_bytes: int = 0
    for tile in remaining:
        e   = manifest_now.get(str(tile), {})
        jid = e.get("job_id")
        dur = e.get("job_duration_secs")
        if jid and dur is not None and jid not in run_jobs:
            run_jobs[jid] = dur
        if e.get("filename"):
            run_bytes += e.get("bytes", 0)

    n_run_jobs = len(run_jobs)
    avg_q_secs = sum(run_jobs.values()) / n_run_jobs if n_run_jobs else None

    try:
        append_run_log(cfg, {
            "run_started_at":  start_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "run_finished_at": run_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "runtime_secs":    runtime_secs,
            "runtime":         fmt_duration(runtime_secs),
            "environment":     cfg.environment,
            "tiles_requested": len(tiles),
            "workers":         args.workers,
            "batch_size":      batch_size,
            "limit":           cfg.limit,
            "tiles_completed": len(remaining) - len(failed_tiles),
            "tiles_skipped":   skipped,
            "tiles_failed":    len(failed_tiles),
            "total_rows":      total_rows,
            "total_bytes":     run_bytes,
            "total_size":      fmt_bytes(run_bytes) if run_bytes else "—",
            "n_jobs":          n_run_jobs,
            "avg_query_secs":  round(avg_q_secs, 1) if avg_q_secs is not None else None,
            "avg_query_time":  fmt_duration(avg_q_secs) if avg_q_secs is not None else "—",
        })
        print(f"Run logged → {cfg.run_log_path}", flush=True)
    except Exception as exc:
        print(f"Warning: could not write run log: {exc}", file=sys.stderr)

    if show_progress:
        write_progress_html(cfg, tiles, progress, start_time)

    print(f"\nFinished.  {total_rows:,} rows across "
          f"{len(remaining) - len(failed_tiles)} tiles → {cfg.tiles_dir}")

    if failed_tiles:
        print(f"Failed tiles ({len(failed_tiles)}): {failed_tiles}", file=sys.stderr)
        print("Re-run the same command to retry — already-downloaded tiles "
              "are skipped automatically.", file=sys.stderr)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """Entry point for the ``tileharvester`` command."""
    args = parse_args()

    cfg = DownloadConfig(
        environment   = args.environment,
        workers       = args.workers,
        batch_size    = args.batch_size,
        limit         = args.limit,
        job_timeout   = args.job_timeout,
        force         = args.force,
        show_progress = not args.no_progress,
        open_browser  = args.open_browser,
    )
    if args.output:
        cfg.output_root = args.output

    cfg.tiles_dir.mkdir(parents=True, exist_ok=True)

    if args.verify:
        _cmd_verify(cfg, args)
        return

    if args.add_job:
        _cmd_add_job(cfg, args)
        return

    if not cfg.query_file.is_file():
        sys.exit(f"Error: query file not found: {cfg.query_file}")

    euclid = login(cfg.environment)

    try:
        if args.delete_jobs:
            _cmd_delete_jobs(cfg, args, euclid)
            return

        if args.tile_list:
            tiles = load_tile_list(args.tile_list)
        elif args.tiles:
            tiles = args.tiles
        else:
            tiles = fetch_all_tiles(euclid)

        _cmd_download(cfg, args, euclid, tiles)

    finally:
        euclid.logout()
