"""Command-line interface for TileHarvester.

All argument parsing, command dispatch, and the top-level download loop live
here.  ``main()`` is the entry point registered in ``pyproject.toml``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

from ._config import DownloadConfig
from ._exceptions import QuotaExceeded
from ._formatting import fmt_bytes, fmt_duration
from ._manifest import already_downloaded, load_manifest, save_manifest, sha256, verify_manifest
from ._progress import mark_crashed_runs, open_run_log, update_run_log, write_progress_html
from ._tap import _delete_job, _get_conn, _wait_and_fetch, fetch_all_tiles, get_job_phase, login
from ._workers import DownloadSession, _write_parquet, download_batch, download_tile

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
        help='Delete TAP jobs on the server. Pass explicit job IDs, or one of the '
             'keywords "completed" (delete jobs for successfully downloaded tiles) '
             'or "pending" (delete jobs that were submitted but never retrieved, '
             'and clear them from the manifest so they are resubmitted on the next run).',
    )
    p.add_argument(
        "--status",
        action="store_true",
        help="Show how many tileharvester instances are currently running and exit",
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
    try:
        tiles = json.loads(path.read_text())
    except json.JSONDecodeError as exc:
        sys.exit(f"Error: {path} contains invalid JSON: {exc}")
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

    keyword = args.delete_jobs[0].lower() if len(args.delete_jobs) == 1 else None

    if keyword == "completed":
        # Jobs from successfully downloaded tiles that haven't been deleted yet.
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

    elif keyword == "pending":
        # Poll each pending job's phase so we don't delete jobs that completed
        # successfully and still have retrievable results on the server.
        pending_jids: dict[str, str] = {}   # job_id → phase
        for entry in manifest.values():
            if (isinstance(entry, dict)
                    and entry.get("status") == "pending"
                    and entry.get("job_id")):
                jid = entry["job_id"]
                if jid not in pending_jids:
                    pending_jids[jid] = ""

        if not pending_jids:
            print("No pending job IDs found in manifest.")
            return

        print(f"Polling phase for {len(pending_jids)} pending job(s)…", flush=True)
        for jid in pending_jids:
            pending_jids[jid] = get_job_phase(conn, jid)

        terminal_failed = {"ERROR", "ABORTED", "UNKNOWN", "UNREACHABLE"}
        failed_jids  = [jid for jid, ph in pending_jids.items() if ph in terminal_failed]
        done_jids    = [jid for jid, ph in pending_jids.items() if ph == "COMPLETED"]
        running_jids = [jid for jid, ph in pending_jids.items()
                        if ph not in terminal_failed and ph != "COMPLETED"]

        if done_jids:
            print(f"  {len(done_jids)} job(s) COMPLETED — re-run the download command "
                  f"to retrieve their results before deleting.")
        if running_jids:
            print(f"  {len(running_jids)} job(s) still running (QUEUED/EXECUTING/PENDING) "
                  f"— wait for them to finish or re-run to retrieve results.")
        if not failed_jids:
            print("No failed pending jobs to delete.")
            return

        n_tiles = sum(
            1 for e in manifest.values()
            if isinstance(e, dict)
            and e.get("status") == "pending"
            and e.get("job_id") in failed_jids
        )
        answer = input(
            f"About to delete {len(failed_jids)} failed job(s) covering {n_tiles} tile(s) "
            f"and clear them from the manifest (they will be resubmitted on the next run). "
            f"Continue? [y/N] "
        )
        if answer.strip().lower() != "y":
            print("Aborted.")
            return
        job_ids = failed_jids

    else:
        job_ids = args.delete_jobs

    deleted = failed = 0
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for job_id in job_ids:
        if _delete_job(conn, job_id):
            print(f"  Deleted  {job_id}")
            deleted += 1
            if keyword == "pending":
                # Remove entries so the next run resubmits rather than polling
                # a job that no longer exists on the server.
                for tile_key in job_to_tiles.get(job_id, []):
                    manifest.pop(tile_key, None)
            else:
                for tile_key in job_to_tiles.get(job_id, []):
                    manifest[tile_key]["job_deleted_at"] = now
        else:
            print(f"  Failed   {job_id}")
            failed += 1

    save_manifest(manifest, cfg.manifest_path)
    print(f"\nDeleted {deleted}/{len(job_ids)} job(s)"
          + (f"  ({failed} failed)" if failed else "") + ".")


def _recover_pending_jobs(euclid, cfg: DownloadConfig, manifest: dict) -> list[int]:
    """Poll every pending job and retrieve results for any that have completed.

    Runs before new jobs are submitted so that results from a previous
    interrupted run are not abandoned.  Failed jobs are cleared from the
    manifest so the next run resubmits them.

    Phase polling and result fetching are both parallelised — all phases are
    checked concurrently, then all completed jobs are downloaded concurrently
    using up to ``cfg.workers`` threads.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.
    cfg : DownloadConfig
        Runtime configuration (paths, timeout, worker count).
    manifest : dict
        Loaded manifest dict — updated in place; caller must save afterwards.

    Returns
    -------
    list[int]
        Tile indices successfully recovered in this call.
    """
    conn = _get_conn(euclid)

    # Collect unique pending job_ids and the tiles they cover.
    job_to_tiles: dict[str, list[int]] = {}
    for tile_key, entry in manifest.items():
        if (isinstance(entry, dict)
                and entry.get("status") == "pending"
                and entry.get("job_id")):
            job_to_tiles.setdefault(entry["job_id"], []).append(int(tile_key))

    if not job_to_tiles:
        return []

    print(f"Checking {len(job_to_tiles)} pending job(s) for completed results…",
          flush=True)

    terminal_failed = {"ERROR", "ABORTED", "UNKNOWN", "UNREACHABLE"}

    # ------------------------------------------------------------------ #
    # Step 1 — poll all phases concurrently                               #
    # ------------------------------------------------------------------ #
    phases: dict[str, str] = {}
    n_poll_workers = min(len(job_to_tiles), 16)
    with ThreadPoolExecutor(max_workers=n_poll_workers) as pool:
        future_to_jid = {
            pool.submit(get_job_phase, conn, jid): jid
            for jid in job_to_tiles
        }
        for future in as_completed(future_to_jid):
            jid = future_to_jid[future]
            phases[jid] = future.result()

    # Clear terminal-failed jobs from the manifest (sequential — fast).
    for jid, phase in phases.items():
        if phase in terminal_failed:
            tile_list = job_to_tiles[jid]
            for t in tile_list:
                if manifest.get(str(t), {}).get("job_id") == jid:
                    manifest.pop(str(t), None)
            save_manifest(manifest, cfg.manifest_path)
            print(f"  Cleared {len(tile_list)} tile(s) with failed job {jid[:20]}…",
                  flush=True)

    completed_jids = [jid for jid, phase in phases.items()
                      if phase == "COMPLETED"]
    if not completed_jids:
        return []

    # ------------------------------------------------------------------ #
    # Step 2 — fetch all completed jobs concurrently                      #
    # ------------------------------------------------------------------ #
    recovered: list[int] = []
    manifest_lock = threading.Lock()

    def _fetch_job(jid: str) -> list[int]:
        tile_list = job_to_tiles[jid]
        table, timing = _wait_and_fetch(euclid, jid,
                                        job_timeout_secs=cfg.job_timeout_secs)
        is_batch = len(tile_list) > 1
        if is_batch and "tile_index" not in table.colnames:
            raise RuntimeError(
                f"Job {jid[:20]}… has no tile_index column — cannot split "
                f"{len(tile_list)} tile(s)."
            )
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        new_entries: dict[str, dict] = {}
        for tile in tile_list:
            tile_table = table[table["tile_index"] == tile] if is_batch else table
            out_path   = cfg.tiles_dir / f"tile_{tile}.parquet"
            _write_parquet(tile_table, out_path)
            new_entries[str(tile)] = {
                "filename":      out_path.name,
                "sha256":        sha256(out_path),
                "rows":          len(tile_table),
                "columns":       len(tile_table.colnames),
                "bytes":         out_path.stat().st_size,
                "job_id":        jid,
                "downloaded_at": now,
                **timing,
            }
        with manifest_lock:
            manifest.update(new_entries)
            save_manifest(manifest, cfg.manifest_path)
        return tile_list

    n_fetch_workers = min(len(completed_jids), cfg.workers)
    with ThreadPoolExecutor(max_workers=n_fetch_workers) as pool:
        future_to_jid = {
            pool.submit(_fetch_job, jid): jid
            for jid in completed_jids
        }
        for future in as_completed(future_to_jid):
            jid = future_to_jid[future]
            try:
                tiles = future.result()
                recovered.extend(tiles)
                print(f"  Recovered {len(tiles)} tile(s) from completed job {jid[:20]}…",
                      flush=True)
            except Exception as exc:
                print(f"  Could not retrieve completed job {jid[:20]}…: {exc}",
                      flush=True)

    return recovered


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

    start_time    = datetime.now(timezone.utc)
    show_progress = not args.no_progress
    batch_size    = max(1, args.batch_size)

    # Mark any orphaned "running" entries from crashed previous runs, then
    # write an initial entry immediately so this run is recorded even if it
    # crashes before reaching the normal log-write at the end.
    n_crashed = mark_crashed_runs(cfg)
    if n_crashed:
        print(f"Marked {n_crashed} previously crashed run(s) in the log.", flush=True)
    run_key = open_run_log(cfg, {
        "run_started_at":  start_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "status":          "running",
        "pid":             os.getpid(),
        "environment":     cfg.environment,
        "workers":         args.workers,
        "batch_size":      batch_size,
        "limit":           cfg.limit,
        "tiles_requested": len(tiles),
    })

    manifest = load_manifest(cfg.manifest_path)

    # When forcing re-download, clear manifest entries so old job IDs are not
    # reused and fresh queries are submitted instead of polling (possibly
    # expired) previous jobs.
    if args.force:
        for tile in remaining:
            manifest.pop(str(tile), None)
        save_manifest(manifest, cfg.manifest_path)

    # Pre-flight: retrieve results for any pending jobs that completed between
    # runs before submitting new ones.
    recovered: list[int] = []
    if not args.force:
        recovered = _recover_pending_jobs(euclid, cfg, manifest)
        if recovered:
            remaining = [t for t in remaining if t not in set(recovered)]
            if remaining:
                print(f"Recovered {len(recovered)} tile(s); "
                      f"{len(remaining)} tile(s) still to download.")
            else:
                print(f"Recovered {len(recovered)} tile(s) — nothing left to submit.")

    # Compute chunks from the final remaining list (after recovery).
    if remaining:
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
    else:
        chunks = []
        n_workers = 0

    if show_progress:
        progress: dict | None = {t: {"status": "skipped"} for t in tiles
                                  if t not in remaining and t not in set(recovered)}
        for t in recovered:
            progress[t] = {"status": "completed", **manifest.get(str(t), {})}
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
    quota_hit       = False

    with ThreadPoolExecutor(max_workers=max(n_workers, 1)) as pool:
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
                            progress_snap = dict(progress)
                        else:
                            progress_snap = None
                    if progress_snap is not None:
                        write_progress_html(cfg, tiles, progress_snap, start_time)
                    print(f"{prefix}  {batch_rows:,} rows"
                          f"  (total so far: {total_rows:,})", flush=True)
                except QuotaExceeded as exc:
                    print(f"\n{exc}", file=sys.stderr, flush=True)
                    for f in futures:
                        f.cancel()
                    failed_tiles.extend(chunk)
                    quota_hit = True
                    break
                except Exception as exc:
                    if show_progress:
                        with session.manifest_lock:
                            for tile in chunk:
                                progress[tile] = {"status": "failed", "error": str(exc)}
                            progress_snap = dict(progress)
                        write_progress_html(cfg, tiles, progress_snap, start_time)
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
                            progress_snap = dict(progress)
                        else:
                            progress_snap = None
                    if progress_snap is not None:
                        write_progress_html(cfg, tiles, progress_snap, start_time)
                    print(f"{prefix}  {n:,} rows  sha256={meta['sha256'][:12]}…"
                          f"  (total so far: {total_rows:,})", flush=True)
                except QuotaExceeded as exc:
                    print(f"\n{exc}", file=sys.stderr, flush=True)
                    for f in futures_single:
                        f.cancel()
                    failed_tiles.append(tile)
                    quota_hit = True
                    break
                except Exception as exc:
                    if show_progress:
                        with session.manifest_lock:
                            progress[tile] = {"status": "failed", "error": str(exc)}
                            progress_snap = dict(progress)
                        write_progress_html(cfg, tiles, progress_snap, start_time)
                    print(f"{prefix}  FAILED — {exc}", file=sys.stderr, flush=True)
                    failed_tiles.append(tile)

    if quota_hit:
        _run_end      = datetime.now(timezone.utc)
        _runtime_secs = round((_run_end - start_time).total_seconds(), 1)
        update_run_log(cfg, run_key, {
            "status":          "failed",
            "run_finished_at": _run_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "runtime_secs":    _runtime_secs,
            "runtime":         fmt_duration(_runtime_secs),
            "tiles_completed": 0,
            "tiles_recovered": len(recovered),
            "tiles_skipped":   skipped,
            "tiles_failed":    len(failed_tiles),
            "total_rows":      total_rows,
        })
        sys.exit(1)

    # Run log — update the initial entry with final stats.
    run_end      = datetime.now(timezone.utc)
    runtime_secs = round((run_end - start_time).total_seconds(), 1)
    manifest_now = load_manifest(cfg.manifest_path)

    run_jobs: dict[str, float] = {}
    run_bytes: int = 0
    for tile in remaining + recovered:
        e   = manifest_now.get(str(tile), {})
        jid = e.get("job_id")
        dur = e.get("job_duration_secs")
        if jid and dur is not None and jid not in run_jobs:
            run_jobs[jid] = dur
        if e.get("filename"):
            run_bytes += e.get("bytes", 0)

    n_run_jobs = len(run_jobs)
    avg_q_secs = sum(run_jobs.values()) / n_run_jobs if n_run_jobs else None
    tiles_completed = len(remaining) - len(failed_tiles) + len(recovered)

    try:
        update_run_log(cfg, run_key, {
            "status":          "completed",
            "run_finished_at": run_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "runtime_secs":    runtime_secs,
            "runtime":         fmt_duration(runtime_secs),
            "tiles_completed": tiles_completed,
            "tiles_recovered": len(recovered),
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
          f"{tiles_completed} tiles → {cfg.tiles_dir}")

    if failed_tiles:
        print(f"Failed tiles ({len(failed_tiles)}): {failed_tiles}", file=sys.stderr)
        print("Re-run the same command to retry — already-downloaded tiles "
              "are skipped automatically.", file=sys.stderr)


# ---------------------------------------------------------------------------
# Status
# ---------------------------------------------------------------------------

def _cmd_status(cfg: DownloadConfig) -> None:
    """Print how many tileharvester instances are currently running and exit."""
    if not cfg.run_log_path.exists():
        print("No run log found — tileharvester has not been run yet.")
        return

    try:
        entries = json.loads(cfg.run_log_path.read_text())
    except Exception as exc:
        sys.exit(f"Error reading run log: {exc}")

    def _pid_alive(pid: int | None) -> bool:
        if pid is None:
            return False
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True   # process exists but we can't signal it

    running, orphaned = [], []
    for e in entries:
        if e.get("status") == "running":
            (running if _pid_alive(e.get("pid")) else orphaned).append(e)

    if running:
        n = len(running)
        print(f"{n} instance{'s' if n != 1 else ''} of tileharvester currently running:")
        for e in running:
            print(f"  PID {e.get('pid', '?'):<8} "
                  f"started {e.get('run_started_at', '?')}  "
                  f"env={e.get('environment', '?')}  "
                  f"{e.get('tiles_requested', '?')} tile(s) requested")
    else:
        print("No instances of tileharvester are currently running.")

    if orphaned:
        n = len(orphaned)
        print(f"\n{n} run log entr{'ies' if n != 1 else 'y'} still marked 'running' "
              f"but the process is gone — will be marked 'crashed' on the next run.")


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

    if args.status:
        _cmd_status(cfg)
        return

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
