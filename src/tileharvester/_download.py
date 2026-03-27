"""Download the Euclid DR1 weak lensing catalogue tile by tile into Parquet files.

Each tile is saved as output/tiles/tile_<tile_index>.parquet.
The tiles/ directory is the dataset — no merge step is needed.
Query it with pyarrow, polars, or dask as a partitioned dataset:

    import pyarrow.dataset as ds
    data = ds.dataset("output/tiles/", format="parquet")
    table = data.to_table(columns=["she_lensmc_ra", "she_lensmc_dec"])

Usage examples
--------------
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

import argparse
import getpass
import gzip
import hashlib
import io
import json
import string
import sys
import threading
import time
import webbrowser
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from importlib.resources import files as _pkg_files
from pathlib import Path
from urllib.parse import urlencode

import astropy.table
from astroquery.esa.euclid.core import EuclidClass


class _JobTimedOut(Exception):
    """Raised when a TAP job exceeds the configured wall-clock wait limit."""


_DATADIR               = _pkg_files("tileharvester").joinpath("data")
QUERY_FILE              = _DATADIR.joinpath("query.sql")
PROGRESS_TEMPLATE_PATH  = _DATADIR.joinpath("progress_template.html")
TILES_DIR               = Path.cwd() / "output" / "tiles"
MANIFEST_PATH           = TILES_DIR / "manifest.json"
PROGRESS_PATH           = TILES_DIR.parent / "download_progress.html"
RUN_LOG_PATH            = TILES_DIR.parent / "run_log.json"

TILES_QUERY = """
SELECT DISTINCT tile_index
FROM catalogue.mer_catalogue_wide_survey
ORDER BY tile_index
"""


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------

def parse_args():
    """Parse command-line arguments.

    Returns
    -------
    argparse.Namespace
        Parsed argument values.
    """
    p = argparse.ArgumentParser(
        description="Download Euclid DR1 lensing catalogue tile by tile into Parquet.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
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
# Auth
# ---------------------------------------------------------------------------

def login(environment: str) -> EuclidClass:
    """Authenticate with the Euclid TAP service.

    Parameters
    ----------
    environment : str
        Euclid TAP environment name (e.g. ``"IDR"``).

    Returns
    -------
    EuclidClass
        Authenticated Euclid client instance.
    """
    username = input("Username: ")
    password = getpass.getpass("Password: ")
    euclid = EuclidClass(environment=environment)
    euclid.login(user=username, password=password)
    return euclid


# ---------------------------------------------------------------------------
# Tile management
# ---------------------------------------------------------------------------

def fetch_all_tiles(euclid: EuclidClass) -> list[int]:
    """Retrieve the full list of tile indices from the TAP server.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.

    Returns
    -------
    list[int]
        Sorted list of all tile indices in the survey.
    """
    print("Fetching tile list...", flush=True)
    job = euclid.launch_job_async(TILES_QUERY)
    tiles = job.get_results()["tile_index"].tolist()
    print(f"  Found {len(tiles)} tiles.")
    return tiles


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


def already_downloaded() -> set[int]:
    """Return tile indices that already have a Parquet file on disk.

    Returns
    -------
    set[int]
        Tile indices with an existing ``tile_<index>.parquet`` file.
    """
    ids = set()
    for f in TILES_DIR.glob("tile_*.parquet"):
        try:
            ids.add(int(f.stem.split("_")[1]))
        except (IndexError, ValueError):
            pass
    return ids


# ---------------------------------------------------------------------------
# Manifest helpers
# ---------------------------------------------------------------------------

def sha256(path: Path) -> str:
    """Compute the SHA-256 checksum of a file.

    Parameters
    ----------
    path : Path
        Path to the file to checksum.

    Returns
    -------
    str
        Lowercase hexadecimal SHA-256 digest.
    """
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_manifest() -> dict:
    """Load the download manifest from disk.

    Returns
    -------
    dict
        Manifest dictionary keyed by tile index string, or an empty dict if
        the manifest file does not exist.
    """
    if MANIFEST_PATH.exists():
        return json.loads(MANIFEST_PATH.read_text())
    return {}


def save_manifest(manifest: dict) -> None:
    """Write the download manifest to disk as JSON.

    Parameters
    ----------
    manifest : dict
        Manifest dictionary to serialise.
    """
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2, sort_keys=True))


def verify_manifest(
    verbose: bool = False,
    tiles:   list[int] | None = None,
) -> None:
    """Check tiles in the manifest against their stored SHA-256 checksums.

    By default checks every entry in the manifest.  Pass ``tiles`` to
    restrict the report to a specific list — tiles from that list that are
    not in the manifest at all are counted as *not downloaded*.

    By default prints only a summary; pass ``verbose=True`` to also print
    one line per tile.

    Parameters
    ----------
    verbose : bool, optional
        If ``True``, print a line for every tile in addition to the summary
        (default: ``False``).
    tiles : list[int] or None, optional
        If provided, verify only these tile indices and report any that are
        absent from the manifest as *not downloaded* (default: ``None``,
        meaning all manifest entries).
    """
    manifest = load_manifest()

    if tiles is not None:
        print(f"Verifying {len(tiles)} tile(s) from supplied list…")
        items = [(str(t), manifest.get(str(t))) for t in sorted(tiles)]
    else:
        if not manifest:
            print("Manifest is empty — nothing to verify.")
            return
        items = [(k, v) for k, v in sorted(manifest.items(), key=lambda x: int(x[0]))]

    counts: dict[str, int] = {
        "ok": 0, "changed": 0, "missing": 0, "pending": 0, "not_downloaded": 0,
    }

    for tile_id, entry in items:
        if entry is None:
            counts["not_downloaded"] += 1
            if verbose:
                print(f"  NOT DL    tile {tile_id}")
            continue
        if entry.get("status") == "pending":
            counts["pending"] += 1
            if verbose:
                print(f"  PENDING   tile {tile_id}  job_id={entry.get('job_id')}")
            continue
        path = TILES_DIR / entry["filename"]
        if not path.exists():
            counts["missing"] += 1
            if verbose:
                print(f"  MISSING   tile {tile_id}  ({entry['filename']})")
            continue
        actual = sha256(path)
        if actual == entry["sha256"]:
            counts["ok"] += 1
            if verbose:
                print(f"  OK        tile {tile_id}  downloaded {entry['downloaded_at']}")
        else:
            counts["changed"] += 1
            if verbose:
                print(f"  CHANGED   tile {tile_id}  expected {entry['sha256'][:12]}…  "
                      f"got {actual[:12]}…")

    total = len(items)
    rows = [
        ("OK",             counts["ok"]),
        ("Changed",        counts["changed"]),
        ("Missing",        counts["missing"]),
        ("Pending",        counts["pending"]),
        ("Not downloaded", counts["not_downloaded"]),
    ]
    lines = [f"  {lbl:<16}{val:>6}" for lbl, val in rows
             if val > 0 or tiles is not None]
    print("\n" + "\n".join(lines))
    print(f"  {'─'*22}")
    print(f"  {'Total':<16}{total:>6}")


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------

def fmt_bytes(n: int) -> str:
    """Format a byte count as a human-readable string.

    Parameters
    ----------
    n : int
        Number of bytes.

    Returns
    -------
    str
        Human-readable size string (e.g. ``"1.4 MB"``).
    """
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


def _fmt_duration(secs: float) -> str:
    """Format a duration in seconds as a human-readable string.

    Parameters
    ----------
    secs : float
        Duration in seconds.

    Returns
    -------
    str
        Formatted string such as ``"2h 05m 30s"``, ``"5m 02s"``, or ``"45s"``.
    """
    s = int(secs)
    h, rem = divmod(s, 3600)
    m, s   = divmod(rem, 60)
    if h:
        return f"{h}h {m:02d}m {s:02d}s"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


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
# Run log
# ---------------------------------------------------------------------------

def _append_run_log(entry: dict) -> None:
    """Append a run-summary entry to the JSON run log file.

    The log is a JSON array stored at ``output/run_log.json``.  Each element
    records the configuration and outcome of one invocation.

    Parameters
    ----------
    entry : dict
        Run summary dict to append (must be JSON-serialisable).
    """
    if RUN_LOG_PATH.exists():
        entries = json.loads(RUN_LOG_PATH.read_text())
    else:
        entries = []
    entries.append(entry)
    RUN_LOG_PATH.write_text(json.dumps(entries, indent=2))


# ---------------------------------------------------------------------------
# Progress HTML
# ---------------------------------------------------------------------------

def _status_colour(status: str) -> tuple[str, str]:
    """Return background and foreground hex colours for a tile status badge.

    Parameters
    ----------
    status : str
        Tile download status string (e.g. ``"queued"``, ``"completed"``).

    Returns
    -------
    tuple[str, str]
        ``(background_colour, foreground_colour)`` as CSS hex strings.
    """
    return {
        "queued":      ("#6b7280", "#fff"),
        "submitted":   ("#f59e0b", "#000"),
        "retrieving":  ("#3b82f6", "#fff"),
        "completed":   ("#22c55e", "#000"),
        "failed":      ("#ef4444", "#fff"),
        "skipped":     ("#374151", "#9ca3af"),
    }.get(status, ("#6b7280", "#fff"))


def write_progress_html(
    all_tiles:  list[int],
    progress:   dict,
    start_time: datetime,
) -> None:
    """Render the download progress page and write it to ``PROGRESS_PATH``.

    Loads the bundled HTML template and substitutes all dynamic values before
    writing the output file.  The page includes a ``<meta refresh>`` tag while
    downloads are active and omits it once all tiles have finished.

    Parameters
    ----------
    all_tiles : list[int]
        Complete ordered list of tile indices for this session (including
        skipped tiles).
    progress : dict
        Mapping from tile index to a status dict with keys such as
        ``"status"``, ``"rows"``, ``"bytes"``, ``"job_id"``,
        ``"downloaded_at"``, and ``"error"``.
    start_time : datetime
        UTC timestamp when the download session began.
    """
    n_total     = len(all_tiles)
    n_completed = sum(1 for t in all_tiles if progress.get(t, {}).get("status") == "completed")
    n_failed    = sum(1 for t in all_tiles if progress.get(t, {}).get("status") == "failed")
    n_skipped   = sum(1 for t in all_tiles if progress.get(t, {}).get("status") == "skipped")
    n_active    = n_total - n_completed - n_failed - n_skipped
    n_done      = n_completed + n_failed + n_skipped
    pct         = int(100 * (n_completed + n_skipped) / n_total) if n_total else 0
    finished    = n_done == n_total
    manifest_data = load_manifest()
    total_bytes   = 0
    for tile in all_tiles:
        p      = progress.get(tile, {})
        status = p.get("status") if isinstance(p, dict) else ""
        if status == "completed":
            total_bytes += p.get("bytes", 0)
        elif status == "skipped":
            total_bytes += manifest_data.get(str(tile), {}).get("bytes", 0)
    total_size = fmt_bytes(total_bytes) if total_bytes else "—"

    # Average server query time — count each unique job_id only once so batch
    # jobs (shared job_id across tiles) are not double-counted.
    seen_jobs  = {}   # job_id → duration_secs
    for entry in manifest_data.values():
        jid = entry.get("job_id")
        dur = entry.get("job_duration_secs")
        if jid and dur is not None and jid not in seen_jobs:
            seen_jobs[jid] = dur
    n_jobs         = len(seen_jobs)
    avg_secs       = sum(seen_jobs.values()) / n_jobs if n_jobs else 0.0
    avg_query_time = _fmt_duration(avg_secs) if n_jobs else "—"

    elapsed = str(datetime.now(timezone.utc) - start_time).split(".")[0]

    refresh_meta   = "" if finished else '<meta http-equiv="refresh" content="3">'
    finished_badge = (" &nbsp;·&nbsp; <strong style='color:#22c55e'>complete</strong>"
                      if finished else "")

    rows = []
    for tile in all_tiles:
        p       = progress.get(tile, {"status": "queued"})
        status  = p.get("status", "queued")
        bg, fg  = _status_colour(status)
        n_rows  = f"{p['rows']:,}" if "rows" in p else "—"
        size    = fmt_bytes(p["bytes"]) if "bytes" in p else "—"
        job_id  = p.get("job_id", "")
        job_lbl = (job_id[:12] + "…") if job_id else "—"
        detail  = p.get("downloaded_at") or p.get("error") or ""
        rows.append(
            f'\n    <tr data-status="{status}">'
            f'<td class="mono">{tile}</td>'
            f'<td><span class="badge" style="background:{bg};color:{fg}">{status}</span></td>'
            f'<td class="num">{n_rows}</td>'
            f'<td class="num">{size}</td>'
            f'<td class="mono small" title="{job_id}">{job_lbl}</td>'
            f'<td class="small">{detail}</td>'
            f'</tr>'
        )

    # Build run log rows (newest first).
    log_rows: list[str] = []
    if RUN_LOG_PATH.exists():
        try:
            for e in reversed(json.loads(RUN_LOG_PATH.read_text())):
                n_fail     = e.get("tiles_failed", 0)
                fail_style = ' style="color:#ef4444"' if n_fail else ""
                total_rows_str = f"{e['total_rows']:,}" if "total_rows" in e else "—"
                log_rows.append(
                    f"<tr>"
                    f'<td class="mono small">{e.get("run_started_at", "—")}</td>'
                    f'<td class="num">{e.get("runtime", "—")}</td>'
                    f'<td class="num">{e.get("environment", "—")}</td>'
                    f'<td class="num">{e.get("tiles_requested", "—")}</td>'
                    f'<td class="num" style="color:#22c55e">{e.get("tiles_completed", "—")}</td>'
                    f'<td class="num" style="color:#6b7280">{e.get("tiles_skipped", "—")}</td>'
                    f'<td class="num"{fail_style}>{n_fail}</td>'
                    f'<td class="num">{total_rows_str}</td>'
                    f'<td class="num">{e.get("total_size", "—")}</td>'
                    f'<td class="num">{e.get("workers", "—")} w / {e.get("batch_size", "—")} b</td>'
                    f'<td class="num">{e.get("avg_query_time", "—")}</td>'
                    "</tr>"
                )
        except Exception:
            pass
    log_html = (
        "".join(log_rows)
        if log_rows
        else '<tr><td colspan="11" class="empty-msg">No runs recorded yet.</td></tr>'
    )

    template = string.Template(PROGRESS_TEMPLATE_PATH.read_text())
    html = template.substitute(
        refresh_meta          = refresh_meta,
        pct                   = pct,
        start_time_str        = start_time.strftime("%Y-%m-%d %H:%M:%S UTC"),
        elapsed               = elapsed,
        finished_badge        = finished_badge,
        n_total               = n_total,
        n_completed           = n_completed,
        n_active              = n_active,
        n_failed              = n_failed,
        n_skipped             = n_skipped,
        total_size            = total_size,
        avg_query_time        = avg_query_time,
        rows_html             = "".join(rows),
        log_html              = log_html,
    )
    PROGRESS_PATH.write_text(html)


# ---------------------------------------------------------------------------
# Query building
# ---------------------------------------------------------------------------

def build_query(
    sql_template: str,
    tile_indices: int | list[int],
    limit:        int | None,
) -> str:
    """Inject tile index/indices and optional row limit into the SQL template.

    Parameters
    ----------
    sql_template : str
        ADQL query template containing ``{limit_clause}`` and
        ``{tile_filter}`` placeholders.
    tile_indices : int or list[int]
        Single tile index or list of tile indices to filter on.  A list
        produces an ``IN (...)`` clause, enabling batch queries.
    limit : int or None
        Maximum number of rows to return, or ``None`` for no limit.

    Returns
    -------
    str
        Complete ADQL query string ready for submission.
    """
    limit_clause = f"TOP {limit}" if limit else ""
    if isinstance(tile_indices, list):
        id_list     = ", ".join(str(t) for t in tile_indices)
        tile_filter = f"AND mer_cat.tile_index IN ({id_list})"
    else:
        tile_filter = f"AND mer_cat.tile_index = {tile_indices}"
    return sql_template.format(limit_clause=limit_clause, tile_filter=tile_filter)


# ---------------------------------------------------------------------------
# Robust job submission
# ---------------------------------------------------------------------------

def _submit_job_direct(euclid: EuclidClass, query: str, job_name: str) -> str:
    """Submit an async TAP job and return the server-assigned job ID.

    Bypasses ``launch_job_async``, which swallows SSL errors and returns
    ``None``.  Instead, a POST is made directly via the connection handler
    and the job ID is read from the ``Location`` response header immediately
    after the server acknowledges the request — before any further round trips
    that could fail.  The job is then started with a separate ``PHASE=RUN``
    POST.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.
    query : str
        ADQL query string to submit.
    job_name : str
        Human-readable label for the job (visible on the ESA SAS portal).

    Returns
    -------
    str
        Server-assigned job ID.

    Raises
    ------
    RuntimeError
        If the server returns no ``Location`` header, or if the
        ``PHASE=RUN`` request fails.
    """
    conn = euclid._Tap__connHandler

    args = {
        "REQUEST": "doQuery",
        "LANG":    "ADQL",
        "FORMAT":  "votable",
        "QUERY":   query,
        "jobname": job_name,
    }
    response = conn.execute_tappost(subcontext="async", data=urlencode(args))
    headers  = dict(response.getheaders())
    location = headers.get("location") or headers.get("Location")
    if not location:
        raise RuntimeError(
            f"Job creation returned HTTP {response.status} with no Location header"
        )
    job_id = location.rsplit("/", 1)[-1]

    # Start the job.  If this POST fails the job stays PENDING on the server;
    # the saved job ID lets the next run recover without resubmitting.
    try:
        conn.execute_tappost(
            subcontext=f"async/{job_id}/phase",
            data=urlencode({"PHASE": "RUN"}),
        )
    except Exception as exc:
        raise RuntimeError(
            f"Job {job_id} was created but could not be started: {exc}. "
            f"Start it manually on ESA SAS or add the ID with --add-job."
        ) from exc

    return job_id


# ---------------------------------------------------------------------------
# Result polling and fetch
# ---------------------------------------------------------------------------

def _fetch_job_timing(conn, job_id: str) -> dict:
    """Retrieve start/end timestamps from the UWS job record.

    GETs ``async/{job_id}`` after the job reaches ``COMPLETED`` and parses
    the XML for ``startTime`` and ``endTime``.

    Parameters
    ----------
    conn : object
        The low-level TAP connection handler.
    job_id : str
        Server-assigned job ID.

    Returns
    -------
    dict
        Keys ``job_start``, ``job_end``, and ``job_duration_secs``.
        Empty dict on any failure.
    """
    try:
        response = conn.execute_tapget(f"async/{job_id}")
        root     = ET.fromstring(response.read())
        times: dict[str, str] = {}
        for elem in root.iter():
            tag = elem.tag.split("}")[-1] if "}" in elem.tag else elem.tag
            if tag in ("startTime", "endTime") and elem.text:
                times[tag] = elem.text.strip()
        if "startTime" in times and "endTime" in times:
            start    = datetime.fromisoformat(times["startTime"].replace("Z", "+00:00"))
            end      = datetime.fromisoformat(times["endTime"].replace("Z", "+00:00"))
            duration = (end - start).total_seconds()
            return {
                "job_start":         times["startTime"],
                "job_end":           times["endTime"],
                "job_duration_secs": round(duration, 1),
            }
    except Exception:
        pass
    return {}


def _wait_and_fetch(
    euclid:           EuclidClass,
    job_id:           str,
    poll_interval:    int = 10,
    max_retries:      int = 5,
    job_timeout_secs: int = 3600,
) -> tuple[astropy.table.Table, dict]:
    """Poll the job phase until ``COMPLETED``, then fetch and return results.

    Both the phase poll and the result download are retried with exponential
    backoff on transient SSL or connection errors.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.
    job_id : str
        Server-assigned job ID to poll and retrieve.
    poll_interval : int, optional
        Seconds to wait between phase polls (default: 10).
    max_retries : int, optional
        Maximum retry attempts for transient connection errors (default: 5).
    job_timeout_secs : int, optional
        Maximum wall-clock seconds before raising ``_JobTimedOut``
        (default: 3600).

    Returns
    -------
    tuple[astropy.table.Table, dict]
        ``(table, timing)`` where ``timing`` contains ``job_start``,
        ``job_end``, and ``job_duration_secs`` (empty dict if unavailable).

    Raises
    ------
    _JobTimedOut
        If the job has not completed within ``job_timeout_secs``.
    RuntimeError
        If the job ends in a terminal error phase, or all retries are
        exhausted.
    """
    conn         = euclid._Tap__connHandler
    retry_delays = [5, 10, 20, 40, 60]
    deadline     = time.monotonic() + job_timeout_secs

    while True:
        if time.monotonic() > deadline:
            raise _JobTimedOut(
                f"Job {job_id} has not completed after "
                f"{job_timeout_secs // 60} minutes — it may have been "
                f"deleted on the server.  Job ID cleared from manifest; "
                f"resubmit by re-running the same command."
            )

        for attempt in range(max_retries):
            try:
                response = conn.execute_tapget(f"async/{job_id}/phase")
                phase    = response.read().decode("utf-8").strip().upper()
                break
            except Exception as exc:
                if attempt == max_retries - 1:
                    raise
                wait = retry_delays[min(attempt, len(retry_delays) - 1)]
                print(f"  Phase poll failed ({exc}); retrying in {wait}s…", flush=True)
                time.sleep(wait)

        if phase == "COMPLETED":
            break
        if phase in ("ERROR", "ABORTED", "UNKNOWN"):
            raise RuntimeError(f"Job {job_id} ended with phase {phase}")
        time.sleep(poll_interval)

    for attempt in range(max_retries):
        try:
            response = conn.execute_tapget(f"async/{job_id}/results/result")
            if response.status != 200:
                raise RuntimeError(
                    f"Results endpoint returned HTTP {response.status} for job {job_id}"
                )
            raw = response.read()
            break
        except Exception as exc:
            if attempt == max_retries - 1:
                raise
            wait = retry_delays[min(attempt, len(retry_delays) - 1)]
            print(f"  Result fetch failed ({exc}); retrying in {wait}s…", flush=True)
            time.sleep(wait)

    try:
        data = gzip.decompress(raw)
    except OSError:
        data = raw

    content_type = dict(response.getheaders()).get("Content-Type", "")
    fmt   = "csv" if "csv" in content_type else "votable"
    table = astropy.table.Table.read(io.BytesIO(data), format=fmt)
    timing = _fetch_job_timing(conn, job_id)
    return table, timing


# ---------------------------------------------------------------------------
# Per-tile download worker
# ---------------------------------------------------------------------------

def download_tile(
    euclid:           EuclidClass,
    sql_template:     str,
    tile_index:       int,
    limit:            int | None,
    launch_lock:      threading.Lock,
    manifest_lock:    threading.Lock,
    manifest:         dict,
    progress:         dict | None,
    all_tiles:        list[int],
    start_time:       datetime,
    job_timeout_secs: int = 3600,
) -> tuple[int, dict]:
    """Download one tile and write it to ``output/tiles/tile_<index>.parquet``.

    If a manifest entry with a ``job_id`` already exists for this tile (from
    a previous run that submitted a job but lost the connection before
    downloading results), the saved ID is reused and no new query is
    submitted.

    The ``launch_lock`` serialises job submission to avoid HTTP session
    races; result polling runs concurrently across threads.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.
    sql_template : str
        ADQL query template string.
    tile_index : int
        Index of the tile to download.
    limit : int or None
        Maximum rows to fetch per tile, or ``None`` for no limit.
    launch_lock : threading.Lock
        Shared lock that serialises calls to ``_submit_job_direct``.
    manifest_lock : threading.Lock
        Shared lock that serialises manifest reads/writes and progress
        HTML updates.
    manifest : dict
        Shared manifest dict (pre-loaded; updated in place).
    progress : dict or None
        Shared progress dict for HTML rendering, or ``None`` if disabled.
    all_tiles : list[int]
        Complete ordered tile list for this session.
    start_time : datetime
        UTC session start timestamp.
    job_timeout_secs : int, optional
        Forwarded to ``_wait_and_fetch`` (default: 3600).

    Returns
    -------
    tuple[int, dict]
        ``(n_rows, metadata)`` where ``metadata`` is ready to store in the
        manifest.
    """
    out_path = TILES_DIR / f"tile_{tile_index}.parquet"
    query    = build_query(sql_template, tile_index, limit)
    tile_key = str(tile_index)
    suffix   = f"top{limit}" if limit else "all"
    job_name = f"tile-{tile_index}-{suffix}"

    with manifest_lock:
        saved_job_id = manifest.get(tile_key, {}).get("job_id")

    def _update(status: str, **kwargs) -> None:
        with manifest_lock:
            if progress is not None:
                progress[tile_index] = {"status": status, **kwargs}
                write_progress_html(all_tiles, progress, start_time)

    if saved_job_id:
        print(f"  Reusing job {saved_job_id} for tile {tile_index}; "
              f"retrieving results…", flush=True)
        _update("retrieving", job_id=saved_job_id)
    else:
        with launch_lock:
            saved_job_id = _submit_job_direct(euclid, query, job_name)

        with manifest_lock:
            manifest[tile_key] = {"status": "pending", "job_id": saved_job_id}
            save_manifest(manifest)
        _update("submitted", job_id=saved_job_id)
        print(f"  Submitted job {saved_job_id} for tile {tile_index}", flush=True)

    try:
        table, timing = _wait_and_fetch(euclid, saved_job_id,
                                        job_timeout_secs=job_timeout_secs)
    except _JobTimedOut as exc:
        with manifest_lock:
            if manifest.get(tile_key, {}).get("status") == "pending":
                manifest.pop(tile_key, None)
                save_manifest(manifest)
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
    euclid:           EuclidClass,
    sql_template:     str,
    tile_indices:     list[int],
    limit:            int | None,
    launch_lock:      threading.Lock,
    manifest_lock:    threading.Lock,
    manifest:         dict,
    progress:         dict | None,
    all_tiles:        list[int],
    start_time:       datetime,
    job_timeout_secs: int = 3600,
    batch_num:        int = 0,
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
    euclid : EuclidClass
        Authenticated Euclid client instance.
    sql_template : str
        ADQL query template string.
    tile_indices : list[int]
        Tile indices to include in the batch.
    limit : int or None
        Maximum total rows to fetch, or ``None`` for no limit.
    launch_lock : threading.Lock
        Shared lock that serialises calls to ``_submit_job_direct``.
    manifest_lock : threading.Lock
        Shared lock that serialises manifest reads/writes and progress
        HTML updates.
    manifest : dict
        Shared manifest dict (pre-loaded; updated in place).
    progress : dict or None
        Shared progress dict for HTML rendering, or ``None`` if disabled.
    all_tiles : list[int]
        Complete ordered tile list for this session.
    start_time : datetime
        UTC session start timestamp.
    job_timeout_secs : int, optional
        Forwarded to ``_wait_and_fetch`` (default: 3600).
    batch_num : int, optional
        1-based batch sequence number used in the job name (default: 0,
        meaning no number prefix).

    Returns
    -------
    dict[int, tuple[int, dict]]
        Mapping of ``tile_index → (n_rows, metadata)`` for every tile in
        the batch.
    """
    query    = build_query(sql_template, tile_indices, limit)
    suffix   = f"top{limit}" if limit else "all"
    num_pfx  = f"{batch_num}-" if batch_num else ""
    job_name = f"batch-{num_pfx}{len(tile_indices)}tiles-{suffix}"
    leader   = str(tile_indices[0])

    with manifest_lock:
        leader_entry = manifest.get(leader, {})
        if (leader_entry.get("status") == "pending"
                and leader_entry.get("job_id")
                and sorted(leader_entry.get("batch_tiles", [])) == sorted(tile_indices)):
            saved_job_id = leader_entry["job_id"]
        else:
            saved_job_id = None

    def _update_all(status: str, **kwargs) -> None:
        with manifest_lock:
            if progress is not None:
                for t in tile_indices:
                    progress[t] = {"status": status, **kwargs}
                write_progress_html(all_tiles, progress, start_time)

    if saved_job_id:
        print(f"  Reusing job {saved_job_id} for batch of "
              f"{len(tile_indices)} tiles; retrieving results…", flush=True)
        _update_all("retrieving", job_id=saved_job_id)
    else:
        with launch_lock:
            saved_job_id = _submit_job_direct(euclid, query, job_name)

        with manifest_lock:
            for t in tile_indices:
                manifest[str(t)] = {
                    "status":      "pending",
                    "job_id":      saved_job_id,
                    "batch_tiles": tile_indices,
                }
            save_manifest(manifest)
        _update_all("submitted", job_id=saved_job_id)
        print(f"  Submitted batch job {saved_job_id} for "
              f"{len(tile_indices)} tiles", flush=True)

    try:
        table, timing = _wait_and_fetch(euclid, saved_job_id,
                                        job_timeout_secs=job_timeout_secs)
    except _JobTimedOut as exc:
        with manifest_lock:
            for t in tile_indices:
                if manifest.get(str(t), {}).get("status") == "pending":
                    manifest.pop(str(t), None)
            save_manifest(manifest)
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
        out_path   = TILES_DIR / f"tile_{tile}.parquet"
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


# ---------------------------------------------------------------------------
# Job deletion
# ---------------------------------------------------------------------------

def _delete_job(conn, job_id: str) -> bool:
    """Send a UWS DELETE action for a single async TAP job.

    Uses the UWS ``ACTION=DELETE`` POST which is supported by all
    UWS-compliant servers, including ESA SAS.

    Parameters
    ----------
    conn : object
        The low-level TAP connection handler.
    job_id : str
        Server-assigned job ID to delete.

    Returns
    -------
    bool
        ``True`` if the server acknowledged the deletion (HTTP 200/204/303).
    """
    try:
        response = conn.execute_tappost(
            subcontext=f"async/{job_id}",
            data=urlencode({"ACTION": "DELETE"}),
        )
        return response.status in (200, 204, 303)
    except Exception as exc:
        print(f"  Error deleting {job_id}: {exc}", file=sys.stderr)
        return False


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    """Entry point for the tileharvester CLI."""
    args = parse_args()

    if args.verify:
        tiles = None
        if args.tile_list:
            tiles = load_tile_list(args.tile_list)
        elif args.tiles:
            tiles = args.tiles
        verify_manifest(verbose=args.verbose, tiles=tiles)
        return

    if args.add_job:
        tile_index, job_id = int(args.add_job[0]), args.add_job[1]
        TILES_DIR.mkdir(parents=True, exist_ok=True)
        manifest = load_manifest()
        existing = manifest.get(str(tile_index))
        if existing and existing.get("status") != "pending":
            print(f"Tile {tile_index} already has a completed manifest entry.")
            print("  Edit manifest.json directly to overwrite.")
            return
        manifest[str(tile_index)] = {"status": "pending", "job_id": job_id}
        save_manifest(manifest)
        print(f"Added pending entry for tile {tile_index} with job ID {job_id}.")
        return

    sql_template = QUERY_FILE.read_text()

    TILES_DIR.mkdir(parents=True, exist_ok=True)

    euclid = login(args.environment)

    try:
        if args.delete_jobs:
            conn = euclid._Tap__connHandler
            if len(args.delete_jobs) == 1 and args.delete_jobs[0].lower() == "completed":
                manifest = load_manifest()
                job_ids = [
                    entry["job_id"]
                    for entry in manifest.values()
                    if "filename" in entry and entry.get("job_id")
                ]
                if not job_ids:
                    print("No completed job IDs found in manifest.")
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
            for job_id in job_ids:
                if _delete_job(conn, job_id):
                    print(f"  Deleted  {job_id}")
                    deleted += 1
                else:
                    print(f"  Failed   {job_id}")
                    failed += 1
            print(f"\nDeleted {deleted}/{len(job_ids)} job(s)"
                  + (f"  ({failed} failed)" if failed else "") + ".")
            return

        if args.tile_list:
            tiles = load_tile_list(args.tile_list)
        elif args.tiles:
            tiles = args.tiles
        else:
            tiles = fetch_all_tiles(euclid)

        done      = set() if args.force else already_downloaded()
        remaining = [t for t in tiles if t not in done]

        if not args.force:
            manifest_now = load_manifest()
            for tile in tiles:
                if tile in done:
                    entry  = manifest_now.get(str(tile), {})
                    stored = entry.get("sha256")
                    if stored:
                        path = TILES_DIR / f"tile_{tile}.parquet"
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
                  f"of up to {batch_size} with {n_workers} worker(s) → {TILES_DIR}")
        else:
            chunks    = [[t] for t in remaining]
            n_workers = min(args.workers, len(remaining))
            print(f"Downloading {len(remaining)} tile(s) with {n_workers} worker(s) "
                  f"→ {TILES_DIR}")

        start_time = datetime.now(timezone.utc)

        show_progress = not args.no_progress

        if show_progress:
            progress = {t: {"status": "skipped"} for t in tiles if t not in remaining}
            for t in remaining:
                progress[t] = {"status": "queued"}
        else:
            progress = None

        if show_progress:
            TILES_DIR.parent.mkdir(parents=True, exist_ok=True)
            write_progress_html(tiles, progress, start_time)
            print(f"Progress: {PROGRESS_PATH}", flush=True)
            if args.open_browser:
                webbrowser.open(PROGRESS_PATH.as_uri())

        launch_lock      = threading.Lock()
        manifest_lock    = threading.Lock()
        manifest         = load_manifest()

        if args.force:
            for tile in remaining:
                manifest.pop(str(tile), None)
            save_manifest(manifest)

        total_rows       = 0
        failed_tiles:    list[int] = []
        completed_tiles  = 0
        job_timeout_secs = args.job_timeout * 60

        with ThreadPoolExecutor(max_workers=n_workers) as pool:
            if batch_size > 1:
                futures = {
                    pool.submit(
                        download_batch,
                        euclid, sql_template, chunk, args.limit,
                        launch_lock, manifest_lock, manifest,
                        progress, tiles, start_time, job_timeout_secs,
                        i + 1,
                    ): chunk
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
                        with manifest_lock:
                            for tile, (n, meta) in batch_results.items():
                                manifest[str(tile)] = meta
                            save_manifest(manifest)
                            if show_progress:
                                for tile, (n, meta) in batch_results.items():
                                    progress[tile] = {"status": "completed", **meta}
                                write_progress_html(tiles, progress, start_time)
                        print(f"{prefix}  {batch_rows:,} rows"
                              f"  (total so far: {total_rows:,})", flush=True)
                    except Exception as exc:
                        if show_progress:
                            with manifest_lock:
                                for tile in chunk:
                                    progress[tile] = {"status": "failed",
                                                      "error": str(exc)}
                                write_progress_html(tiles, progress, start_time)
                        print(f"{prefix}  FAILED — {exc}", file=sys.stderr, flush=True)
                        failed_tiles.extend(chunk)
            else:
                futures = {
                    pool.submit(
                        download_tile,
                        euclid, sql_template, tile, args.limit,
                        launch_lock, manifest_lock, manifest,
                        progress, tiles, start_time, job_timeout_secs,
                    ): tile
                    for tile in remaining
                }
                for future in as_completed(futures):
                    tile = futures[future]
                    completed_tiles += 1
                    prefix = f"[{completed_tiles}/{len(remaining)}] Tile {tile}"
                    try:
                        n, meta = future.result()
                        total_rows += n
                        with manifest_lock:
                            manifest[str(tile)] = meta
                            save_manifest(manifest)
                            if show_progress:
                                progress[tile] = {"status": "completed", **meta}
                                write_progress_html(tiles, progress, start_time)
                        print(f"{prefix}  {n:,} rows  sha256={meta['sha256'][:12]}…"
                              f"  (total so far: {total_rows:,})", flush=True)
                    except Exception as exc:
                        if show_progress:
                            with manifest_lock:
                                progress[tile] = {"status": "failed", "error": str(exc)}
                                write_progress_html(tiles, progress, start_time)
                        print(f"{prefix}  FAILED — {exc}", file=sys.stderr, flush=True)
                        failed_tiles.append(tile)

        # Append run log before final HTML write so this run's entry appears.
        run_end      = datetime.now(timezone.utc)
        runtime_secs = round((run_end - start_time).total_seconds(), 1)
        manifest_now = load_manifest()

        run_jobs:  dict[str, float] = {}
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
            _append_run_log({
                "run_started_at":   start_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "run_finished_at":  run_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "runtime_secs":     runtime_secs,
                "runtime":          _fmt_duration(runtime_secs),
                "environment":      args.environment,
                "tiles_requested":  len(tiles),
                "workers":          args.workers,
                "batch_size":       batch_size,
                "limit":            args.limit,
                "tiles_completed":  len(remaining) - len(failed_tiles),
                "tiles_skipped":    skipped,
                "tiles_failed":     len(failed_tiles),
                "total_rows":       total_rows,
                "total_bytes":      run_bytes,
                "total_size":       fmt_bytes(run_bytes) if run_bytes else "—",
                "n_jobs":           n_run_jobs,
                "avg_query_secs":   round(avg_q_secs, 1) if avg_q_secs is not None else None,
                "avg_query_time":   _fmt_duration(avg_q_secs) if avg_q_secs is not None else "—",
            })
            print(f"Run logged → {RUN_LOG_PATH}", flush=True)
        except Exception as exc:
            print(f"Warning: could not write run log: {exc}", file=sys.stderr)

        if show_progress:
            write_progress_html(tiles, progress, start_time)

        print(f"\nFinished.  {total_rows:,} rows across "
              f"{len(remaining) - len(failed_tiles)} tiles → {TILES_DIR}")

        if failed_tiles:
            print(f"Failed tiles ({len(failed_tiles)}): {failed_tiles}",
                  file=sys.stderr)
            print("Re-run the same command to retry — already-downloaded tiles "
                  "are skipped automatically.", file=sys.stderr)

    finally:
        euclid.logout()


if __name__ == "__main__":
    main()
