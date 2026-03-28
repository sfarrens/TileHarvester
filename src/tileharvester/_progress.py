"""Progress HTML rendering and run log management."""

from __future__ import annotations

import json
import os
import string
import sys
from datetime import datetime, timezone

from ._config import DownloadConfig
from ._formatting import fmt_bytes, fmt_duration, status_colour
from ._manifest import load_manifest


def write_progress_html(
    cfg:        DownloadConfig,
    all_tiles:  list[int],
    progress:   dict,
    start_time: datetime,
) -> None:
    """Render the download progress page and write it to ``cfg.progress_path``.

    Loads the HTML template from the package data directory and substitutes
    all dynamic values.  Includes a ``<meta refresh>`` tag while downloads
    are active and omits it once all tiles have finished.

    Parameters
    ----------
    cfg : DownloadConfig
        Runtime configuration (used for paths and the template file).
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

    manifest_data = load_manifest(cfg.manifest_path)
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
    seen_jobs: dict[str, float] = {}
    for entry in manifest_data.values():
        jid = entry.get("job_id")
        dur = entry.get("job_duration_secs")
        if jid and dur is not None and jid not in seen_jobs:
            seen_jobs[jid] = dur
    n_jobs         = len(seen_jobs)
    avg_secs       = sum(seen_jobs.values()) / n_jobs if n_jobs else 0.0
    avg_query_time = fmt_duration(avg_secs) if n_jobs else "—"

    elapsed = str(datetime.now(timezone.utc) - start_time).split(".")[0]

    finished_badge = (" &nbsp;·&nbsp; <strong style='color:#22c55e'>complete</strong>"
                      if finished else "")

    rows = []
    for tile in all_tiles:
        p       = progress.get(tile, {"status": "queued"})
        status  = p.get("status", "queued")
        bg, fg  = status_colour(status)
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
    _RUN_STATUS_STYLE = {
        "completed": "background:#238636;color:#fff",
        "running":   "background:#1f6feb;color:#fff",
        "crashed":   "background:#d97706;color:#fff",
        "failed":    "background:#b91c1c;color:#fff",
    }
    log_rows: list[str] = []
    if cfg.run_log_path.exists():
        try:
            for e in reversed(json.loads(cfg.run_log_path.read_text())):
                n_fail       = e.get("tiles_failed", 0)
                fail_style   = ' style="color:#ef4444"' if n_fail else ""
                total_rows_str = f"{e['total_rows']:,}" if "total_rows" in e else "—"
                run_status   = e.get("status", "completed")
                status_style = _RUN_STATUS_STYLE.get(run_status,
                                                      "background:#374151;color:#9ca3af")
                log_rows.append(
                    f"<tr>"
                    f'<td class="mono small">{e.get("run_started_at", "—")}</td>'
                    f'<td><span class="badge" style="{status_style}">{run_status}</span></td>'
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
        else '<tr><td colspan="12" class="empty-msg">No runs recorded yet.</td></tr>'
    )

    rows_html = "".join(rows)

    # Write JSON data file — polled by the page JS for live updates.
    data = {
        "finished":      finished,
        "pct":           pct,
        "n_total":       n_total,
        "n_completed":   n_completed,
        "n_active":      n_active,
        "n_failed":      n_failed,
        "n_skipped":     n_skipped,
        "total_size":    total_size,
        "avg_query_time": avg_query_time,
        "elapsed":       elapsed,
        "finished_badge": finished_badge,
        "rows_html":     rows_html,
        "log_html":      log_html,
    }
    cfg.progress_data_path.write_text(json.dumps(data))

    template = string.Template(cfg.progress_template_path.read_text())
    html = template.substitute(
        pct            = pct,
        start_time_str = start_time.strftime("%Y-%m-%d %H:%M:%S UTC"),
        elapsed        = elapsed,
        finished_badge = finished_badge,
        finished_int   = int(finished),
        n_total        = n_total,
        n_completed    = n_completed,
        n_active       = n_active,
        n_failed       = n_failed,
        n_skipped      = n_skipped,
        total_size     = total_size,
        avg_query_time = avg_query_time,
        rows_html      = rows_html,
        log_html       = log_html,
    )
    cfg.progress_path.write_text(html)


def _is_pid_running(pid: int) -> bool:
    """Return True if a process with *pid* exists on this machine."""
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True   # process exists but we can't signal it


def mark_crashed_runs(cfg: DownloadConfig) -> int:
    """Scan the run log and mark stale ``"running"`` entries as ``"crashed"``.

    An entry is stale when its ``pid`` field refers to a process that is no
    longer alive.  Call this at the start of each new download run so the
    HTML progress page and run log accurately reflect past failures.

    Parameters
    ----------
    cfg : DownloadConfig
        Runtime configuration (used for the run log path).

    Returns
    -------
    int
        Number of entries updated.
    """
    if not cfg.run_log_path.exists():
        return 0
    try:
        entries = json.loads(cfg.run_log_path.read_text())
    except Exception:
        return 0
    n_marked = 0
    for e in entries:
        if e.get("status") == "running":
            pid = e.get("pid")
            if pid is None or not _is_pid_running(pid):
                e["status"] = "crashed"
                n_marked += 1
    if n_marked:
        tmp = cfg.run_log_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(entries, indent=2))
        tmp.replace(cfg.run_log_path)
    return n_marked


def open_run_log(cfg: DownloadConfig, entry: dict) -> str:
    """Append an initial ``"running"`` entry and return its ``run_started_at`` key.

    Write this entry immediately at the start of a download so the record
    survives if the process crashes before completion.

    Parameters
    ----------
    cfg : DownloadConfig
        Runtime configuration (used for the run log path).
    entry : dict
        Initial run entry (must include ``"run_started_at"`` and
        ``"status": "running"``).

    Returns
    -------
    str
        The ``run_started_at`` value, used as the key for
        :func:`update_run_log`.
    """
    if cfg.run_log_path.exists():
        try:
            entries = json.loads(cfg.run_log_path.read_text())
        except Exception:
            entries = []
    else:
        entries = []
    entries.append(entry)
    tmp = cfg.run_log_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(entries, indent=2))
    tmp.replace(cfg.run_log_path)
    return entry["run_started_at"]


def update_run_log(cfg: DownloadConfig, run_started_at: str, updates: dict) -> None:
    """Find the log entry matching *run_started_at* and apply *updates* to it.

    Parameters
    ----------
    cfg : DownloadConfig
        Runtime configuration (used for the run log path).
    run_started_at : str
        ISO timestamp written by :func:`open_run_log` — identifies the entry.
    updates : dict
        Fields to merge into the matched entry (e.g. ``status``, runtime
        stats, tile counts).
    """
    if not cfg.run_log_path.exists():
        return
    try:
        entries = json.loads(cfg.run_log_path.read_text())
    except Exception:
        return
    for e in entries:
        if e.get("run_started_at") == run_started_at:
            e.update(updates)
            break
    tmp = cfg.run_log_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(entries, indent=2))
    tmp.replace(cfg.run_log_path)
