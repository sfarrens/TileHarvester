"""TAP/UWS network I/O for the Euclid service.

All network calls — job submission, phase polling, result fetching, and job
deletion — live here.  Nothing else in the package should access
``euclid._Tap__connHandler`` directly; use ``_get_conn()`` instead.
"""

from __future__ import annotations

import getpass
import gzip
import io
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime
from urllib.parse import urlencode

import astropy.table
from astroquery.esa.euclid.core import EuclidClass

from ._exceptions import JobFailed, JobTimedOut, QuotaExceeded
from ._query import TILES_QUERY


# ---------------------------------------------------------------------------
# Private-API isolation
# ---------------------------------------------------------------------------

def _get_conn(euclid: EuclidClass):
    """Return the low-level TAP connection handler.

    Centralises access to ``euclid._Tap__connHandler`` so the name-mangled
    attribute is only referenced in one place.

    Parameters
    ----------
    euclid : EuclidClass
        Authenticated Euclid client instance.

    Returns
    -------
    object
        The internal ``TapConn`` handler used for raw HTTP calls.
    """
    return euclid._Tap__connHandler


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
# Tile discovery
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


# ---------------------------------------------------------------------------
# Job submission
# ---------------------------------------------------------------------------

def _submit_job_direct(euclid: EuclidClass, query: str, job_name: str) -> str:
    """Submit an async TAP job and return the server-assigned job ID.

    Bypasses ``launch_job_async``, which swallows SSL errors and returns
    ``None``.  A POST is made directly via the connection handler and the
    job ID is read from the ``Location`` response header immediately after
    the server acknowledges the request — before any further round trips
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
        If the server returns no ``Location`` header or if the
        ``PHASE=RUN`` request fails.
    """
    conn = _get_conn(euclid)

    # Step 1: create the job (PHASE omitted → job stays PENDING on server).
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

    # Step 2: start the job.  If this POST fails the job stays PENDING on the
    # server; the saved job ID lets the next run recover without resubmitting.
    try:
        conn.execute_tappost(
            subcontext=f"async/{job_id}/phase",
            data=urlencode({"PHASE": "RUN"}),
        )
    except Exception as exc:
        raise RuntimeError(
            f"Job {job_id} was created but could not be started: {exc}. "
            f"Start it manually on ESA SAS or add the ID to the manifest."
        ) from exc

    return job_id


# ---------------------------------------------------------------------------
# Result polling and fetch
# ---------------------------------------------------------------------------

def get_job_phase(conn, job_id: str) -> str:
    """Return the current UWS phase of a job as an uppercase string.

    Parameters
    ----------
    conn : object
        The low-level TAP connection handler.
    job_id : str
        Server-assigned job ID.

    Returns
    -------
    str
        One of ``"PENDING"``, ``"QUEUED"``, ``"EXECUTING"``, ``"COMPLETED"``,
        ``"ERROR"``, ``"ABORTED"``, ``"UNKNOWN"``, or ``"UNREACHABLE"`` if the
        server could not be contacted.
    """
    for attempt in range(3):
        try:
            response = conn.execute_tapget(f"async/{job_id}/phase")
            return response.read().decode("utf-8").strip().upper()
        except Exception:
            if attempt < 2:
                time.sleep(5 * (attempt + 1))   # 5 s, then 10 s
    return "UNREACHABLE"


def _fetch_job_error(conn, job_id: str) -> str:
    """Retrieve the error message from a failed UWS job.

    Tries the ``async/{job_id}/error`` endpoint first, then falls back to
    parsing ``<uws:message>`` from the full job XML.

    Parameters
    ----------
    conn : object
        The low-level TAP connection handler.
    job_id : str
        Server-assigned job ID.

    Returns
    -------
    str
        Error text, or an empty string if it cannot be retrieved.
    """
    try:
        response = conn.execute_tapget(f"async/{job_id}/error")
        text = response.read().decode("utf-8", errors="replace").strip()
        if text:
            return text
    except Exception:
        pass
    try:
        response = conn.execute_tapget(f"async/{job_id}")
        root     = ET.fromstring(response.read())
        for elem in root.iter():
            tag = elem.tag.split("}")[-1] if "}" in elem.tag else elem.tag
            if tag == "message" and elem.text:
                return elem.text.strip()
    except Exception:
        pass
    return ""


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
    job_timeout_secs: int = 5400,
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
        Maximum retry attempts for transient errors (default: 5).
    job_timeout_secs : int, optional
        Maximum wall-clock seconds to wait before raising ``JobTimedOut``
        (default: 5400 = 90 min).

    Returns
    -------
    tuple[astropy.table.Table, dict]
        ``(table, timing)`` where ``timing`` contains ``job_start``,
        ``job_end``, and ``job_duration_secs`` (empty dict if unavailable).

    Raises
    ------
    JobTimedOut
        If the job has not completed within ``job_timeout_secs``.
    JobFailed
        If the job ends in a non-``COMPLETED`` terminal phase.
    RuntimeError
        If the results endpoint returns a non-200 status or all retries
        are exhausted.
    """
    conn         = _get_conn(euclid)
    retry_delays = [5, 10, 20, 40, 60]
    deadline     = time.monotonic() + job_timeout_secs

    # Poll phase until the job finishes.
    while True:
        if time.monotonic() > deadline:
            raise JobTimedOut(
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
                print(f"  Phase poll failed ({exc}); retrying in {wait}s…",
                      flush=True)
                time.sleep(wait)

        if phase == "COMPLETED":
            break
        if phase in ("ERROR", "ABORTED", "UNKNOWN"):
            error_msg = _fetch_job_error(conn, job_id) if phase == "ERROR" else ""
            if "quota" in error_msg.lower():
                raise QuotaExceeded(
                    f"Job {job_id} failed: server filesystem quota exceeded.\n"
                    f"Free up storage on the ESA SAS server and re-run to resume.\n"
                    f"Server message: {error_msg}"
                )
            raise JobFailed(
                f"Job {job_id} ended with phase {phase}"
                + (f": {error_msg}" if error_msg else "")
            )
        time.sleep(poll_interval)

    # Fetch results with retry.
    for attempt in range(max_retries):
        try:
            response = conn.execute_tapget(f"async/{job_id}/results/result")
            if response.status != 200:
                raise RuntimeError(
                    f"Results endpoint returned HTTP {response.status} "
                    f"for job {job_id}"
                )
            raw = response.read()
            break
        except Exception as exc:
            if attempt == max_retries - 1:
                raise
            wait = retry_delays[min(attempt, len(retry_delays) - 1)]
            print(f"  Result fetch failed ({exc}); retrying in {wait}s…",
                  flush=True)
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
# Job deletion
# ---------------------------------------------------------------------------

def _delete_job(conn, job_id: str) -> bool:
    """Send a UWS DELETE action for a single async TAP job.

    Parameters
    ----------
    conn : object
        The low-level TAP connection handler.
    job_id : str
        Server-assigned job ID to delete.

    Returns
    -------
    bool
        ``True`` if the server acknowledged the deletion (HTTP 200/204/303),
        ``False`` otherwise.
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
