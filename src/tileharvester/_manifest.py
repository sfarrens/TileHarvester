"""Manifest and on-disk state management.

The manifest is a JSON file (``output/tiles/manifest.json``) keyed by tile
index string.  Completed entries store a filename, SHA-256 checksum, row
count, byte size, job ID, and download timestamp.  Pending entries store only
a job ID and a ``"pending"`` status so the next run can recover without
resubmitting.
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path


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
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_manifest(manifest_path: Path) -> dict:
    """Load the download manifest from disk.

    Parameters
    ----------
    manifest_path : Path
        Path to the manifest JSON file.

    Returns
    -------
    dict
        Manifest dict keyed by tile index string, or ``{}`` if the file does
        not exist.
    """
    if manifest_path.exists():
        return json.loads(manifest_path.read_text())
    return {}


def save_manifest(manifest: dict, manifest_path: Path) -> None:
    """Write the manifest to disk as indented, sorted JSON.

    Parameters
    ----------
    manifest : dict
        Manifest dict to serialise.
    manifest_path : Path
        Destination path.
    """
    tmp = manifest_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=2, sort_keys=True))
    tmp.replace(manifest_path)


def already_downloaded(tiles_dir: Path) -> set[int]:
    """Return tile indices that already have a Parquet file on disk.

    Parameters
    ----------
    tiles_dir : Path
        Directory containing ``tile_<index>.parquet`` files.

    Returns
    -------
    set[int]
        Tile indices with an existing Parquet file.
    """
    ids: set[int] = set()
    for f in tiles_dir.glob("tile_*.parquet"):
        try:
            ids.add(int(f.stem.split("_")[1]))
        except (IndexError, ValueError):
            pass
    return ids


def verify_manifest(
    tiles_dir:     Path,
    manifest_path: Path,
    verbose:       bool = False,
    problems:      bool = False,
    export:        Path | None = None,
    tiles:         list[int] | None = None,
) -> None:
    """Check tiles against their stored SHA-256 checksums and print a report.

    By default checks every entry in the manifest.  Pass ``tiles`` to restrict
    the report to a specific list — tiles absent from the manifest are counted
    as *not downloaded*.

    Parameters
    ----------
    tiles_dir : Path
        Directory containing the Parquet tile files.
    manifest_path : Path
        Path to the manifest JSON file.
    verbose : bool, optional
        If ``True``, print one line per tile (including OK tiles) before the
        summary (default: ``False``).
    problems : bool, optional
        If ``True``, print one line per non-OK tile only (changed, missing,
        pending, not downloaded) and suppress OK tiles (default: ``False``).
    tiles : list[int] or None, optional
        Scope the check to these tile indices.  ``None`` checks all manifest
        entries (default: ``None``).
    """
    manifest = load_manifest(manifest_path)

    if tiles is not None:
        print(f"Verifying {len(tiles)} tile(s) from supplied list…")
        items = [(str(t), manifest.get(str(t))) for t in sorted(tiles)]
    else:
        if not manifest:
            print("Manifest is empty — nothing to verify.")
            return
        items = [(k, v) for k, v in sorted(manifest.items(), key=lambda x: int(x[0]))]

    counts: dict[str, int] = {
        "ok": 0, "empty": 0, "changed": 0, "missing": 0, "pending": 0, "not_downloaded": 0,
    }
    problem_ids: dict[str, list[int]] = {
        "empty": [], "changed": [], "missing": [], "pending": [], "not_downloaded": [],
    }

    for tile_id, entry in items:
        if entry is None:
            counts["not_downloaded"] += 1
            problem_ids["not_downloaded"].append(int(tile_id))
            if verbose or problems:
                print(f"  NOT DL    tile {tile_id}")
            continue
        if entry.get("status") == "pending":
            counts["pending"] += 1
            problem_ids["pending"].append(int(tile_id))
            if verbose or problems:
                print(f"  PENDING   tile {tile_id}  job_id={entry.get('job_id')}")
            continue
        filename = entry.get("filename")
        if not filename:
            counts["missing"] += 1
            problem_ids["missing"].append(int(tile_id))
            if verbose or problems:
                print(f"  MISSING   tile {tile_id}  (no filename in manifest)")
            continue
        path = tiles_dir / filename
        if not path.exists():
            counts["missing"] += 1
            problem_ids["missing"].append(int(tile_id))
            if verbose or problems:
                print(f"  MISSING   tile {tile_id}  ({filename})")
            continue
        actual     = sha256(path)
        stored_sha = entry.get("sha256", "")
        if actual != stored_sha:
            counts["changed"] += 1
            problem_ids["changed"].append(int(tile_id))
            if verbose or problems:
                print(f"  CHANGED   tile {tile_id}  "
                      f"expected {stored_sha[:12]}…  got {actual[:12]}…")
        elif entry.get("rows") == 0:
            counts["empty"] += 1
            problem_ids["empty"].append(int(tile_id))
            if verbose or problems:
                print(f"  EMPTY     tile {tile_id}  "
                      f"downloaded {entry.get('downloaded_at', '—')}")
        else:
            counts["ok"] += 1
            if verbose:   # problems intentionally omits OK lines
                print(f"  OK        tile {tile_id}  "
                      f"downloaded {entry.get('downloaded_at', '—')}")

    total = len(items)
    rows = [
        ("OK",             counts["ok"]),
        ("Empty",          counts["empty"]),
        ("Changed",        counts["changed"]),
        ("Missing",        counts["missing"]),
        ("Pending",        counts["pending"]),
        ("Not downloaded", counts["not_downloaded"]),
    ]
    lines = [f"  {lbl:<16}{val:>6}" for lbl, val in rows
             if val > 0 or tiles is not None]
    print("\n" + "\n".join(lines))
    print(f"  {'─' * 22}")
    print(f"  {'Total':<16}{total:>6}")

    if export is not None:
        all_problem_ids = sorted(
            tid for ids in problem_ids.values() for tid in ids
        )
        tmp = export.with_suffix(".tmp")
        tmp.write_text(json.dumps(all_problem_ids, indent=2))
        tmp.replace(export)
        print(f"\nExported {len(all_problem_ids)} problem tile ID(s) → {export}")
