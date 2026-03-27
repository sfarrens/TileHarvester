"""Utility helpers for TileHarvester.

th-csv-to-tile-list
-------------------
Convert a single-column CSV file (column: ``tileId``) to a JSON tile-list
file compatible with the ``--tile-list`` option.

Usage
-----
th-csv-to-tile-list <input.csv> [output.json]

If ``output.json`` is omitted the file is written next to the input CSV
with a ``.json`` extension.

Examples
--------
th-csv-to-tile-list downloads/F006_merged_VALID_tilelist.csv
th-csv-to-tile-list my_tiles.csv config/my_tiles.json
"""

import csv
import json
import sys
from pathlib import Path


def main() -> None:
    """Entry point for the th-csv-to-tile-list CLI command."""
    if len(sys.argv) < 2:
        sys.exit(__doc__)

    in_path  = Path(sys.argv[1])
    out_path = Path(sys.argv[2]) if len(sys.argv) > 2 else in_path.with_suffix(".json")

    if not in_path.exists():
        sys.exit(f"Error: file not found: {in_path}")

    with open(in_path, newline="") as fh:
        reader = csv.DictReader(fh)
        if "tileId" not in (reader.fieldnames or []):
            sys.exit(
                f"Error: no 'tileId' column found in {in_path}. "
                f"Columns present: {reader.fieldnames}"
            )
        tile_ids = sorted(int(row["tileId"]) for row in reader if row["tileId"].strip())

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(tile_ids))
    print(f"Written {len(tile_ids)} tile IDs → {out_path}")


if __name__ == "__main__":
    main()
