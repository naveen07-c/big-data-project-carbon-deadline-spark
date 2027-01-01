"""Normalize archived India Energy Atlas and NESO replies for the experiments."""
import argparse
import csv
import json
from datetime import datetime
from pathlib import Path


def normalize(paths, zone, field, out, since=None):
    rows = {}
    for path in paths:
        payload = json.loads(path.read_text())
        for record in payload["items" if zone == "IN" else "data"]:
            timestamp = record["hour" if zone == "IN" else "from"]
            if since and timestamp < since:
                continue
            if zone == "IN":
                value = record["intensity_gco2_kwh"]
                source = f"India Energy Atlas modelled {record['source']} {record['factor_set']}"
            else:
                value = record["intensity"].get(field)
                source = f"NESO national {field}"
            if value is not None:
                epoch = int(datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp())
                rows[epoch] = value, zone, source
    if not rows:
        raise ValueError("No carbon intensity observations")
    with out.open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(("timestamp_epoch", "carbon_intensity_gco2_per_kwh", "zone", "source"))
        writer.writerows((epoch, *rows[epoch]) for epoch in sorted(rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("zone", choices=("IN", "GB"))
    parser.add_argument("out", type=Path)
    parser.add_argument("paths", nargs="+", type=Path)
    parser.add_argument("--field", choices=("actual", "forecast"), default="actual")
    parser.add_argument("--since")
    args = parser.parse_args()
    normalize(args.paths, args.zone, args.field, args.out, args.since)
