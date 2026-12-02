"""Fingerprint the PRODUCTION transform for one archived date, for comparison with gates/transform.py.

Read-only: it imports the production pipeline's transform module and runs it on
archive files. It never connects to the production database.

  python parity/transform_pandas.py --pipeline-dir <path to ecda_pipeline (the WSL repo)> --archive-dir <dir with the 3 .csv.gz>
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fingerprint import fingerprint  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline-dir", required=True)
    parser.add_argument("--archive-dir", required=True)
    args = parser.parse_args()

    # The transform needs no settings. Stub python-dotenv so importing the production
    # config never reads its .env (which holds credentials) and needs no extra package.
    sys.modules["dotenv"] = SimpleNamespace(load_dotenv=lambda *a, **k: False)
    sys.path.insert(0, args.pipeline_dir)
    from ecda import transform  # noqa: E402  (production code, private repo)

    raw = {}
    for ds in ("centres", "services", "incidental"):
        path = os.path.join(args.archive_dir, f"{ds}.csv.gz")
        if os.path.exists(path):
            with gzip.open(path, "rb") as fh:
                raw[ds] = SimpleNamespace(content=fh.read())

    t = transform.transform_all(raw)
    keep = ("centre_rows", "centre_keys", "provisional", "fee_rows", "fee_core", "fee_variant",
            "fee_non_core", "vacancy_cells", "unmatched_service_rows")
    fp = fingerprint(
        centres=t.centres.to_dict("records"),
        fees=t.fees.to_dict("records"),
        vacancy=t.vacancy.to_dict("records"),
        unmapped=t.unmapped,
        stats={k: t.stats[k] for k in keep},
    )
    print("FINGERPRINT " + json.dumps(fp, sort_keys=True))


if __name__ == "__main__":
    main()
