"""Preview or explicitly apply the Miami-only G20 correction to the published row."""

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from helpers.miami_g20_correction import correct_miami_g20


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Save the correction to the existing Miami row.")
    args = parser.parse_args()

    from storage import get_datastore

    store = get_datastore()
    row = store.get_city_report("miami")
    if not row or not isinstance(row.get("report_data"), dict) or not row.get("generated_at"):
        raise SystemExit("Miami report or its version timestamp is missing; nothing written.")
    original = row["report_data"]
    corrected = correct_miami_g20(original, "miami")
    if corrected == original:
        print("No eligible Miami G20 guidance needs correction; nothing written.")
        return
    print(f"Correctable Miami G20 guidance found in report generated {row['generated_at']}.")
    if not args.apply:
        print("Dry run only. Pass --apply to save without changing the report timestamp.")
        return

    # Compare the report version so a concurrent regeneration wins.
    response = (
        store.client.table("city_reports")
        .update({"report_data": corrected})
        .eq("city_key", "miami")
        .eq("generated_at", row["generated_at"])
        .execute()
    )
    if not response.data or len(response.data) != 1:
        raise SystemExit("Miami row changed concurrently or wasn't writable; no correction was confirmed.")
    saved = store.get_city_report("miami")
    if not saved or saved.get("generated_at") != row["generated_at"] or saved.get("report_data") != corrected:
        raise SystemExit("The correction could not be verified on read-back.")
    print("Confirmed the Miami correction without changing its report timestamp.")


if __name__ == "__main__":
    main()
