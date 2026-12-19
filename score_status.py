#!/usr/bin/env python3
"""Score status for every interview in ids.csv -- all 62, not just the 27 we wrote.

Read-only. Answers "which of these interviews actually have a Velocity score?"

Why not ask Salesforce: Velocity_Score_Result__c has no readable custom fields for the
integration user, so there is no way to join a score row back to its interview from here.
The lane's own evidence in velocity-portal-preprod does have that link:

    velocity/interviews/interview=<SF Id>/latest.json   one per scored interview
    velocity/interviews/refused/<date>/<meeting>.json   one per refusal

So this lists those prefixes and reconciles them against ids.csv and the manifest. It
needs s3:ListBucket on velocity-portal-preprod; if the role lacks it, the script says so
rather than reporting everything as unscored.

    python3 score_status.py [--csv ids.csv] [--bucket velocity-portal-preprod]
"""

import argparse
import collections
import csv
import json
import os
import re
import sys

import boto3
from botocore.exceptions import ClientError

MANIFEST = "mid_id_manifest.json"
AUDIT = "mid_fix_audit.csv"
EVID_PREFIX = "velocity/interviews/interview="
REFUSED_PREFIX = "velocity/interviews/refused/"
ID_RE = re.compile(r"velocity/interviews/interview=([A-Za-z0-9]{15,18})/")


def list_keys(s3, bucket, prefix):
    """All keys under a prefix, or (None, reason) if the role cannot list."""
    keys = []
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                keys.append(o["Key"])
    except ClientError as e:
        return None, f"{e.response['Error']['Code']}: {e.response['Error'].get('Message', '')[:120]}"
    return keys, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="ids.csv")
    ap.add_argument("--bucket", default="velocity-portal-preprod")
    a = ap.parse_args()

    if not os.path.exists(a.csv):
        sys.exit(f"{a.csv} not found")
    rows = list(csv.DictReader(open(a.csv, encoding="utf-8-sig")))
    want = {r["Salesforce_Record_Id"].strip(): r["Interview"].strip()
            for r in rows if r.get("Salesforce_Record_Id")}
    print(f"list      : {a.csv}  ({len(want)} interviews)")

    # Which of them we wrote, and which the audit judged already correct.
    written, verdicts = {}, {}
    if os.path.exists(MANIFEST):
        written = json.load(open(MANIFEST, encoding="utf-8")).get("written", {})
    if os.path.exists(AUDIT):
        for r in csv.DictReader(open(AUDIT, encoding="utf-8-sig")):
            key = (r.get("interview_id") or "").strip()
            if key:
                verdicts[key] = (r.get("verdict") or "").strip()
    print(f"manifest  : {len(written)} written")
    print(f"audit     : {len(verdicts)} verdicts")
    print(f"bucket    : {a.bucket}\n")

    s3 = boto3.client("s3")

    scored_keys, err = list_keys(s3, a.bucket, EVID_PREFIX)
    if scored_keys is None:
        print(f"  CANNOT READ EVIDENCE -- s3:ListBucket on {a.bucket} denied")
        print(f"      {err}")
        print("  Without it this script cannot tell scored from unscored, and it will")
        print("  not guess. Ask for s3:ListBucket + s3:GetObject on")
        print(f"  arn:aws:s3:::{a.bucket}/velocity/interviews/* , or run the")
        print("  reconciliation from an account that already has it.")
        sys.exit(2)

    scored = set()
    for k in scored_keys:
        m = ID_RE.search(k)
        if m:
            scored.add(m.group(1))
    print(f"evidence  : {len(scored_keys)} object(s) under {EVID_PREFIX}")
    print(f"            {len(scored)} distinct interview(s) with a posted score\n")

    refused_keys, rerr = list_keys(s3, a.bucket, REFUSED_PREFIX)
    refusals = collections.defaultdict(list)   # meeting id -> [key]
    if refused_keys is None:
        print(f"  (refusals not readable: {rerr})\n")
    else:
        for k in refused_keys:
            refusals[os.path.basename(k).replace(".json", "")].append(k)

    # Reconcile.
    buckets = collections.defaultdict(list)
    for sfid, name in sorted(want.items(), key=lambda kv: kv[1]):
        has = sfid in scored
        if sfid in written:
            buckets["written + scored" if has else "written, NOT scored"].append(name)
        elif verdicts.get(sfid, "").startswith("CLEAN"):
            buckets["already correct + scored" if has
                    else "already correct, NOT scored"].append(name)
        else:
            buckets["other + scored" if has else "other, NOT scored"].append(name)

    print("=" * 78)
    print(f"SCORE STATUS FOR ALL {len(want)} INTERVIEWS")
    print("=" * 78)
    order = ["written + scored", "written, NOT scored",
             "already correct + scored", "already correct, NOT scored",
             "other + scored", "other, NOT scored"]
    for k in order:
        if buckets.get(k):
            names = buckets[k]
            print(f"\n  {k}: {len(names)}")
            for i in range(0, len(names), 8):
                print("      " + "  ".join(names[i:i + 8]))

    total_scored = sum(len(v) for k, v in buckets.items() if "+ scored" in k)
    print("\n" + "=" * 78)
    print(f"  scored     : {total_scored}/{len(want)}")
    print(f"  not scored : {len(want) - total_scored}/{len(want)}")
    if refused_keys is not None:
        print(f"  refusal evidence objects in the bucket: {len(refused_keys)}")
        recent = sorted(refused_keys)[-8:]
        for k in recent:
            print(f"      {k}")
    print("=" * 78)
    print("  'already correct, NOT scored' is the group worth attention: those ids were")
    print("  never wrong, so nothing in this remediation touched them, and they were")
    print("  never re-fired through the lane. If they have no score it is for one of the")
    print("  other reasons -- no IS person, no sf_record_id in the export, or an empty")
    print("  score file -- and the backfill 'resolve' stage is the tool for them.")

    with open("score_status.json", "w", encoding="utf-8") as fh:
        json.dump({k: v for k, v in buckets.items()}, fh, indent=2)
    print("\n  written: score_status.json")


if __name__ == "__main__":
    main()
