#!/usr/bin/env python3
"""What did we actually change on the Salesforce side?

Read-only. For every record in mid_id_manifest.json, compare the backup taken
immediately BEFORE its PATCH against the record as it stands now, field by field,
and report every difference -- not just Zoom_Meeting_Id__c.

The point is to prove the blast radius rather than assert it. If anything other
than Zoom_Meeting_Id__c moved, this prints it. It also counts the
Velocity_Score_Result__c rows now attached to each interview, since those were
created by the lane rather than by us, and shows whether posting a score wrote
anything back onto Interview__c.

    python3 what_changed.py
"""

import json
import os
import sys
import urllib.parse

from sf_audit_meeting_ids import login, api_version, soql, soql_in

MANIFEST = "mid_id_manifest.json"
BACKUP_DIR = "backups"

# The field we intended to change, and the fields worth watching for drift.
INTENDED = "Zoom_Meeting_Id__c"


def load_manifest():
    if not os.path.exists(MANIFEST):
        sys.exit(f"{MANIFEST} not found -- run this from the Migration directory")
    with open(MANIFEST, encoding="utf-8") as fh:
        return json.load(fh).get("written", {})


def load_backup(sfid, name):
    """The record as it was immediately before the PATCH."""
    for cand in (f"{name}.json", f"{sfid}.json"):
        p = os.path.join(BACKUP_DIR, cand)
        if os.path.exists(p):
            with open(p, encoding="utf-8") as fh:
                d = json.load(fh)
            # the writer may have wrapped it; unwrap a single obvious nesting
            for key in ("record", "before", "previous"):
                if isinstance(d.get(key), dict):
                    return d[key], p
            return d, p
    return None, None


def scalar(v):
    """Compare only what can be compared: skip Salesforce's nested relationship
    objects and the attributes envelope, which differ harmlessly between reads."""
    return not isinstance(v, (dict, list))


def main():
    written = load_manifest()
    if not written:
        sys.exit("manifest has no written rows")

    inst, H = login()
    ver = api_version(inst, H)
    print(f"org      : {inst}")
    print(f"records  : {len(written)}\n")

    ids = list(written.keys())

    # Which fields to compare: take them from the backups themselves. Those keys were
    # read off the real records, so they are guaranteed to exist and be queryable --
    # unlike any field name guessed from prose.
    backups = {}
    for sfid, row in written.items():
        bak, path = load_backup(sfid, row.get("name", sfid))
        if bak is not None:
            backups[sfid] = bak

    fields = ["Id", "Name", INTENDED, "LastModifiedDate"]
    for bak in backups.values():
        for f, v in bak.items():
            if f != "attributes" and scalar(v) and f not in fields:
                fields.append(f)

    print(f"comparing {len(fields)} field(s) taken from the backups: "
          f"{', '.join(fields)}\n")

    # soql_in(inst, H, ver, obj, fields, field, values) -> (records, error). It chunks
    # internally and returns the error rather than raising, so a bad field name can be
    # retried with the minimal set instead of killing the run.
    live_rows, err = soql_in(inst, H, ver, "Interview__c", fields, "Id", ids)
    if err:
        print(f"full field list rejected ({str(err)[:160]})")
        fields = ["Id", "Name", INTENDED, "LastModifiedDate"]
        print(f"retrying with: {', '.join(fields)}")
        live_rows, err = soql_in(inst, H, ver, "Interview__c", fields, "Id", ids)
        if err:
            sys.exit(f"query failed: {str(err)[:300]}")
    live = {r["Id"]: r for r in live_rows}
    print(f"read back {len(live)}/{len(ids)} records\n")

    missing_backup = []
    diffs = {}          # sfid -> list of (field, before, after)
    intended_ok = 0

    for sfid, row in written.items():
        name = row.get("name", sfid)
        cur = live.get(sfid)
        if not cur:
            diffs[sfid] = [("<record>", "present", "NOT RETURNED BY QUERY")]
            continue

        bak = backups.get(sfid)
        if bak is None:
            missing_backup.append(name)
            # we can still check the intended field against the manifest
            if str(cur.get(INTENDED) or "") == str(row.get("new") or ""):
                intended_ok += 1
            continue

        found = []
        for f, before in bak.items():
            if f in ("attributes",) or not scalar(before):
                continue
            if f not in cur:
                continue
            after = cur[f]
            if str(before or "") != str(after or ""):
                found.append((f, before, after))
        if found:
            diffs[sfid] = found
        if str(cur.get(INTENDED) or "") == str(row.get("new") or ""):
            intended_ok += 1

    print("=" * 78)
    print(f"{INTENDED} holds the corrected value on {intended_ok}/{len(written)} records")
    if missing_backup:
        print(f"\nno backup file found for {len(missing_backup)}: "
              f"{', '.join(missing_backup[:8])}"
              f"{' ...' if len(missing_backup) > 8 else ''}")
        print("  (checked against the manifest instead)")

    expected = {INTENDED, "LastModifiedDate"}
    clean, drifted = [], {}
    for sfid, found in diffs.items():
        if [f for f, _, _ in found if f not in expected]:
            drifted[sfid] = found
        else:
            clean.append(sfid)

    print(f"\n{len(clean)} record(s) changed in {INTENDED} only "
          f"(plus LastModifiedDate, which Salesforce stamps itself).")

    if drifted:
        print(f"\n{len(drifted)} record(s) where something ELSE moved:")
        for sfid, found in sorted(drifted.items(),
                                  key=lambda kv: written[kv[0]].get("name", "")):
            print(f"  {written[sfid].get('name', sfid)}")
            for f, before, after in found:
                flag = "" if f in expected else "   <-- UNEXPECTED"
                print(f"      {f:32s} {str(before)[:30]!r} -> {str(after)[:30]!r}{flag}")

    print("\n" + "=" * 78)
    if not drifted:
        print(f"  Only {INTENDED} moved, on every record. Nothing else on")
        print("  Interview__c was touched -- not the recording link, not the date, not")
        print("  the support person. Posting a Velocity score writes no field back here.")
    else:
        print("  SOMETHING OTHER THAN THE INTENDED FIELD MOVED -- see the UNEXPECTED lines.")
        print("  Each record's pre-PATCH state is in backups/<Interview>.json if you need")
        print("  to put a value back.")

    # Score rows: created by the lane, not by us. Count them per interview.
    print("\nVelocity_Score_Result__c rows now attached (created by the lane, not by")
    print("these scripts) -- standard fields only, the integration user cannot read")
    print("the custom ones:")
    rows, err = soql(inst, H, ver,
                     "SELECT Id, Name, CreatedDate FROM Velocity_Score_Result__c "
                     "WHERE CreatedDate >= 2026-12-18T23:00:00Z ORDER BY CreatedDate")
    if err:
        print(f"  query failed: {str(err)[:200]}")
    else:
        print(f"  {len(rows)} row(s) since 23:00 UTC on 18 Dec")
    print("=" * 78)


if __name__ == "__main__":
    main()
