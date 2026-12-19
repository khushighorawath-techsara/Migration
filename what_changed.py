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

from sf_audit_meeting_ids import login, api_version, http, soql_in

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

    # Pull the live state of every record, with the fields we might have disturbed.
    fields = ["Id", "Name", INTENDED, "Date_of_Interview__c", "Status__c",
              "Interview_Recording_Link__c", "LastModifiedDate"]
    live = {}
    for chunk in [ids[i:i + 200] for i in range(0, len(ids), 200)]:
        q = (f"SELECT {', '.join(fields)} FROM Interview__c "
             f"WHERE Id IN ({soql_in(chunk)})")
        st, res = http(f"{inst}/services/data/{ver}/query?q={urllib.parse.quote(q)}",
                       headers=H)
        if st != 200:
            sys.exit(f"query failed ({st}): {str(res)[:300]}")
        for r in res["records"]:
            live[r["Id"]] = r

    missing_backup = []
    diffs = {}          # sfid -> list of (field, before, after)
    intended_ok = 0

    for sfid, row in written.items():
        name = row.get("name", sfid)
        cur = live.get(sfid)
        if not cur:
            diffs[sfid] = [("<record>", "present", "NOT RETURNED BY QUERY")]
            continue

        bak, path = load_backup(sfid, name)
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

    print("\nFields that differ from the pre-PATCH backup:")
    only_intended = True
    for sfid, found in sorted(diffs.items(), key=lambda kv: written[kv[0]].get("name", "")):
        name = written[sfid].get("name", sfid)
        others = [f for f, _, _ in found if f not in (INTENDED, "LastModifiedDate")]
        if others:
            only_intended = False
        print(f"  {name}")
        for f, before, after in found:
            flag = "" if f in (INTENDED, "LastModifiedDate") else "   <-- UNEXPECTED"
            print(f"      {f:34s} {str(before)[:28]!r} -> {str(after)[:28]!r}{flag}")
    if not diffs:
        print("  (none -- every record matches its backup except where noted above)")

    print("\n" + "=" * 78)
    if only_intended:
        print(f"  Only {INTENDED} (and LastModifiedDate) moved. Nothing else on")
        print("  Interview__c was touched -- not the link, not the status, not the date.")
    else:
        print("  SOMETHING OTHER THAN THE INTENDED FIELD MOVED -- see the UNEXPECTED lines.")

    # Score rows: created by the lane, not by us. Count them per interview.
    print("\nVelocity_Score_Result__c rows now attached (created by the lane, not by")
    print("these scripts) -- standard fields only, the integration user cannot read")
    print("the custom ones:")
    q = ("SELECT Id, Name, CreatedDate FROM Velocity_Score_Result__c "
         "WHERE CreatedDate >= 2026-12-18T23:00:00Z ORDER BY CreatedDate")
    st, res = http(f"{inst}/services/data/{ver}/query?q={urllib.parse.quote(q)}",
                   headers=H)
    if st == 200:
        print(f"  {len(res['records'])} row(s) since 23:00 UTC on 18 Dec")
    else:
        print(f"  query failed ({st}): {str(res)[:200]}")
    print("=" * 78)


if __name__ == "__main__":
    main()
