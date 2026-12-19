#!/usr/bin/env python3
"""What did we actually change on the Salesforce side? (read-only)

Three questions, answered separately, because they need different evidence:

  1. Did our intended write land?        -> manifest vs live value.  Always answerable.
  2. Did anything ELSE on the record     -> Interview__History. Only answerable if field
     move at the same time?                 history tracking is on and readable.
  3. What did the lane create?           -> Velocity_Score_Result__c row count.

Why not diff the backups: sf_apply_meeting_ids.py saves only the ONE field's old value
(`previous_Zoom_Meeting_Id__c`), not a snapshot of the record. There is therefore no
"before" for any other field, and an earlier version of this script printed a clean bill
of health because it compared nothing. A check that passes by not running is worse than
no check, so question 2 now reports CANNOT VERIFY unless real history rows came back.

    python3 what_changed.py [--since 2026-12-18T23:00:00Z]
"""

import argparse
import json
import os
import sys

from sf_audit_meeting_ids import login, api_version, soql, soql_in

MANIFEST = "mid_id_manifest.json"
BACKUP_DIR = "backups"
FIELD = "Zoom_Meeting_Id__c"
# Custom object Foo__c keeps its field history in Foo__History.
HISTORY_OBJ = "Interview__History"


def load_manifest():
    if not os.path.exists(MANIFEST):
        sys.exit(f"{MANIFEST} not found -- run this from the Migration directory")
    with open(MANIFEST, encoding="utf-8") as fh:
        return json.load(fh).get("written", {})


def load_backup(name):
    """The writer's record of the change: {'previous_<FIELD>': ..., 'new_<FIELD>': ...}.
    NOT a snapshot of the record -- see the module docstring."""
    p = os.path.join(BACKUP_DIR, f"{name}.json")
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as fh:
        return json.load(fh)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2026-12-18T23:00:00Z",
                    help="window start for history and score rows (UTC, RFC3339)")
    a = ap.parse_args()

    written = load_manifest()
    if not written:
        sys.exit("manifest has no written rows")

    inst, H = login()
    ver = api_version(inst, H)
    ids = list(written.keys())
    print(f"org      : {inst}")
    print(f"records  : {len(ids)}")
    print(f"window   : {a.since} onwards\n")

    # ---------------------------------------------------------------- Q1
    print("=" * 78)
    print(f"1. Did the intended write land?  ({FIELD})")
    print("=" * 78)

    fields = ["Id", "Name", FIELD, "LastModifiedDate", "LastModifiedById"]
    rows, err = soql_in(inst, H, ver, "Interview__c", fields, "Id", ids)
    if err:
        fields = ["Id", "Name", FIELD]
        print(f"  (LastModifiedBy not readable, narrowing)")
        rows, err = soql_in(inst, H, ver, "Interview__c", fields, "Id", ids)
        if err:
            sys.exit(f"query failed: {str(err)[:300]}")
    live = {r["Id"]: r for r in rows}

    ok, wrong, absent, no_backup = [], [], [], []
    for sfid, row in written.items():
        name = row.get("name", sfid)
        cur = live.get(sfid)
        if not cur:
            absent.append(name)
            continue
        want = str(row.get("new") or "")
        got = str(cur.get(FIELD) or "")
        bak = load_backup(name)
        if bak is None:
            no_backup.append(name)
        prev = str((bak or {}).get(f"previous_{FIELD}") or "") if bak else None
        if got == want:
            ok.append((name, prev, got))
        else:
            wrong.append((name, prev, want, got))

    print(f"  holds the corrected value : {len(ok)}/{len(ids)}")
    if wrong:
        print(f"  DOES NOT MATCH           : {len(wrong)}")
        for name, prev, want, got in wrong:
            print(f"      {name}  expected {want!r}, found {got!r} (was {prev!r})")
    if absent:
        print(f"  not returned by query    : {len(absent)}  {', '.join(absent[:6])}")
    if no_backup:
        print(f"  no backup file           : {len(no_backup)}  {', '.join(no_backup[:6])}")
    changed_from_prev = [n for n, p, g in ok if p is not None and p != g]
    print(f"  value differs from the saved previous value : "
          f"{len(changed_from_prev)}/{len(ok)}")
    print("  (the rest already held the corrected id before the PATCH)")

    # ---------------------------------------------------------------- Q2
    print("\n" + "=" * 78)
    print("2. Did anything else on Interview__c move in the same window?")
    print("=" * 78)

    hist, herr = soql(
        inst, H, ver,
        f"SELECT ParentId, Field, OldValue, NewValue, CreatedDate, CreatedById "
        f"FROM {HISTORY_OBJ} "
        f"WHERE ParentId IN ({', '.join(chr(39) + i + chr(39) for i in ids)}) "
        f"AND CreatedDate >= {a.since} ORDER BY CreatedDate")

    verified = False
    if herr:
        print(f"  CANNOT VERIFY -- {HISTORY_OBJ} not queryable:")
        print(f"      {str(herr)[:220]}")
        print("  Field history tracking is either off for this object, or the")
        print("  integration user cannot read it. Nothing here proves other fields")
        print("  were untouched; it only means this check could not run.")
    elif not hist:
        print(f"  CANNOT VERIFY -- {HISTORY_OBJ} returned 0 rows.")
        print(f"  If tracking were on, our own {FIELD} writes would appear here, so")
        print("  zero rows means tracking is off for these fields rather than that")
        print("  nothing changed.")
    else:
        verified = True
        by_field = {}
        for h in hist:
            by_field.setdefault(h["Field"], []).append(h)
        print(f"  {len(hist)} tracked change(s) across {len(by_field)} field(s):")
        for f, hs in sorted(by_field.items(), key=lambda kv: -len(kv[1])):
            flag = "" if f == FIELD else "   <-- NOT OURS"
            print(f"      {f:34s} {len(hs):3d} change(s){flag}")
        others = {f: hs for f, hs in by_field.items() if f != FIELD}
        if others:
            print("\n  Changes to fields we did not write:")
            name_of = {s: r.get("name", s) for s, r in written.items()}
            for f, hs in others.items():
                for h in hs[:10]:
                    print(f"      {name_of.get(h['ParentId'], h['ParentId'])}  {f}: "
                          f"{str(h['OldValue'])[:24]!r} -> {str(h['NewValue'])[:24]!r}"
                          f"  {h['CreatedDate']}")
                if len(hs) > 10:
                    print(f"      ... and {len(hs) - 10} more on {f}")

    # ---------------------------------------------------------------- Q3
    print("\n" + "=" * 78)
    print("3. What did the Velocity lane create?")
    print("=" * 78)
    srows, serr = soql(inst, H, ver,
                       "SELECT Id, Name, CreatedDate FROM Velocity_Score_Result__c "
                       f"WHERE CreatedDate >= {a.since} ORDER BY CreatedDate")
    if serr:
        print(f"  query failed: {str(serr)[:200]}")
    else:
        print(f"  {len(srows)} Velocity_Score_Result__c row(s) created since {a.since}")
        print("  Created by the Apex endpoint when the lane posted, not by these")
        print("  scripts. Custom fields on this object are not readable by the")
        print("  integration user, so only Id/Name/CreatedDate can be shown.")

    # ---------------------------------------------------------------- verdict
    print("\n" + "=" * 78)
    print("VERDICT")
    print("=" * 78)
    print(f"  Intended write : {len(ok)}/{len(ids)} records hold the corrected {FIELD}"
          f"{' -- ' + str(len(wrong)) + ' MISMATCHED' if wrong else ''}")
    if verified:
        others = {h["Field"] for h in hist if h["Field"] != FIELD}
        if others:
            print(f"  Other fields   : {len(others)} other field(s) also changed in this")
            print(f"                   window: {', '.join(sorted(others))}")
        else:
            print(f"  Other fields   : VERIFIED -- field history shows {FIELD} only")
    else:
        print("  Other fields   : CANNOT VERIFY from here. Field history is not")
        print("                   available, and the backups hold only the one field's")
        print("                   old value, so there is no 'before' to diff against.")
        print("                   To settle it: ask a Salesforce admin to check the")
        print("                   Setup audit trail or enable history tracking on")
        print("                   Interview__c, or read LastModifiedById on these 27")
        print("                   records and confirm it is the integration user.")
    print("=" * 78)


if __name__ == "__main__":
    main()
