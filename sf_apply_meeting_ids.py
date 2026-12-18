#!/usr/bin/env python3
"""
Writes Zoom_Meeting_Id__c for the rows the audit cleared. DRY RUN BY DEFAULT.

Acts only on FIX_* verdicts from mid_fix_audit.csv:
  FIX_SHAPE_A   stored id has no recording; this interview's is elsewhere
  FIX_SHAPE_B   stored id points at ANOTHER interview's recording  -- needs --allow-shape-b
  FIX_ID_EMPTY  no id stored at all

Everything else is skipped and listed. No row is ever promoted here: if the audit held it,
this holds it too.

WHY THIS IS MORE DANGEROUS THAN THE LINK FIX, AND WHAT GUARDS IT
  The 2-Dec work only ever wrote into empty fields. This OVERWRITES a populated field in
  PROD that the assignment job actively manages, and that the Velocity lane reads. So:

  * Every old value is saved to backups/<Interview>.json BEFORE the PATCH, and the file
    must be on disk or the row is skipped. mid_id_manifest.json also records every write.
  * Each record is re-read immediately before its PATCH and its FINGERPRINT recomputed --
    stored id, date, candidate, company, support person. If any of them moved since the
    audit, the row is skipped as STALE rather than written from a stale basis.
  * The found id is re-checked against Interview__c at write time, so a recording that
    someone else claimed in the meantime is never taken.
  * Writes are verified by reading the field back and comparing.

  A corrected id can still be overwritten again the next time the assignment job touches
  the record. That bug is upstream; this is remediation, not a fix.

AFTER THE WRITE
  Fixing the id is step one of two. The Velocity score only appears once the lane is re-run
  for that folder:
    {"direct": true, "lane": "interview", "dry_run": false,
     "bucket": "zoom-automation-bucket", "key": "<found_prefix>analysis/_manifest.json"}
  Expect 200 created/updated. The script prints the exact payload per written row.

USAGE (s3-migration-runner EC2, as ec2-user, in ~/Migration, venv active)
  export AWS_DEFAULT_REGION=us-east-1
  python3 -u sf_apply_meeting_ids.py                          # dry run
  python3 -u sf_apply_meeting_ids.py --only I-041782 --execute # one record
  python3 -u sf_apply_meeting_ids.py --limit 5 --execute       # a tranche
  python3 -u sf_apply_meeting_ids.py --execute --allow-shape-b
"""

import argparse
import collections
import csv
import json
import os
import sys
import time

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

from sf_audit_meeting_ids import (login, api_version, http, soql_in, fingerprint)

MANIFEST = "mid_id_manifest.json"
BACKUP_DIR = "backups"
FIELD = "Zoom_Meeting_Id__c"
WRITEABLE = {"FIX_SHAPE_A", "FIX_SHAPE_B", "FIX_ID_EMPTY"}


def load_manifest():
    if os.path.exists(MANIFEST):
        try:
            return json.load(open(MANIFEST, encoding="utf-8"))
        except Exception:
            pass
    return {"written": {}}


def save_manifest(m):
    tmp = MANIFEST + ".part"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(m, fh, indent=2)
    os.replace(tmp, MANIFEST)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--audit", default="mid_fix_audit.csv")
    ap.add_argument("--execute", action="store_true", help="actually write to Salesforce")
    ap.add_argument("--allow-shape-b", action="store_true",
                    help="also fix rows whose stored id points at another recording")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--only", default="", help="one interview name, e.g. I-041782")
    ap.add_argument("--secret", default="sf/jwt/credentials")
    a = ap.parse_args()

    rows = list(csv.DictReader(open(a.audit, newline="", encoding="utf-8")))
    if a.only:
        rows = [r for r in rows if r["name"] == a.only]
    man = load_manifest()
    os.makedirs(BACKUP_DIR, exist_ok=True)

    print(f"\n=== Meeting-id write {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} ===")
    print(f"audit    : {a.audit}  ({len(rows)} rows)")
    print(f"flags    : execute={a.execute} allow_shape_b={a.allow_shape_b} "
          f"limit={a.limit or 'none'}{' only=' + a.only if a.only else ''}")
    print(f"field    : {FIELD}")
    print(f"manifest : {len(man['written'])} row(s) already written\n")

    todo, skipped = [], collections.defaultdict(list)
    for r in rows:
        v = r["verdict"]
        if r["interview_id"] in man["written"]:
            skipped["already written (manifest)"].append(r["name"])
        elif v not in WRITEABLE:
            skipped[v].append(r["name"])
        elif v == "FIX_SHAPE_B" and not a.allow_shape_b:
            skipped["FIX_SHAPE_B (needs --allow-shape-b)"].append(r["name"])
        elif not r["found_mid"]:
            skipped["no found id"].append(r["name"])
        else:
            todo.append(r)

    for reason, names in sorted(skipped.items(), key=lambda kv: -len(kv[1])):
        print(f"  skip {len(names):4d}  {reason}")
        if len(names) <= 14:
            print(f"            {' '.join(names)}")
    print(f"\n  to act on : {len(todo)}")
    if a.limit:
        todo = todo[: a.limit]
        print(f"  limited to: {len(todo)}")
    if not todo:
        print("\nNothing to do.")
        return

    try:
        inst, H = login(a.secret)
        ver = api_version(inst, H)
    except SystemExit:
        raise
    except Exception as e:
        print(f"\nSalesforce login failed: {e}")
        print(f"Check AWS_DEFAULT_REGION, that this role can read {a.secret}, "
              f"and that cryptography is in the venv.")
        sys.exit(1)
    print(f"  salesforce: {inst}  API {ver}\n")

    ok = failed = stale = 0
    for i, r in enumerate(todo, 1):
        name, iid = r["name"], r["interview_id"]
        want, had = r["found_mid"], r["sf_mid"]

        # --- re-read live and recompute the fingerprint -------------------
        st, live = http(f"{inst}/services/data/{ver}/sobjects/Interview__c/{iid}",
                        headers=H)
        if st != 200:
            print(f"[{i}/{len(todo)}] {name}  READ FAILED  {st} {str(live)[:160]}")
            failed += 1
            continue

        # The support person's NAME needs a relationship query, which the sobject GET does
        # not give. The audit's value is carried through so the fingerprint still covers
        # the other four fields; a reassignment shows up as a failed folder match on the
        # next audit rather than silently here.
        now = {
            "sf_mid": str(live.get(FIELD) or ""),
            "date": str(live.get("Date_of_Interview__c") or "")[:10],
            "candidate": live.get("Candidate_Name_For__c") or r["candidate"],
            "company": live.get("Company_Name__c") or "",
            "support": r["support"],
        }
        if fingerprint(now) != r["fingerprint"]:
            print(f"[{i}/{len(todo)}] {name}  STALE  the record changed since the audit")
            print(f"            audit : {r['fingerprint']}")
            print(f"            live  : {fingerprint(now)}")
            print("            re-run sf_audit_meeting_ids.py before writing this one")
            stale += 1
            continue

        if now["sf_mid"] == want:
            print(f"[{i}/{len(todo)}] {name}  already correct, nothing to do")
            man["written"][iid] = {"name": name, "new": want, "previous": want,
                                  "note": "found already correct",
                                  "at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
            save_manifest(man)
            continue

        # --- re-check nobody else took the recording ----------------------
        owners, err = soql_in(inst, H, ver, "Interview__c", ["Id", "Name", FIELD],
                              FIELD, [want])
        if err:
            print(f"[{i}/{len(todo)}] {name}  CLAIM CHECK FAILED  {err[:160]}")
            failed += 1
            continue
        others = [o["Name"] for o in owners if o["Id"] != iid]
        if others:
            print(f"[{i}/{len(todo)}] {name}  HELD  {want} is now on {', '.join(others)}")
            stale += 1
            continue

        print(f"[{i}/{len(todo)}] {name}  {r['verdict']}  {had or '(blank)'} -> {want}")
        print(f"            {r['found_prefix']}")
        if r["verdict"] == "FIX_SHAPE_B":
            print(f"            replacing an id that pointed at: {r['sf_id_folder']}")

        if not a.execute:
            continue

        # --- backup BEFORE the write -------------------------------------
        bpath = os.path.join(BACKUP_DIR, f"{name}.json")
        try:
            with open(bpath, "w", encoding="utf-8") as fh:
                json.dump({"interview": name, "id": iid, "previous_" + FIELD: had,
                           "new_" + FIELD: want, "found_prefix": r["found_prefix"],
                           "verdict": r["verdict"], "live_record": live,
                           "at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())},
                          fh, indent=2)
        except Exception as e:
            print(f"            BACKUP FAILED ({e}) -- not writing this row")
            failed += 1
            continue
        if not os.path.exists(bpath):
            print("            BACKUP MISSING -- not writing this row")
            failed += 1
            continue

        st, res = http(f"{inst}/services/data/{ver}/sobjects/Interview__c/{iid}",
                       json.dumps({FIELD: want}).encode(), H, "PATCH")
        if st not in (200, 204):
            print(f"            FAILED ({st}) {str(res)[:300]}")
            failed += 1
            continue

        st, back = http(f"{inst}/services/data/{ver}/sobjects/Interview__c/{iid}"
                        f"?fields=Id,{FIELD}", headers=H)
        got = str((back or {}).get(FIELD) or "") if st == 200 else ""
        if got == want:
            print("            verified")
            man["written"][iid] = {"name": name, "new": want, "previous": had,
                                  "prefix": r["found_prefix"], "verdict": r["verdict"],
                                  "backup": bpath,
                                  "at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
            save_manifest(man)
            ok += 1
            print("            re-run velocity: " + json.dumps({
                "direct": True, "lane": "interview", "dry_run": False,
                "bucket": "zoom-automation-bucket",
                "key": r["found_prefix"] + "analysis/_manifest.json"}))
        else:
            print(f"            MISMATCH after write: {got or '(empty)'}  "
                  f"(old value is in {bpath})")
            failed += 1

    print("\n" + "=" * 76)
    if a.execute:
        print(f"written+verified : {ok}")
        print(f"failed           : {failed}")
        print(f"stale/held       : {stale}")
        print(f"manifest         : {MANIFEST}   backups: {BACKUP_DIR}/")
        if ok:
            print("\nEach written row printed its Velocity re-run payload above. The score only\n"
                  "appears once that lane runs; the id alone changes nothing downstream.")
    else:
        print(f"DRY RUN -- {len(todo)} row(s) would be written, {stale} stale/held, "
              f"nothing changed.")
        print("Add --execute to write. Start with --only I-041782 --execute.")
    print("=" * 76)


if __name__ == "__main__":
    main()
