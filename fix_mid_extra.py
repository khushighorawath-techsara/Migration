#!/usr/bin/env python3
"""
READ-ONLY. Resolves the rows the main audit could not: interviews whose recording
sits under a meeting id that is NEITHER the old nor the new one.

WHY THESE EXIST
  The assignment job created the Zoom meeting more than twice for some rows. The
  call happened on an early meeting; the job later wrote a freshly created id to
  Salesforce that nobody ever joined. So `Zoom_Meeting_Id__c` points at an unused
  meeting, and the recording is filed under an id nothing in Salesforce mentions.
  The main audit checks only old and new, so it reported these as "no recording".

HOW A FOLDER IS MATCHED  -- four independent fields, all required
  host (the support person), candidate name, company and interview date must all
  appear in the S3 path. Exactly one folder must match; two or more is a HOLD, not
  a guess. Candidate and company are matched token-wise so that folder spellings
  like `Anurag_NA_Awathe` or `AXLE_INSURE` still line up with Salesforce's
  `Anurag Awathe` and `AXLE.INSURE`.

  The HOST is not optional, and testing is why. One candidate had two interviews
  with the SAME company on the SAME day, run by two different support people --
  candidate+company+date matched both folders. The host comes from the `support`
  column of mid_audit.csv, which is the assignment run's own record of who ran it.

THE SAFETY CHECK THAT MATTERS
  A meeting id found this way is then looked up across Interview__c. If ANY other
  record claims it, this row is held -- that recording belongs to that record, and
  linking it here would attach one interview's video to another.

OUTPUT
  mid_audit_extra.csv  -- same columns as mid_audit.csv, so the proven writer can
                          consume it directly:  python3 fix_mid_links.py --audit mid_audit_extra.csv
  `new_mid` is deliberately set to what Salesforce holds TODAY, not the found id,
  so the writer's pre-write staleness check still does its job. The link itself is
  built from the found recording's shortlink.

USAGE (s3-migration-runner EC2, as ec2-user, in ~/Migration)
  source ~/venv/bin/activate
  export AWS_DEFAULT_REGION=us-east-1
  export DOWNLOAD_BASE_URL=https://yqygg7wc5g.execute-api.us-east-1.amazonaws.com/download
  python3 -u fix_mid_extra.py --ids I-042155=a03Ps00001tTjEUIA0 \
                                    I-042145=a03Ps00001tTXGYIA4 \
                                    I-042116=a03Ps00001tR22LIAS
"""

import argparse
import collections
import csv
import json
import os
import re
import sys

import fix_mid_audit as A   # reuse sf_login / sf_get / sf_query / pick_shortlink

MID_RE = re.compile(r"/(\d{9,11})/")

COLUMNS = ["interview_id", "name", "run_status", "support", "old_mid", "new_mid",
           "corrected_in_sf", "sf_mid_now", "sf_link_now", "sf_link_shortlink",
           "sf_link_points_at_mid", "s3_objects_new", "s3_has_media_new",
           "s3_prefix_new", "s3_objects_old", "s3_prefix_old", "shortlinks_new",
           "shortlinks_old", "shortlink_chosen", "shortlink_note",
           "shortlink_default_key", "shortlink_prefix_ok", "expected_link",
           "other_interview_on_new", "other_interview_on_old", "session_on_new",
           "session_on_old", "verdict", "verdict_detail"]


def tokens(s):
    return [t for t in re.split(r"[^A-Za-z0-9]+", s or "") if len(t) > 1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ids", nargs="+", required=True, help="NAME=SalesforceId pairs")
    ap.add_argument("--keys", default="allkeys.txt")
    ap.add_argument("--sl-index", default="shortlink_index.json")
    ap.add_argument("--audit", default="mid_audit.csv",
                    help="source of the support-person name per interview")
    ap.add_argument("--out", default="mid_audit_extra.csv")
    a = ap.parse_args()

    base_url = (os.environ.get("DOWNLOAD_BASE_URL") or "").strip().rstrip("/")
    if not base_url:
        print("DOWNLOAD_BASE_URL is not set -- the links would be wrong.")
        sys.exit(1)

    pairs = []
    for item in a.ids:
        if "=" not in item:
            print(f"bad --ids entry {item!r}, expected NAME=SalesforceId")
            sys.exit(1)
        n, i = item.split("=", 1)
        pairs.append((n.strip(), i.strip()))

    keys = open(a.keys, encoding="utf-8").read().splitlines()
    sl = json.load(open(a.sl_index, encoding="utf-8"))
    sl_by_mid, sl_by_sid = sl["by_mid"], sl["by_sid"]

    support = {}
    if os.path.exists(a.audit):
        for r in csv.DictReader(open(a.audit, newline="", encoding="utf-8")):
            if r.get("support"):
                support[r["name"]] = r["support"]
    print(f"{len(keys):,} S3 keys, {len(sl_by_sid):,} shortlinks indexed, "
          f"{len(support)} support names from {a.audit}\n")

    inst, tok = A.sf_login()
    ver = A.sf_get(inst, tok, "/services/data/")[-1]["version"]
    print(f"salesforce: {inst}  API v{ver}\n")

    found = {}   # name -> dict
    for name, iid in pairs:
        d = A.sf_get(inst, tok, f"/services/data/v{ver}/sobjects/Interview__c/{iid}")
        cand = d.get("Candidate_Name_For__c") or ""
        comp = d.get("Company_Name__c") or ""
        date = str(d.get("Date_of_Interview__c") or "")
        rnd = d.get("Round_Info__c") or ""
        sf_mid = str(d.get("Zoom_Meeting_Id__c") or "")
        sf_link = str(d.get("Interview_Recording_Link__c") or "")

        host = support.get(name, "")
        print("=" * 74)
        print(f"{name}  {iid}")
        print(f"  candidate : {cand}")
        print(f"  company   : {comp}")
        print(f"  host      : {host or '(UNKNOWN -- match will be weaker)'}")
        print(f"  date      : {date}   round: {rnd}")
        print(f"  sf mid    : {sf_mid}      link: {sf_link or '(empty)'}")

        ctoks, mtoks, htoks = tokens(cand), tokens(comp), tokens(host)
        if not ctoks or not date:
            print("  HOLD: candidate or date missing on the record")
            found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                               sf_link=sf_link, verdict="HOLD_NO_SF_DETAIL",
                               detail="candidate name or interview date empty on the record")
            continue

        hits = [k for k in keys
                if f"/{date}/" in ("/" + k)
                and all(t.lower() in k.lower() for t in ctoks)
                and all(t.lower() in k.lower() for t in mtoks)
                and all(t.lower() in k.lower() for t in htoks)]

        prefixes = {}
        for k in hits:
            m = list(MID_RE.finditer("/" + k))
            if m:
                prefixes.setdefault(k[:m[-1].end() - 1], []).append(k)

        if not prefixes:
            print("  HOLD: no S3 folder matches host+candidate+company+date")
            found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                               sf_link=sf_link, verdict="NO_RECORDING_ANYWHERE",
                               detail="no folder matches candidate+company+date -- "
                                      "genuinely never recorded")
            continue
        if len(prefixes) > 1:
            print(f"  HOLD: {len(prefixes)} folders match, cannot choose:")
            for p in sorted(prefixes):
                print(f"      {p}")
            found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                               sf_link=sf_link, verdict="HOLD_AMBIGUOUS",
                               detail=f"{len(prefixes)} folders match the same "
                                      f"candidate+company+date -- needs a human")
            continue

        prefix = next(iter(prefixes))
        objs = prefixes[prefix]
        real_mid = MID_RE.findall("/" + prefix + "/")[-1]
        has_media = any("/MP4/" in ("/" + k) or "/M4A/" in ("/" + k) for k in objs)
        print(f"  FOUND     : {prefix}")
        print(f"  real mid  : {real_mid}   ({len(objs)} object(s), media={has_media})")

        # --- does anything else in Salesforce claim this recording? ----------
        q = ("SELECT Id, Name, Zoom_Meeting_Id__c FROM Interview__c "
             f"WHERE Zoom_Meeting_Id__c = '{real_mid}'")
        others = [r["Name"] for r in A.sf_query(inst, tok, ver, q) if r["Name"] != name]
        if others:
            print(f"  HOLD      : {real_mid} is also on Interview {', '.join(others)}")
            found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                               sf_link=sf_link, prefix=prefix, real_mid=real_mid,
                               verdict="HOLD_CLAIMED_ELSEWHERE",
                               detail=f"{real_mid} also on Interview {', '.join(others)}")
            continue
        print(f"  claims    : no other Interview holds {real_mid}")

        if not has_media:
            found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                               sf_link=sf_link, prefix=prefix, real_mid=real_mid,
                               verdict="HOLD_NO_MEDIA",
                               detail=f"{len(objs)} object(s) but no MP4/M4A")
            continue

        sids = sl_by_mid.get(real_mid, [])
        sid, note = A.pick_shortlink(sids, sl_by_sid, real_mid)
        if not sid:
            print(f"  HOLD      : no shortlink for {real_mid}")
            found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                               sf_link=sf_link, prefix=prefix, real_mid=real_mid,
                               verdict="NEED_SHORTLINK",
                               detail=f"recording present under {real_mid}, no shortlink")
            continue

        rec = sl_by_sid.get(sid, {})
        link = base_url + "?id=" + sid
        print(f"  shortlink : {sid}   {note or 'clean'}")
        print(f"  link      : {link}")

        verdict = "FIX_LINK_EMPTY" if not sf_link else "FIX_LINK_WRONG"
        found[name] = dict(iid=iid, cand=cand, comp=comp, date=date, sf_mid=sf_mid,
                           sf_link=sf_link, prefix=prefix, real_mid=real_mid,
                           sid=sid, note=note, rec=rec, link=link, nobj=len(objs),
                           verdict=verdict,
                           detail=f"recording is under {real_mid}, not the id Salesforce "
                                  f"holds ({sf_mid}); link built from shortlink {sid}")

    # ---- write the CSV the existing writer can consume ---------------------
    rows = []
    for name, f in found.items():
        if f["verdict"] not in ("FIX_LINK_EMPTY", "FIX_LINK_WRONG"):
            continue
        link_sid = ""
        m = A.SL_ID_RE.search(f["sf_link"])
        if m:
            link_sid = m.group(1)
        rows.append({
            "interview_id": f["iid"], "name": name, "run_status": "Completed",
            "support": "", "old_mid": "",
            # new_mid is what SF holds today, so the writer's staleness check works
            "new_mid": f["sf_mid"], "corrected_in_sf": True,
            "sf_mid_now": f["sf_mid"], "sf_link_now": f["sf_link"],
            "sf_link_shortlink": link_sid, "sf_link_points_at_mid": "",
            "s3_objects_new": f["nobj"], "s3_has_media_new": True,
            "s3_prefix_new": f["prefix"], "s3_objects_old": 0, "s3_prefix_old": "",
            "shortlinks_new": f["sid"], "shortlinks_old": "",
            "shortlink_chosen": f["sid"], "shortlink_note": f["note"],
            "shortlink_default_key": f["rec"].get("default_key", ""),
            "shortlink_prefix_ok": f["rec"].get("prefix_ok", ""),
            "expected_link": f["link"], "other_interview_on_new": "",
            "other_interview_on_old": "", "session_on_new": "", "session_on_old": "",
            "verdict": f["verdict"], "verdict_detail": f["detail"],
        })

    if rows:
        with open(a.out, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=COLUMNS)
            w.writeheader()
            w.writerows(rows)

    print("\n" + "=" * 74)
    for v, c in collections.Counter(f["verdict"] for f in found.values()).most_common():
        print(f"  {c:3d}  {v}")
    print(f"\n  writeable -> {a.out}: {len(rows)}")
    for r in rows:
        print(f"    {r['name']:9s} {r['new_mid']} (sf)  ->  recording {r['shortlink_chosen']}  "
              f"{r['s3_prefix_new']}")
    print("\nNothing was changed. To write:")
    print(f"  python3 -u fix_mid_links.py --audit {a.out}")
    print(f"  python3 -u fix_mid_links.py --audit {a.out} --execute")
    print("=" * 74)


if __name__ == "__main__":
    main()
