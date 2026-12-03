#!/usr/bin/env python3
"""
PHASE 2 -- writes Interview_Recording_Link__c for the rows the audit cleared.

DRY RUN BY DEFAULT. Nothing is written until --execute.

Acts only on verdicts from mid_audit.csv:

  FIX_LINK_EMPTY   link is empty, recording and shortlink both exist  -> written
  FIX_LINK_WRONG   link points at the OLD meeting id                  -> only with
                   --allow-overwrite, because replacing a recording link is the
                   one thing the other scripts in this repo never do

Every other verdict is skipped and listed. No row is ever "promoted" here --
if the audit held it, this script holds it too.

WHY IT RE-READS SALESFORCE BEFORE EACH WRITE
  The audit is a snapshot. Between audit and execute, somebody may have fixed a
  link by hand, or the assignment job may have moved the meeting id again. So
  each row is re-read immediately before its PATCH and skipped if the live
  state no longer matches what the audit saw. That makes a stale CSV safe to
  run rather than dangerous.

IDEMPOTENT
  Every successful write is appended to mid_fix_manifest.json. Re-running skips
  rows already written, so an interrupted run resumes cleanly.

USAGE (s3-migration-runner EC2, as ec2-user, in ~/Migration)
  source ~/venv/bin/activate
  export AWS_DEFAULT_REGION=us-east-1
  export DOWNLOAD_BASE_URL=https://yqygg7wc5g.execute-api.us-east-1.amazonaws.com/download

  python3 -u fix_mid_links.py                            # dry run, empty links only
  python3 -u fix_mid_links.py --allow-overwrite          # dry run, incl. the wrong ones
  python3 -u fix_mid_links.py --limit 3 --execute        # write 3, then check in Salesforce
  python3 -u fix_mid_links.py --execute --allow-overwrite
"""

import argparse
import base64
import collections
import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3

SF_SECRET = os.environ.get("SF_SECRET_NAME", "sf/jwt/credentials")
LINK_FIELD = os.environ.get("SF_INTERVIEW_LINK_FIELD", "Interview_Recording_Link__c")
MANIFEST = "mid_fix_manifest.json"
SL_ID_RE = re.compile(r"[?&]id=([A-Za-z0-9_-]+)")

WRITEABLE = {"FIX_LINK_EMPTY", "FIX_LINK_WRONG"}


# ---------------------------------------------------------------- Salesforce

def sf_login():
    import jwt  # PyJWT

    raw = boto3.client("secretsmanager").get_secret_value(SecretId=SF_SECRET)["SecretString"]
    c = json.loads(raw)
    login_url = (c.get("SF_LOGIN_URL") or "https://login.salesforce.com").rstrip("/")
    key = c.get("PRIVATE_KEY") or base64.b64decode(c["PRIVATE_KEY_B64"]).decode()
    assertion = jwt.encode(
        {"iss": c["SF_CLIENT_ID"], "sub": c["SF_USERNAME"], "aud": login_url,
         "exp": int(time.time()) + 300},
        key, algorithm="RS256")
    body = urllib.parse.urlencode(
        {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion}
    ).encode()
    req = urllib.request.Request(login_url + "/services/oauth2/token", data=body, method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        tok = json.loads(r.read())
    return tok["instance_url"].rstrip("/"), tok["access_token"]


def sf_call(instance, token, path, method="GET", payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Authorization": "Bearer " + token}
    if data:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(instance + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{e.code} {e.read().decode('utf-8', 'replace')[:500]}") from None


# ---------------------------------------------------------------- manifest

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


# ---------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--audit", default="mid_audit.csv")
    ap.add_argument("--execute", action="store_true", help="actually write to Salesforce")
    ap.add_argument("--allow-overwrite", action="store_true",
                    help="also replace links that point at the OLD meeting id")
    ap.add_argument("--limit", type=int, default=0, help="act on at most N rows")
    ap.add_argument("--only", default="", help="one interview name, e.g. I-042121")
    a = ap.parse_args()

    base_url = (os.environ.get("DOWNLOAD_BASE_URL") or "").strip().rstrip("/")
    if not base_url:
        print("DOWNLOAD_BASE_URL is not set -- the links written would be wrong. Set it to the\n"
              "same value the linker Lambda uses and re-run.")
        sys.exit(1)

    rows = list(csv.DictReader(open(a.audit, newline="", encoding="utf-8")))
    if a.only:
        rows = [r for r in rows if r["name"] == a.only]

    man = load_manifest()
    print(f"\n=== Link fix started {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} ===")
    print(f"audit     : {a.audit}  ({len(rows)} rows)")
    print(f"flags     : execute={a.execute} allow_overwrite={a.allow_overwrite} "
          f"limit={a.limit or 'none'}{' only=' + a.only if a.only else ''}")
    print(f"link field: {LINK_FIELD}")
    print(f"base url  : {base_url}")
    print(f"manifest  : {len(man['written'])} row(s) already written\n")

    todo, skipped = [], collections.defaultdict(list)
    for r in rows:
        v = r["verdict"]
        if r["interview_id"] in man["written"]:
            skipped["already written (manifest)"].append(r["name"])
        elif v not in WRITEABLE:
            skipped[v].append(r["name"])
        elif v == "FIX_LINK_WRONG" and not a.allow_overwrite:
            skipped["FIX_LINK_WRONG (needs --allow-overwrite)"].append(r["name"])
        elif not r["expected_link"]:
            skipped["no shortlink to write"].append(r["name"])
        else:
            todo.append(r)

    for reason, names in sorted(skipped.items(), key=lambda kv: -len(kv[1])):
        print(f"  skip {len(names):4d}  {reason}")
        if len(names) <= 12:
            print(f"            {' '.join(names)}")
    print(f"\n  to act on : {len(todo)}")
    if a.limit:
        todo = todo[: a.limit]
        print(f"  limited to: {len(todo)}")
    if not todo:
        print("\nNothing to do.")
        return

    # Login happens even in a dry run: the pre-write re-read below is what makes
    # a stale CSV safe, and it is read-only.
    try:
        instance, token = sf_login()
        ver = sf_call(instance, token, "/services/data/")[-1]["version"]
    except Exception as e:
        print(f"\nSalesforce login failed: {e}")
        print("Check AWS_DEFAULT_REGION, that this instance role can read "
              f"{SF_SECRET}, and that pyjwt + cryptography are in the venv.")
        sys.exit(1)
    print(f"  salesforce: {instance}  API v{ver}\n")

    ok = failed = stale = 0
    for i, r in enumerate(todo, 1):
        iid, name = r["interview_id"], r["name"]
        want = r["expected_link"]
        new_mid, old_mid = r["new_mid"], r["old_mid"]

        # --- re-read live state immediately before acting -----------------
        try:
            live = sf_call(instance, token, ver and
                           f"/services/data/v{ver}/sobjects/Interview__c/{iid}"
                           f"?fields=Id,Name,Zoom_Meeting_Id__c,{LINK_FIELD}")
        except Exception as e:
            print(f"[{i}/{len(todo)}] {name}  READ FAILED  {e}")
            failed += 1
            continue

        live_mid = str(live.get("Zoom_Meeting_Id__c") or "")
        live_link = str(live.get(LINK_FIELD) or "")
        live_sid = (SL_ID_RE.search(live_link).group(1) if SL_ID_RE.search(live_link) else "")
        want_sid = (SL_ID_RE.search(want).group(1) if SL_ID_RE.search(want) else "")

        if live_mid != new_mid:
            print(f"[{i}/{len(todo)}] {name}  STALE  meeting id is now {live_mid or '(blank)'}, "
                  f"audit saw {new_mid} -- re-run the audit")
            stale += 1
            continue
        if live_sid and live_sid == want_sid:
            print(f"[{i}/{len(todo)}] {name}  already correct, nothing to do")
            man["written"][iid] = {"name": name, "link": live_link, "note": "found already correct",
                                   "at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
            save_manifest(man)
            continue
        if live_link and r["verdict"] == "FIX_LINK_EMPTY":
            print(f"[{i}/{len(todo)}] {name}  STALE  link is no longer empty "
                  f"(now shortlink {live_sid or '?'}) -- re-run the audit")
            stale += 1
            continue
        if live_link and r["verdict"] == "FIX_LINK_WRONG" and live_sid != r["sf_link_shortlink"]:
            print(f"[{i}/{len(todo)}] {name}  STALE  link changed since the audit "
                  f"({r['sf_link_shortlink']} -> {live_sid}) -- re-run the audit")
            stale += 1
            continue

        action = "OVERWRITE" if live_link else "WRITE"
        print(f"[{i}/{len(todo)}] {name}  {action}  mid {old_mid} -> {new_mid}")
        print(f"            prefix {r['s3_prefix_new']}")
        if live_link:
            print(f"            from  {live_link}")
        print(f"            to    {want}")

        if not a.execute:
            continue

        try:
            sf_call(instance, token,
                    f"/services/data/v{ver}/sobjects/Interview__c/{iid}",
                    method="PATCH", payload={LINK_FIELD: want})
        except Exception as e:
            print(f"            FAILED  {e}")
            failed += 1
            continue

        # --- verify the write landed --------------------------------------
        try:
            back = sf_call(instance, token,
                           f"/services/data/v{ver}/sobjects/Interview__c/{iid}"
                           f"?fields=Id,{LINK_FIELD}")
            got = str(back.get(LINK_FIELD) or "")
        except Exception as e:
            print(f"            WROTE but could not verify: {e}")
            got = ""

        if got == want:
            print("            verified")
            man["written"][iid] = {"name": name, "link": want, "previous": live_link,
                                   "old_mid": old_mid, "new_mid": new_mid,
                                   "at": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
            save_manifest(man)
            ok += 1
        else:
            print(f"            MISMATCH after write: {got or '(empty)'}")
            failed += 1

    print("\n" + "=" * 72)
    if a.execute:
        print(f"written+verified : {ok}")
        print(f"failed           : {failed}")
        print(f"stale (skipped)  : {stale}")
        print(f"manifest         : {MANIFEST}")
        if failed:
            print("\nFailures above are per-row; nothing else was affected. A validation-rule\n"
                  "rejection here looks the same as the Host_Feedback__c one did on Sessions.")
    else:
        print(f"DRY RUN -- {len(todo)} row(s) would be written, {stale} stale, nothing changed.")
        print("Add --execute to write. Consider --limit 3 --execute first.")
    print("=" * 72)


if __name__ == "__main__":
    main()
