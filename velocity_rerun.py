#!/usr/bin/env python3
"""
Re-runs the Velocity interview lane for every record whose Zoom_Meeting_Id__c was corrected.

DRY RUN BY DEFAULT: prints the payloads and changes nothing. --execute invokes the Lambda.

WHY THIS EXISTS
  Correcting the meeting id does nothing on its own. The score only appears once the
  interview lane re-reads that folder's analysis manifest and posts to Salesforce. One
  payload per corrected record, read straight from mid_id_manifest.json so the folder
  comes from what was actually written, not from a log.

WHAT IT CHECKS BEFORE EACH CALL
  * the folder has analysis/_manifest.json -- without it the lane has nothing to post, so
    the row is skipped and named rather than invoked and silently wasted
  * the response body is parsed, not just the HTTP envelope: `aws lambda invoke` returns
    StatusCode 200 even when the function itself returns 400 MEETING_MISMATCH, so the
    inner statusCode is what decides pass or fail here

USAGE (s3-migration-runner EC2, as ec2-user, in ~/Migration, venv active)
  export AWS_DEFAULT_REGION=us-east-1
  aws lambda list-functions --query "Functions[?contains(FunctionName,'velocity')].FunctionName" --output text

  python3 -u velocity_rerun.py                                   # print payloads only
  python3 -u velocity_rerun.py --function <name> --only I-041782 --execute
  python3 -u velocity_rerun.py --function <name> --execute

If the role cannot invoke Lambda, the dry run still prints every payload ready to paste as
a console test event, one per record.
"""

import argparse
import collections
import json
import os
import sys
import time

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import boto3

BUCKET = "zoom-automation-bucket"
MANIFEST = "mid_id_manifest.json"
RESULTS = "velocity_rerun_results.json"


def payload_for(prefix):
    return {"direct": True, "lane": "interview", "dry_run": False,
            "bucket": BUCKET, "key": prefix + "analysis/_manifest.json"}


def inner_status(raw):
    """The lane's own answer, not the invoke envelope. Returns (outcome, code, text).

    outcome is "posted", "refused" or "unknown".

    The interview lane replies FLAT, with its own key names:
        {"posted": true, "http_status": 200, "action": "created", "result_id": "..."}
        {"refused": "PERSON_MISMATCH", "message": "...", "refused_key": "..."}
    It does not use the API-Gateway-style {"statusCode": ..., "body": ...} shape, so
    looking only for statusCode reports every success as a failure. The wrapped shape is
    still handled in case another lane or a future version returns it.
    """
    try:
        body = json.loads(raw)
    except Exception:
        return "unknown", None, raw[:300]
    if not isinstance(body, dict):
        return "unknown", None, str(body)[:300]

    if body.get("refused"):
        return "refused", body.get("http_status"), json.dumps(body)[:400]
    if "posted" in body or "http_status" in body:
        code = body.get("http_status")
        ok = bool(body.get("posted")) and code in (200, 201)
        return ("posted" if ok else "unknown"), code, json.dumps(body)[:400]

    # wrapped shape
    code = body.get("statusCode", body.get("status"))
    inner = body.get("body")
    if isinstance(inner, str):
        try:
            inner = json.loads(inner)
        except Exception:
            pass
    text = json.dumps(inner if inner is not None else body)[:400]
    if code in (200, 201):
        return "posted", code, text
    if code is not None:
        return "refused", code, text
    return "unknown", None, text


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", default=MANIFEST)
    ap.add_argument("--keys", default="allkeys.txt")
    ap.add_argument("--function", default="", help="the Velocity lane's Lambda name")
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    man = json.load(open(a.manifest, encoding="utf-8"))["written"]
    rows = [{"iid": k, **v} for k, v in man.items() if v.get("prefix")]
    rows.sort(key=lambda r: r["name"])
    if a.only:
        rows = [r for r in rows if r["name"] == a.only]

    keys = set()
    if os.path.exists(a.keys):
        keys = set(open(a.keys, encoding="utf-8").read().splitlines())

    print(f"\n=== Velocity re-run {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} ===")
    print(f"manifest : {a.manifest}  ({len(rows)} corrected record(s))")
    print(f"flags    : execute={a.execute} function={a.function or '(none)'}"
          f"{' only=' + a.only if a.only else ''} limit={a.limit or 'none'}\n")

    todo, skipped = [], []
    for r in rows:
        if keys and (r["prefix"] + "analysis/_manifest.json") not in keys:
            skipped.append(r["name"])
        else:
            todo.append(r)
    if skipped:
        print(f"  skip {len(skipped)}  no analysis/_manifest.json -- the lane would have "
              f"nothing to post")
        print(f"        {' '.join(skipped)}")
        print("        their ids are corrected; the score waits on the analysis running\n")
    if a.limit:
        todo = todo[: a.limit]
    print(f"  to run : {len(todo)}\n")
    if not todo:
        print("Nothing to do.")
        return

    if not a.execute:
        for r in todo:
            print(f"--- {r['name']}  (meeting {r['new']})")
            print(json.dumps(payload_for(r["prefix"])))
        print(f"\nDRY RUN -- {len(todo)} payload(s) above, nothing invoked.")
        print("Paste one as a console test event, or re-run with --function <name> --execute.")
        return

    if not a.function:
        print("--execute needs --function. Find it with:")
        print("  aws lambda list-functions "
              "--query \"Functions[?contains(FunctionName,'velocity')].FunctionName\" --output text")
        sys.exit(1)

    lam = boto3.client("lambda")
    out, counts = [], collections.Counter()
    for i, r in enumerate(todo, 1):
        pl = payload_for(r["prefix"])
        print(f"[{i}/{len(todo)}] {r['name']}  meeting {r['new']}")
        try:
            resp = lam.invoke(FunctionName=a.function, InvocationType="RequestResponse",
                              Payload=json.dumps(pl).encode())
        except Exception as e:
            name = e.__class__.__name__
            print(f"            INVOKE FAILED  {name}: {str(e)[:200]}")
            if "AccessDenied" in str(e) or "AccessDenied" in name:
                print("            this role cannot invoke Lambda -- re-run without --execute")
                print("            and paste the payloads as console test events instead")
                sys.exit(1)
            counts["invoke_failed"] += 1
            out.append({**pl, "name": r["name"], "result": f"{name}: {e}"})
            continue

        raw = resp["Payload"].read().decode("utf-8", "replace")
        ferr = resp.get("FunctionError")
        outcome, code, text = inner_status(raw)
        if ferr:
            outcome = "unknown"
        counts[outcome] += 1
        refused_as = ""
        if outcome == "refused":
            try:
                refused_as = json.loads(text).get("refused") or ""
            except Exception:
                pass
            counts[f"refused:{refused_as or 'unspecified'}"] += 1
        label = {"posted": "POSTED ", "refused": "REFUSED", "unknown": "UNKNOWN"}[outcome]
        print(f"            {label} {text[:190]}")
        if ferr:
            print(f"            FunctionError: {ferr}")
        out.append({"name": r["name"], "meeting": r["new"], "key": pl["key"],
                    "outcome": outcome, "refused_as": refused_as,
                    "status": code, "response": text, "function_error": ferr})

    with open(RESULTS, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2)

    print("\n" + "=" * 76)
    for k in ("posted", "refused", "unknown", "invoke_failed"):
        if counts.get(k):
            print(f"  {counts[k]:4d}  {k}")
    for k, v in sorted(counts.items()):
        if k.startswith("refused:"):
            print(f"        {v:3d}  {k.split(':', 1)[1]}")
    print(f"\n  results: {RESULTS}")
    if counts.get("refused"):
        print("\n  A refusal is the lane declining, NOT this fix failing -- the meeting id is")
        print("  correct and the recording was found. What each reason means:")
        print("    MEETING_MISMATCH  Salesforce still disagrees with the recording (the only")
        print("                      reason that would point back at the id fix)")
        print("    NO_SF_ID          the S3 export carries no interview.sf_record_id, and the")
        print("                      lane's lookup-by-meeting-id fallback is off in prod")
        print("                      (SF_INTERVIEW_MEETING_FIELD unset: Read on Interview__c")
        print("                      was never granted to the integration user)")
        print("    PERSON_MISMATCH   no Interview Support Person on the Salesforce record, so")
        print("                      there is nobody to attribute the score to")
        print("    NO_PARAMETERS     the score file is empty -- needs re-analysis")
        print("  Each refusal is filed under velocity/interviews/refused/<date>/ in")
        print("  velocity-portal-preprod and is never retried automatically.")
    print("=" * 76)


if __name__ == "__main__":
    main()
