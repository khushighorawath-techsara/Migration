#!/usr/bin/env python3
"""
PHASE 1 -- READ-ONLY audit of the corrected-meeting-id interviews.

Reads the assignment run's JSON (the one that fixed Zoom_Meeting_Id__c on
Interview__c), then checks Salesforce, S3 and the shortlink store, and writes
one verdict per row. Nothing is created, changed or deleted anywhere.

WHY A SEPARATE AUDIT
  The links were written by the linker, which matches an S3 upload to an
  Interview by meeting id. While Salesforce held the WRONG id, the real
  recording landed in S3 and matched nothing -- so the link was never written.
  A few records may instead hold a link built from the OLD meeting's recording,
  which is worse than empty: it looks right and plays the wrong interview.

  Those two cases need opposite handling (write vs overwrite), and overwriting
  a recording link is the one thing every other script in this repo refuses to
  do. So the verdict is decided here, on evidence, before anything writes.

WHAT IT CHECKS PER ROW
  1. Salesforce really does hold the NEW id now (proves the correction landed).
  2. What Interview_Recording_Link__c holds today, and which meeting that
     link's shortlink actually points at.
  3. Whether S3 has objects under the NEW id, and under the OLD id.
  4. Whether a shortlink already exists for the NEW id's recording.
  5. Whether any OTHER Interview or Session claims the NEW or OLD id -- so we
     can never take a recording that belongs to a different record.

USAGE (s3-migration-runner EC2, as ec2-user, in ~/Migration)
  source ~/venv/bin/activate
  export AWS_DEFAULT_REGION=us-east-1
  export DOWNLOAD_BASE_URL=https://yqygg7wc5g.execute-api.us-east-1.amazonaws.com/download
  python3 -u fix_mid_audit.py --json 2026-12-03T18-24-35Z.json

  --keys FILE        S3 key index, one key per line. Built if missing (slow,
                     a few minutes) and reused on later runs.
  --sl-index FILE    shortlink meeting-id index, cached as JSON. Built if
                     missing (~27k small reads, threaded) and reused.
  --include-skipped  also audit the not_updated rows (reporting only; their
                     Salesforce id was NOT corrected, so they can never be fixed
                     from here)

OUTPUTS
  mid_audit.csv          one row per interview, with the verdict
  mid_audit_summary.txt  the console summary, saved
  sample_shortlink.json  one real shortlink JSON, so the exact schema is on
                         record before anything would ever create one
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

BUCKET = "zoom-automation-bucket"
SF_SECRET = os.environ.get("SF_SECRET_NAME", "sf/jwt/credentials")
SHORTLINK_PREFIX = "shortlinks/"
MID_RE = re.compile(r"/(\d{9,11})/")
SL_ID_RE = re.compile(r"[?&]id=([A-Za-z0-9_-]+)")
MEDIA_DIRS = ("MP4", "M4A", "TRANSCRIPT", "CHAT")

s3 = boto3.client("s3")


# ---------------------------------------------------------------- Salesforce

def sf_login():
    """JWT bearer flow, same credentials the Lambdas use. Returns (instance, token)."""
    import jwt  # PyJWT

    raw = boto3.client("secretsmanager").get_secret_value(SecretId=SF_SECRET)["SecretString"]
    c = json.loads(raw)
    client_id = c["SF_CLIENT_ID"]
    username = c["SF_USERNAME"]
    login_url = (c.get("SF_LOGIN_URL") or "https://login.salesforce.com").rstrip("/")
    key = c.get("PRIVATE_KEY") or base64.b64decode(c["PRIVATE_KEY_B64"]).decode()

    assertion = jwt.encode(
        {"iss": client_id, "sub": username, "aud": login_url, "exp": int(time.time()) + 300},
        key,
        algorithm="RS256",
    )
    body = urllib.parse.urlencode(
        {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion}
    ).encode()
    req = urllib.request.Request(login_url + "/services/oauth2/token", data=body, method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        tok = json.loads(r.read())
    return tok["instance_url"].rstrip("/"), tok["access_token"]


def sf_get(instance, token, path):
    req = urllib.request.Request(instance + path, headers={"Authorization": "Bearer " + token})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{e.code} {e.read().decode('utf-8', 'replace')[:400]}") from None


def sf_query(instance, token, ver, soql):
    """Runs one SOQL and follows nextRecordsUrl."""
    out = []
    path = f"/services/data/v{ver}/query/?q=" + urllib.parse.quote(soql)
    while True:
        r = sf_get(instance, token, path)
        out += r.get("records", [])
        nxt = r.get("nextRecordsUrl")
        if not nxt:
            return out
        path = nxt


def sf_query_in(instance, token, ver, obj, fields, field, values, chunk=200):
    """SELECT fields FROM obj WHERE field IN (values), batched.

    SOQL is all-or-nothing -- a single unreadable field fails the whole query --
    so keep `fields` to what the integration user is known to read.
    """
    vals = [v for v in dict.fromkeys(values) if v]
    recs = []
    for i in range(0, len(vals), chunk):
        part = vals[i : i + chunk]
        lst = ", ".join("'" + v.replace("'", r"\'") + "'" for v in part)
        recs += sf_query(instance, token, ver,
                         f"SELECT {', '.join(fields)} FROM {obj} WHERE {field} IN ({lst})")
    return recs


# ------------------------------------------------------------------ S3 index

def build_key_index(path):
    n = 0
    tmp = path + ".part"
    with open(tmp, "w", encoding="utf-8") as fh:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
            for o in page.get("Contents", []):
                fh.write(o["Key"] + "\n")
                n += 1
            if n and n % 100000 == 0:
                print(f"    ...{n:,} keys", flush=True)
    os.replace(tmp, path)
    return n


def load_keys_for(path, wanted):
    """meeting id -> [keys]. Only ids in `wanted` are kept."""
    idx = collections.defaultdict(list)
    total = 0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            key = line.rstrip("\n")
            if not key:
                continue
            total += 1
            for m in MID_RE.finditer("/" + key):
                if m.group(1) in wanted:
                    idx[m.group(1)].append(key)
    return idx, total


def meeting_prefix(keys):
    """The '.../{meeting_id}/' prefix shared by a meeting's objects."""
    for k in keys:
        m = list(MID_RE.finditer("/" + k))
        if m:
            return k[: m[-1].end() - 1]
    return ""


# ----------------------------------------------------------- shortlink index

SL_INDEX_VERSION = 3  # bump when the cached fields change, so stale caches rebuild


def _sl_read(key):
    """One shortlink JSON -> (shortlink_id, record). None if unreadable."""
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        p = json.loads(body)
    except Exception:
        return None
    mid = str(p.get("meeting_id") or p.get("meeting_id_raw") or "").strip()
    pref = str(p.get("prefix") or "")
    dkey = str(p.get("default_key") or "")
    if not mid:
        # fall back to the id embedded in the path
        for hay in (dkey, pref):
            m = list(MID_RE.finditer("/" + hay))
            if m:
                mid = m[-1].group(1)
                break
    return (os.path.basename(key)[:-5], {
        "meeting_id": mid,
        "prefix": pref,
        "default_key": dkey,
        "created_at": str(p.get("created_at") or ""),
        "department": str(p.get("department") or ""),
        # The download service validates default_key.startswith(prefix). Some
        # shortlinks written before the type folder was added to the prefix
        # builders fail that check. The service now derives the prefix at read
        # time so these still resolve, but a mismatch is worth surfacing.
        "prefix_ok": bool(dkey) and bool(pref) and dkey.startswith(pref),
    })


def build_shortlink_index(path, workers=32):
    from concurrent.futures import ThreadPoolExecutor

    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=SHORTLINK_PREFIX):
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".json")]
    print(f"    {len(keys):,} shortlink files to read", flush=True)

    by_mid = collections.defaultdict(list)
    by_sid = {}
    done = unread = 0
    with ThreadPoolExecutor(workers) as ex:
        for res in ex.map(_sl_read, keys):
            done += 1
            if done % 5000 == 0:
                print(f"    ...{done:,}/{len(keys):,}", flush=True)
            if not res:
                unread += 1
                continue
            sid, rec = res
            by_sid[sid] = rec
            if rec["meeting_id"]:
                by_mid[rec["meeting_id"]].append(sid)
    if unread:
        print(f"    {unread} shortlink file(s) could not be read")
    data = {"v": SL_INDEX_VERSION, "by_mid": dict(by_mid), "by_sid": by_sid}
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh)
    return data


def pick_shortlink(sids, by_sid, mid):
    """Choose ONE shortlink for a meeting, deterministically.

    A meeting can legitimately have several -- each is randomly generated and
    each works -- so "whichever came first" is not good enough. Preference:

      1. default_key sits under THIS meeting id          (not a neighbour's)
      2. it is an MP4                                    (the recording itself)
      3. it is not analysis-video.mp4                    (that is the annotated
         render; every .mp4 upload re-triggers the linker, which is how the
         annotated file ends up overwriting a recording URL)
      4. newest created_at

    Returns (sid, note) or ("", reason).
    """
    if not sids:
        return "", "no shortlink for this meeting id"

    def score(sid):
        r = by_sid.get(sid, {})
        dk = r.get("default_key", "")
        return (
            1 if f"/{mid}/" in ("/" + dk) else 0,
            1 if dk.lower().endswith(".mp4") else 0,
            0 if os.path.basename(dk).lower() == "analysis-video.mp4" else 1,
            r.get("created_at", ""),
        )

    ranked = sorted(sids, key=score, reverse=True)
    best = ranked[0]
    r = by_sid.get(best, {})
    dk = r.get("default_key", "")
    notes = []
    if f"/{mid}/" not in ("/" + dk):
        notes.append("WARNING default_key is not under this meeting id")
    if os.path.basename(dk).lower() == "analysis-video.mp4":
        notes.append("WARNING points at the annotated analysis video")
    if not dk.lower().endswith(".mp4"):
        notes.append("not an mp4")
    if not r.get("prefix_ok", True):
        notes.append("prefix/default_key mismatch (resolves, but worth repairing)")
    if len(sids) > 1:
        notes.append(f"chosen from {len(sids)}")
    return best, "; ".join(notes)


# ----------------------------------------------------------- decision table

def decide(r, in_sf, sf_mid, sf_link, link_sid, link_mid,
           new_keys, old_keys, has_media_new, sl_pick, other_new):
    """One row -> (verdict, detail). Pure: no AWS, no Salesforce, so it is testable.

    Order matters. Every gate that could make a write unsafe is checked BEFORE
    any gate that could clear one, so a row can only reach FIX_* once the
    correction is confirmed in Salesforce, the id belongs to nobody else, and
    the recording is really there.
    """
    if not in_sf:
        return "ERROR_NOT_IN_SF", "Interview__c Id not readable"
    if not r["corrected_in_sf"]:
        return ("SKIPPED_BY_RUN",
                f"{r.get('outcome', '')}; SF still holds {sf_mid or '(blank)'} "
                f"-- not fixable from here")
    if sf_mid != r["new_mid"]:
        return ("HOLD_SF_MISMATCH",
                f"SF holds {sf_mid or '(blank)'}, run says {r['new_mid']} "
                f"-- correction not in place")
    if other_new:
        return "HOLD_CLAIMED_ELSEWHERE", "new id also on Interview " + ", ".join(other_new)
    # Checked BEFORE the recording checks on purpose. A link pointing at a third
    # meeting is the most dangerous state there is -- the record shows a playable
    # recording of the wrong call -- and it must not be masked by "no recording
    # under the new id", which is a milder finding about a different question.
    if sf_link and link_mid and link_mid not in (r["new_mid"], r["old_mid"]):
        return ("HOLD_LINK_FOREIGN",
                f"link points at {link_mid}, which is neither the old ({r['old_mid']}) nor the "
                f"new ({r['new_mid']}) id (shortlink {link_sid}) -- the record is showing some "
                f"other meeting; investigate before touching")
    if not new_keys and not old_keys:
        return ("NO_RECORDING_ANYWHERE",
                "nothing in S3 under either id -- check Zoom cloud, may never have recorded")
    if not new_keys:
        return ("HOLD_NO_REC_UNDER_NEW",
                f"nothing under new id; {len(old_keys)} object(s) under OLD id "
                f"{r['old_mid']} -- confirm which meeting was really used")
    if not has_media_new:
        return ("HOLD_NO_MEDIA_UNDER_NEW",
                f"{len(new_keys)} object(s) under new id but no MP4/M4A -- incomplete upload")
    if not sl_pick:
        return ("NEED_SHORTLINK",
                "recording present, no shortlink yet -- create with backfill, then re-audit")
    if link_mid and link_mid == r["new_mid"]:
        return "OK_ALREADY_CORRECT", "link already resolves to the new id"
    if not sf_link:
        return "FIX_LINK_EMPTY", f"link empty; shortlink {sl_pick} ready"
    if link_mid and link_mid == r["old_mid"]:
        return ("FIX_LINK_WRONG",
                f"link points at OLD id {r['old_mid']} (shortlink {link_sid}) "
                f"-- plays the wrong interview; replace with {sl_pick}")
    return ("HOLD_LINK_UNRESOLVED",
            f"link present but its shortlink {link_sid or '(none parsed)'} is not in the "
            f"index -- cannot tell what it points at")


# ---------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", required=True, help="the assignment run's JSON")
    ap.add_argument("--keys", default="allkeys.txt")
    ap.add_argument("--sl-index", default="shortlink_index.json")
    ap.add_argument("--out", default="mid_audit.csv")
    ap.add_argument("--include-skipped", action="store_true")
    ap.add_argument("--workers", type=int, default=32)
    a = ap.parse_args()

    base_url = (os.environ.get("DOWNLOAD_BASE_URL") or "").strip().rstrip("/")
    if not base_url:
        print("DOWNLOAD_BASE_URL is not set. Set it to the same value the linker Lambda uses,\n"
              "or the expected links printed here will not match the real ones.")
        sys.exit(1)

    run = json.load(open(a.json, encoding="utf-8"))
    rows = []
    for u in run.get("updated", []):
        rows.append({
            "interview_id": u["interview_id"], "name": u["name"],
            "run_status": u.get("status", ""), "support": u.get("support_person", ""),
            "old_mid": (u.get("old") or {}).get("Zoom_Meeting_Id__c", ""),
            "new_mid": (u.get("new") or {}).get("Zoom_Meeting_Id__c", ""),
            "corrected_in_sf": True,
        })
    if a.include_skipped:
        for n in run.get("not_updated", []):
            rows.append({
                "interview_id": n["interview_id"], "name": n["name"],
                "run_status": n.get("status", ""),
                "support": n.get("salesforce_support_person", ""),
                "old_mid": (n.get("old") or {}).get("Zoom_Meeting_Id__c", ""),
                "new_mid": (n.get("new") or {}).get("Zoom_Meeting_Id__c", ""),
                "corrected_in_sf": False,
                "outcome": n.get("outcome", ""),
            })

    print(f"\n=== Audit started {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} ===")
    print(f"source JSON : {a.json}")
    print(f"rows        : {len(rows)}  "
          f"({sum(1 for r in rows if r['corrected_in_sf'])} corrected in SF)")

    all_mids = {r["new_mid"] for r in rows} | {r["old_mid"] for r in rows}
    all_mids.discard("")

    # ---- Salesforce -------------------------------------------------------
    print("\n[1/4] Salesforce")
    try:
        instance, token = sf_login()
        ver = sf_get(instance, token, "/services/data/")[-1]["version"]
    except Exception as e:
        print(f"    login FAILED: {e}")
        print(f"    Check AWS_DEFAULT_REGION, that this instance role can read {SF_SECRET},")
        print("    and that pyjwt + cryptography are installed in the venv.")
        sys.exit(1)
    print(f"    connected: {instance}  API v{ver}")

    iv_by_id = {r["Id"]: r for r in sf_query_in(
        instance, token, ver, "Interview__c",
        ["Id", "Name", "Zoom_Meeting_Id__c", "Interview_Recording_Link__c"],
        "Id", [r["interview_id"] for r in rows])}
    print(f"    Interview__c read by Id      : {len(iv_by_id)}")

    claim_iv = collections.defaultdict(list)
    for r in sf_query_in(instance, token, ver, "Interview__c",
                         ["Id", "Name", "Zoom_Meeting_Id__c"],
                         "Zoom_Meeting_Id__c", sorted(all_mids)):
        claim_iv[str(r.get("Zoom_Meeting_Id__c") or "")].append(r["Name"])
    print(f"    Interview__c claiming any id : {sum(len(v) for v in claim_iv.values())}")

    claim_se = collections.defaultdict(list)
    try:
        for r in sf_query_in(instance, token, ver, "Session__c",
                             ["Id", "Name", "External_Meeting_ID__c"],
                             "External_Meeting_ID__c", sorted(all_mids)):
            claim_se[str(r.get("External_Meeting_ID__c") or "")].append(r["Name"])
        print(f"    Session__c claiming any id   : {sum(len(v) for v in claim_se.values())}")
    except Exception as e:
        print(f"    Session__c check SKIPPED     : {e}")

    # ---- S3 ---------------------------------------------------------------
    print("\n[2/4] S3 key index")
    if not os.path.exists(a.keys):
        print(f"    building {a.keys} (one full listing, a few minutes)")
        n = build_key_index(a.keys)
        print(f"    {n:,} keys written")
    else:
        print(f"    reusing {a.keys}  "
              f"(delete it to rebuild; it is a snapshot, not live)")
    kidx, scanned = load_keys_for(a.keys, all_mids)
    print(f"    scanned {scanned:,} keys, matched {len(kidx)} of {len(all_mids)} meeting ids")

    # ---- shortlinks -------------------------------------------------------
    print("\n[3/4] shortlink index")
    sl = None
    if os.path.exists(a.sl_index):
        try:
            sl = json.load(open(a.sl_index, encoding="utf-8"))
        except Exception:
            sl = None
        if sl and sl.get("v") != SL_INDEX_VERSION:
            print(f"    {a.sl_index} is an older format (v{sl.get('v')}), rebuilding")
            sl = None
        elif sl:
            print(f"    reusing {a.sl_index} ({len(sl['by_sid']):,} shortlinks)")
    if sl is None:
        print(f"    building {a.sl_index}")
        sl = build_shortlink_index(a.sl_index, a.workers)
        print(f"    {len(sl['by_sid']):,} shortlinks indexed")
    sl_by_mid, sl_by_sid = sl["by_mid"], sl["by_sid"]

    for r in rows:
        sids = sl_by_mid.get(r["new_mid"], [])
        if sids:
            with open("sample_shortlink.json", "w", encoding="utf-8") as fh:
                json.dump([{"shortlink_key": SHORTLINK_PREFIX + s + ".json", **sl_by_sid[s]}
                           for s in sids], fh, indent=2)
            break

    # ---- verdicts ---------------------------------------------------------
    print("\n[4/4] verdicts")
    out = []
    for r in rows:
        new_keys = kidx.get(r["new_mid"], [])
        old_keys = kidx.get(r["old_mid"], [])
        sf = iv_by_id.get(r["interview_id"])

        sf_mid = str((sf or {}).get("Zoom_Meeting_Id__c") or "")
        sf_link = str((sf or {}).get("Interview_Recording_Link__c") or "")
        m = SL_ID_RE.search(sf_link)
        link_sid = m.group(1) if m else ""
        link_mid = sl_by_sid.get(link_sid, {}).get("meeting_id", "") if link_sid else ""

        sl_new = sl_by_mid.get(r["new_mid"], [])
        sl_old = sl_by_mid.get(r["old_mid"], [])
        sl_pick, sl_note = pick_shortlink(sl_new, sl_by_sid, r["new_mid"])
        pick_rec = sl_by_sid.get(sl_pick, {})

        # another record claiming the ids (self excluded)
        other_new = [n for n in claim_iv.get(r["new_mid"], []) if n != r["name"]]
        other_old = [n for n in claim_iv.get(r["old_mid"], []) if n != r["name"]]
        sess_new = claim_se.get(r["new_mid"], [])
        sess_old = claim_se.get(r["old_mid"], [])

        has_media_new = any(f"/{d}/" in ("/" + k) for k in new_keys for d in MEDIA_DIRS)

        verdict, detail = decide(r, sf is not None, sf_mid, sf_link, link_sid, link_mid,
                                 new_keys, old_keys, has_media_new, sl_pick, other_new)
        if sl_note and verdict in ("FIX_LINK_EMPTY", "FIX_LINK_WRONG", "OK_ALREADY_CORRECT"):
            detail += f" [{sl_note}]"

        out.append({
            **{k: r.get(k, "") for k in
               ("interview_id", "name", "run_status", "support", "old_mid", "new_mid")},
            "corrected_in_sf": r["corrected_in_sf"],
            "sf_mid_now": sf_mid,
            "sf_link_now": sf_link,
            "sf_link_shortlink": link_sid,
            "sf_link_points_at_mid": link_mid,
            "s3_objects_new": len(new_keys),
            "s3_has_media_new": has_media_new,
            "s3_prefix_new": meeting_prefix(new_keys),
            "s3_objects_old": len(old_keys),
            "s3_prefix_old": meeting_prefix(old_keys),
            "shortlinks_new": " ".join(sl_new),
            "shortlinks_old": " ".join(sl_old),
            "shortlink_chosen": sl_pick,
            "shortlink_note": sl_note,
            "shortlink_default_key": pick_rec.get("default_key", ""),
            "shortlink_prefix_ok": pick_rec.get("prefix_ok", ""),
            "expected_link": (base_url + "?id=" + sl_pick) if sl_pick else "",
            "other_interview_on_new": " ".join(other_new),
            "other_interview_on_old": " ".join(other_old),
            "session_on_new": " ".join(sess_new),
            "session_on_old": " ".join(sess_old),
            "verdict": verdict,
            "verdict_detail": detail,
        })

    with open(a.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(out[0].keys()))
        w.writeheader()
        w.writerows(out)

    # ---- summary ----------------------------------------------------------
    lines = []
    counts = collections.Counter(o["verdict"] for o in out)
    lines.append("\n" + "=" * 72)
    lines.append("VERDICTS")
    lines.append("=" * 72)
    for v, c in counts.most_common():
        lines.append(f"  {c:4d}  {v}")

    writeable = [o for o in out if o["verdict"] in ("FIX_LINK_EMPTY", "FIX_LINK_WRONG")]
    lines.append(f"\n  ready to write : {len(writeable)}  "
                 f"({sum(1 for o in writeable if o['verdict'] == 'FIX_LINK_EMPTY')} empty, "
                 f"{sum(1 for o in writeable if o['verdict'] == 'FIX_LINK_WRONG')} wrong)")

    # shortlink quality on the rows we would actually write
    hard = [o for o in writeable if "WARNING" in o["shortlink_note"]]
    multi = [o for o in writeable if len(o["shortlinks_new"].split()) > 1]
    badpfx = [o for o in writeable if o["shortlink_prefix_ok"] is False]
    if hard or multi or badpfx:
        lines.append("\n" + "-" * 72)
        lines.append("SHORTLINK NOTES on the rows to be written")
        lines.append("-" * 72)
        if hard:
            lines.append(f"  {len(hard)} row(s) whose chosen shortlink looks wrong -- READ THESE:")
            for o in hard:
                lines.append(f"    {o['name']:9s} {o['shortlink_chosen']}  {o['shortlink_note']}")
                lines.append(f"              {o['shortlink_default_key']}")
        if multi:
            lines.append(f"  {len(multi)} row(s) had more than one shortlink; the newest mp4 under "
                         f"the meeting id was chosen:")
            for o in multi:
                lines.append(f"    {o['name']:9s} chose {o['shortlink_chosen']} "
                             f"from [{o['shortlinks_new']}]")
        if badpfx:
            lines.append(f"  {len(badpfx)} row(s) have the prefix/default_key mismatch. These still "
                         f"resolve, because")
            lines.append("    the download service derives the prefix at read time. No action, "
                         "noted only.")

    for v in ("FIX_LINK_WRONG", "NEED_SHORTLINK", "HOLD_NO_REC_UNDER_NEW",
              "HOLD_NO_MEDIA_UNDER_NEW", "HOLD_SF_MISMATCH", "HOLD_CLAIMED_ELSEWHERE",
              "HOLD_LINK_FOREIGN", "HOLD_LINK_UNRESOLVED", "NO_RECORDING_ANYWHERE",
              "ERROR_NOT_IN_SF"):
        grp = [o for o in out if o["verdict"] == v]
        if not grp:
            continue
        lines.append("\n" + "-" * 72)
        lines.append(f"{v}  ({len(grp)})")
        lines.append("-" * 72)
        for o in grp:
            lines.append(f"  {o['name']:9s} {o['old_mid'] or '(blank)':12s} -> {o['new_mid']:12s}  "
                         f"{o['verdict_detail']}")

    lines.append("\n" + "=" * 72)
    lines.append(f"CSV: {a.out}   schema sample: sample_shortlink.json")
    lines.append("Nothing was changed. Review, then run fix_mid_links.py.")
    lines.append("=" * 72)

    text = "\n".join(lines)
    print(text)
    with open("mid_audit_summary.txt", "w", encoding="utf-8") as fh:
        fh.write(text + "\n")


if __name__ == "__main__":
    main()
