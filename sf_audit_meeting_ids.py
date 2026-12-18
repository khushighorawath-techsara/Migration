#!/usr/bin/env python3
"""
READ-ONLY audit: for each Interview__c in a list, find the meeting id of the recording
that actually belongs to it, and compare with the id Salesforce holds.

Nothing is written to Salesforce, S3 or Zoom. Output is one local CSV.

WHY IT TRUSTS THE LIST FOR NOTHING BUT THE IDs
  The list of records may have been built days earlier. Since then a meeting id may have
  been corrected by someone, a support person reassigned, a candidate or company renamed,
  an interview rescheduled, or a recording may have landed. So every field is re-read live
  from Salesforce and matched against a freshly built S3 index, and anything that looks
  like drift is reported rather than worked around. Each row also carries a FINGERPRINT of
  the fields its match depended on; the writer re-checks that before it touches anything.

THE TWO MISMATCH SHAPES  -- only the first is visible from the outside
  SHAPE_A  Salesforce holds an id with no recording, and this interview's recording sits
           under a different id. This is what Velocity reports as MEETING_MISMATCH.
  SHAPE_B  Salesforce holds an id that DOES have a recording -- but it is another
           interview's. No refusal is ever raised, the link looks fine, and a score can be
           computed from the wrong call. Worse, and invisible unless checked for.

HOW A FOLDER IS MATCHED
  Four fields must all appear in the S3 path: support person (host), candidate, company,
  interview date. Round is used only to break a tie, never as a requirement, because folder
  rounds include values like Round_First, Other and Unknown_Round that do not map cleanly
  from Round_Info__c. Exactly one folder must survive; two or more is a HOLD, not a guess.
  The search is restricted to Interview-Success/ and excludes Internal-Interview/, so a
  training or internal session for the same candidate can never be picked up.
  If nothing matches on four fields, it retries without company and then with a +/-1 day
  window, each at a lower confidence and flagged as such.

USAGE (s3-migration-runner EC2, as ec2-user, in ~/Migration, venv active)
  export AWS_DEFAULT_REGION=us-east-1
  # rebuild the key index first -- a stale one hides recent recordings
  rm -f allkeys.txt
  python3 -u sf_audit_meeting_ids.py --ids ids.csv

  --ids FILE     CSV with an Interview and/or Salesforce_Record_Id column
  --keys FILE    S3 key index, one key per line; built if missing
  --out FILE     default mid_fix_audit.csv
"""

import argparse
import base64
import collections
import csv
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import boto3

BUCKET = "zoom-automation-bucket"
MID_RE = re.compile(r"/(\d{9,11})/")
DATE_RE = re.compile(r"/(\d{4}-\d{2}-\d{2})/")
SL_ID_RE = re.compile(r"[?&]id=([A-Za-z0-9_-]+)")   # the ?id= of a download link
SCOPE_PREFIX = "Interview-Success/"
SCOPE_EXCLUDE = "Interview-Success/Internal-Interview/"

# Proven to be readable by the integration user (sf_fix_meeting_id.py, 18 Dec).
CORE_FIELDS = ["Id", "Name", "Zoom_Meeting_Id__c", "Date_of_Interview__c",
               "Interview_Support_Person__r.Name", "Candidate__r.Name",
               "Interview_Recording_Link__c"]
# Present on the object but not proven in a relationship query; fetched separately on failure.
EXTRA_FIELDS = ["Candidate_Name_For__c", "Company_Name__c", "Round_Info__c"]


# ------------------------------------------------------------------ transport

def http(url, data=None, headers=None, method=None, timeout=60):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read().decode()
            return r.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")[:600]


def parse_secret(s):
    """Secret dict -> (mode, creds). Pure, so it can be tested without AWS or Salesforce.

    Field names vary between the secrets in this account: this org's `sf/jwt/credentials`
    uses UPPERCASE names with the key base64-encoded (PRIVATE_KEY_B64, SF_CLIENT_ID,
    SF_USERNAME, SF_LOGIN_URL), while other scripts assumed lowercase plain-PEM names.
    Lookup is therefore case-insensitive and accepts either, and never returns key material
    in anything it prints.
    """
    low = {k.lower(): v for k, v in s.items()}
    get = lambda *ks: next((low[k] for k in ks if low.get(k)), None)

    if get("client_secret", "sf_client_secret") and get("token_url", "sf_token_url"):
        return "client_credentials", {
            "token_url": get("token_url", "sf_token_url"),
            "client_id": get("client_id", "sf_client_id", "consumer_key", "consumerkey"),
            "client_secret": get("client_secret", "sf_client_secret"),
        }

    pem = get("private_key", "privatekey", "key", "sf_private_key")
    if not pem:
        enc = get("private_key_b64", "privatekeyb64", "sf_private_key_b64", "key_b64")
        if enc:
            try:
                pem = base64.b64decode(enc).decode()
            except Exception as e:
                return "error", {"why": f"PRIVATE_KEY_B64 is not valid base64: {e}"}

    client_id = get("client_id", "sf_client_id", "consumer_key", "consumerkey", "clientid")
    username = get("username", "sf_username", "user", "sf_user")
    aud = (get("audience", "login_url", "sf_login_url", "loginurl", "auth_url")
           or "https://login.salesforce.com").split("/services")[0].rstrip("/")

    if pem and client_id and username:
        return "jwt", {"pem": pem, "client_id": client_id, "username": username, "aud": aud}

    want = [n for n, v in (("a private key", pem), ("a client id", client_id),
                           ("a username", username)) if not v]
    return "error", {"why": "secret has no client-credentials pair and is missing "
                            + ", ".join(want) + f". Field names only: {sorted(s)}"}


def login(secret="sf/jwt/credentials"):
    """Handles both secret shapes this account uses: client-credentials and JWT bearer."""
    raw = boto3.client("secretsmanager").get_secret_value(SecretId=secret)["SecretString"]
    mode, c = parse_secret(json.loads(raw))

    if mode == "error":
        sys.exit(f"Cannot read {secret}: {c['why']}")

    if mode == "client_credentials":
        form = urllib.parse.urlencode({
            "grant_type": "client_credentials",
            "client_id": c["client_id"], "client_secret": c["client_secret"]}).encode()
        st, tok = http(c["token_url"], form,
                       {"Content-Type": "application/x-www-form-urlencoded"})
    else:
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding
        b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=")
        claims = {"iss": c["client_id"], "sub": c["username"], "aud": c["aud"],
                  "exp": int(time.time()) + 180}
        msg = b64(json.dumps({"alg": "RS256"}).encode()) + b"." + b64(json.dumps(claims).encode())
        pk = serialization.load_pem_private_key(
            c["pem"].replace("\\n", "\n").encode(), None)
        assertion = msg + b"." + b64(pk.sign(msg, padding.PKCS1v15(), hashes.SHA256()))
        form = urllib.parse.urlencode({
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": assertion.decode()}).encode()
        st, tok = http(c["aud"] + "/services/oauth2/token", form,
                       {"Content-Type": "application/x-www-form-urlencoded"})

    if st != 200:
        sys.exit(f"Login failed ({st}) using {mode}: {tok}")
    return tok["instance_url"].rstrip("/"), {
        "Authorization": f"Bearer {tok['access_token']}", "Content-Type": "application/json"}


def api_version(inst, H):
    st, res = http(f"{inst}/services/data/", headers=H)
    if st == 200 and isinstance(res, list) and res:
        return "v" + res[-1]["version"]
    return "v60.0"


def soql(inst, H, ver, q):
    """Runs one SOQL and follows nextRecordsUrl. Returns (records, error_or_None)."""
    out, path = [], f"/services/data/{ver}/query/?q=" + urllib.parse.quote(q)
    while True:
        st, res = http(inst + path, headers=H)
        if st != 200:
            return out, f"{st} {res}"
        out += res.get("records", [])
        nxt = res.get("nextRecordsUrl")
        if not nxt:
            return out, None
        path = nxt


def soql_in(inst, H, ver, obj, fields, field, values, chunk=200):
    """SELECT fields FROM obj WHERE field IN (values). SOQL is all-or-nothing, so this
    returns the error rather than raising, letting the caller fall back to fewer fields."""
    vals = [v for v in dict.fromkeys(values) if v]
    recs = []
    for i in range(0, len(vals), chunk):
        lst = ", ".join("'" + v.replace("'", r"\'") + "'" for v in vals[i:i + chunk])
        got, err = soql(inst, H, ver, f"SELECT {', '.join(fields)} FROM {obj} "
                                      f"WHERE {field} IN ({lst})")
        if err:
            return [], err
        recs += got
    return recs, None


# -------------------------------------------------------------------- S3 side

def build_key_index(path):
    s3 = boto3.client("s3")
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


def load_folders(path):
    """Returns (by_date, by_mid) over Interview-Success interview folders only.

    by_date: 'YYYY-MM-DD' -> [(prefix, meeting_id)]
    by_mid : meeting_id   -> prefix        (every folder in the bucket, for Shape B)
    """
    by_date = collections.defaultdict(set)
    by_mid = {}
    total = 0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            key = line.rstrip("\n")
            if not key:
                continue
            total += 1
            m = list(MID_RE.finditer("/" + key))
            if not m:
                continue
            prefix = key[:m[-1].end() - 1]
            mid = m[-1].group(1)
            by_mid.setdefault(mid, prefix)
            if not prefix.startswith(SCOPE_PREFIX) or prefix.startswith(SCOPE_EXCLUDE):
                continue
            d = DATE_RE.search("/" + prefix)
            if d:
                by_date[d.group(1)].add((prefix, mid))
    return {k: sorted(v) for k, v in by_date.items()}, by_mid, total


def tokens(s):
    return [t for t in re.split(r"[^A-Za-z0-9]+", s or "") if len(t) > 1]


_SL_CACHE = {}


def resolve_shortlink(sid):
    """shortlink id -> its stored record, or {}. One small S3 read, cached.

    The link already on the record is independent evidence of which recording belongs to
    this interview, and it is the only evidence that survives a reassignment: the folder
    match keys on the support person, but the shortlink was written at upload time and
    names the meeting outright.
    """
    if not sid:
        return {}
    if sid in _SL_CACHE:
        return _SL_CACHE[sid]
    try:
        body = boto3.client("s3").get_object(
            Bucket=BUCKET, Key=f"shortlinks/{sid}.json")["Body"].read()
        rec = json.loads(body)
    except Exception:
        rec = {}
    _SL_CACHE[sid] = rec
    return rec


def agrees_with_record(sl, cand, comp, date):
    """Does a shortlink's own metadata describe THIS interview? Host is deliberately not
    compared -- a host difference is the thing we are trying to see past."""
    if not sl:
        return False
    key = (sl.get("default_key") or "") + " " + (sl.get("prefix") or "")
    if date and f"/{date}/" not in ("/" + key):
        return False
    for t in tokens(cand):
        if t.lower() not in key.lower():
            return False
    if comp and not any(t.lower() in key.lower() for t in tokens(comp)):
        return False
    return True


def hits_for(by_date, date, host, cand, comp):
    toks = tokens(host) + tokens(cand) + tokens(comp)
    return [(p, m) for (p, m) in by_date.get(date, [])
            if all(t.lower() in p.lower() for t in toks)]


def find_folder(by_date, date, host, cand, comp, rnd):
    """Returns (prefix, mid, how, note). how is '' when nothing matched."""
    if not date or not cand:
        return "", "", "", "candidate or date missing on the record"

    # 1. host + candidate + company + date
    hits = hits_for(by_date, date, host, cand, comp)
    how = "host+candidate+company+date"

    # 2. drop the company -- folders carry Unknown_Company and raw ids in that segment
    if not hits and comp:
        hits = hits_for(by_date, date, host, cand, "")
        how = "host+candidate+date (company did not match any folder)"

    # 3. widen the date by one day -- a reschedule, or a late-night session shifted a day
    if not hits:
        for delta in (-1, 1):
            try:
                d2 = (dt.date.fromisoformat(date) + dt.timedelta(days=delta)).isoformat()
            except ValueError:
                break
            hits = hits_for(by_date, d2, host, cand, comp) or hits_for(by_date, d2, host, cand, "")
            if hits:
                how = f"host+candidate+date{delta:+d} day"
                break

    if not hits:
        return "", "", "", "no Interview-Success folder matches this interview"

    if len(hits) > 1 and rnd:
        narrowed = [(p, m) for (p, m) in hits
                    if all(t.lower() in p.lower() for t in tokens(rnd))]
        if len(narrowed) == 1:
            return narrowed[0][0], narrowed[0][1], how + " +round", "round broke a tie"
        hits = narrowed or hits

    if len(hits) > 1:
        return "", "", "", (f"{len(hits)} folders match: "
                            + " | ".join(p for p, _ in hits[:4]))
    return hits[0][0], hits[0][1], how, ""


def fingerprint(rec):
    """The fields the match depended on. The writer refuses a row whose basis moved."""
    return "|".join([str(rec.get(k) or "") for k in
                     ("sf_mid", "date", "candidate", "company", "support")])


# ------------------------------------------------------------------- classify

def classify(r, found_mid, found_prefix, note, by_mid, claimed_by):
    sf_mid, found = r["sf_mid"], found_mid

    if not r["in_sf"]:
        return "ERROR_NOT_IN_SF", "record not readable in Salesforce"

    if not found:
        # Nothing found for this interview. Say whether the stored id at least has a folder.
        if sf_mid and sf_mid in by_mid:
            return "HOLD_NO_MATCH_BUT_ID_HAS_FOLDER", (
                f"{note}; stored id {sf_mid} does have a folder "
                f"({by_mid[sf_mid]}) -- confirm it is this interview's")
        if not sf_mid:
            return "NO_ID_NO_RECORDING", f"{note}; Salesforce holds no meeting id either"
        return "NO_RECORDING_FOUND", f"{note}; stored id {sf_mid} has no folder either"

    others = [n for n in claimed_by.get(found, []) if n != r["name"]]
    if others:
        return "HOLD_CLAIMED_ELSEWHERE", (
            f"recording {found} is already on Interview {', '.join(others)} "
            f"-- do not move it")

    if sf_mid == found:
        return "CLEAN_ALREADY_CORRECT", "stored id already matches this interview's recording"

    if not sf_mid:
        return "FIX_ID_EMPTY", f"no id stored; this interview's recording is {found}"

    if sf_mid in by_mid:
        return "FIX_SHAPE_B", (
            f"stored id {sf_mid} points at ANOTHER recording ({by_mid[sf_mid]}); "
            f"this interview's is {found}")

    return "FIX_SHAPE_A", (
        f"stored id {sf_mid} has no recording; this interview's is {found}")


# ----------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ids", required=True)
    ap.add_argument("--keys", default="allkeys.txt")
    ap.add_argument("--out", default="mid_fix_audit.csv")
    ap.add_argument("--secret", default="sf/jwt/credentials")
    a = ap.parse_args()

    wanted = list(csv.DictReader(open(a.ids, newline="", encoding="utf-8")))
    sf_ids = [w.get("Salesforce_Record_Id", "").strip() for w in wanted]
    names = [w.get("Interview", "").strip() for w in wanted]
    print(f"\n=== Meeting-id audit {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} ===")
    print(f"list: {a.ids}  ({len(wanted)} records)")

    # ---- Salesforce ------------------------------------------------------
    print("\n[1/4] Salesforce")
    inst, H = login(a.secret)
    ver = api_version(inst, H)
    print(f"    {inst}  API {ver}")

    recs, err = soql_in(inst, H, ver, "Interview__c", CORE_FIELDS + EXTRA_FIELDS,
                        "Id", sf_ids)
    extras_inline = True
    if err:
        print(f"    full field list refused ({err[:120]}); retrying with the proven set")
        recs, err = soql_in(inst, H, ver, "Interview__c", CORE_FIELDS, "Id", sf_ids)
        if err:
            sys.exit(f"    Salesforce query failed: {err}")
        extras_inline = False
    print(f"    read {len(recs)} of {len(sf_ids)} records"
          f"{'' if extras_inline else ' (extras fetched per record)'}")

    by_id = {}
    for r in recs:
        if not extras_inline:
            st, d = http(f"{inst}/services/data/{ver}/sobjects/Interview__c/{r['Id']}"
                         f"?fields={','.join(EXTRA_FIELDS)}", headers=H)
            if st == 200:
                r.update(d)
        by_id[r["Id"]] = r

    missing = [n for n, i in zip(names, sf_ids) if i not in by_id]
    if missing:
        print(f"    NOT READABLE: {' '.join(missing)}")

    # ---- S3 --------------------------------------------------------------
    print("\n[2/4] S3 key index")
    if not os.path.exists(a.keys):
        print(f"    building {a.keys} (one full listing, a few minutes)")
        print(f"    {build_key_index(a.keys):,} keys written")
    else:
        age = (time.time() - os.path.getmtime(a.keys)) / 3600
        print(f"    reusing {a.keys}, {age:.1f}h old"
              + ("  <-- STALE, delete it and re-run" if age > 24 else ""))
    by_date, by_mid, total = load_folders(a.keys)
    print(f"    {total:,} keys -> {sum(len(v) for v in by_date.values()):,} "
          f"Interview-Success folders over {len(by_date)} dates "
          f"({len(by_mid):,} meeting ids bucket-wide)")

    # ---- rows ------------------------------------------------------------
    print("\n[3/4] matching")
    rows = []
    for name, sid in zip(names, sf_ids):
        r = by_id.get(sid)
        sup = ((r or {}).get("Interview_Support_Person__r") or {}).get("Name") or ""
        cand = ((r or {}).get("Candidate_Name_For__c")
                or ((r or {}).get("Candidate__r") or {}).get("Name") or "")
        rows.append({
            "name": (r or {}).get("Name") or name,
            "interview_id": sid,
            "in_sf": r is not None,
            "sf_mid": str((r or {}).get("Zoom_Meeting_Id__c") or ""),
            "date": str((r or {}).get("Date_of_Interview__c") or "")[:10],
            "candidate": cand,
            "company": (r or {}).get("Company_Name__c") or "",
            "round": (r or {}).get("Round_Info__c") or "",
            "support": sup,
            "sf_link": str((r or {}).get("Interview_Recording_Link__c") or ""),
        })

    # who else claims any id we care about
    probe = [x["sf_mid"] for x in rows if x["sf_mid"]]
    found_cache = {}
    for x in rows:
        p, m, how, note = find_folder(by_date, x["date"], x["support"],
                                      x["candidate"], x["company"], x["round"])

        # Resolve the link already on the record. Every folder fallback above keeps the
        # support person, so a reassignment defeats all of them -- but the shortlink was
        # written at upload time and names the meeting directly.
        sid = ""
        mm = SL_ID_RE.search(x["sf_link"])
        if mm:
            sid = mm.group(1)
        sl = resolve_shortlink(sid)
        link_mid = str(sl.get("meeting_id") or sl.get("meeting_id_raw") or "")
        link_key = sl.get("default_key") or ""
        x["link_shortlink"] = sid
        x["link_mid"] = link_mid
        x["link_prefix"] = ""
        if link_mid and link_key:
            km = list(MID_RE.finditer("/" + link_key))
            if km:
                x["link_prefix"] = link_key[:km[-1].end() - 1]

        if not m and link_mid and agrees_with_record(sl, x["candidate"], x["company"], x["date"]):
            m, p = link_mid, x["link_prefix"]
            how = "shortlink on the record (folder match failed)"
            hostt = tokens(x["support"])
            if hostt and not all(t.lower() in p.lower() for t in hostt):
                note = (f"the recording was hosted by someone other than the support person "
                        f"on the record ({x['support']})")

        x["host_matches"] = ""
        if p and x["support"]:
            x["host_matches"] = ("yes" if all(t.lower() in p.lower()
                                              for t in tokens(x["support"])) else "NO")

        found_cache[x["interview_id"]] = (p, m, how, note)
        if m:
            probe.append(m)

    claimed_by = collections.defaultdict(list)
    owners, err = soql_in(inst, H, ver, "Interview__c",
                          ["Id", "Name", "Zoom_Meeting_Id__c"], "Zoom_Meeting_Id__c", probe)
    if err:
        print(f"    claim check FAILED ({err[:120]}) -- every row will be held")
    for o in owners:
        claimed_by[str(o.get("Zoom_Meeting_Id__c") or "")].append(o["Name"])

    out = []
    for x in rows:
        p, m, how, note = found_cache[x["interview_id"]]
        if err and m:
            verdict, detail = "HOLD_CLAIM_CHECK_FAILED", "could not confirm the id is unclaimed"
        else:
            verdict, detail = classify(x, m, p, note, by_mid, claimed_by)
        if x.get("host_matches") == "NO" and not detail.endswith(")"):
            detail += (f" [recording hosted by someone other than {x['support']} "
                       f"-- the support person on the record may be wrong too]")
        out.append({**x,
                    "found_mid": m, "found_prefix": p, "match_basis": how,
                    "sf_id_has_folder": "yes" if x["sf_mid"] in by_mid else "no",
                    "sf_id_folder": by_mid.get(x["sf_mid"], ""),
                    "velocity_blocked": "likely" if verdict == "FIX_SHAPE_A" else "",
                    "fingerprint": fingerprint(x),
                    "verdict": verdict, "verdict_detail": detail})

    with open(a.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(out[0].keys()))
        w.writeheader()
        w.writerows(out)

    # ---- summary ---------------------------------------------------------
    print("\n[4/4] verdicts")
    print("=" * 76)
    counts = collections.Counter(o["verdict"] for o in out)
    for v, c in counts.most_common():
        print(f"  {c:4d}  {v}")
    writeable = [o for o in out if o["verdict"].startswith("FIX_")]
    print(f"\n  ready to write : {len(writeable)}")
    for v in sorted({o["verdict"] for o in out}):
        grp = [o for o in out if o["verdict"] == v]
        print("\n" + "-" * 76)
        print(f"{v}  ({len(grp)})")
        print("-" * 76)
        for o in grp:
            print(f"  {o['name']:9s} {o['sf_mid'] or '(blank)':12s} -> "
                  f"{o['found_mid'] or '-':12s}  {o['candidate'][:26]:26s} "
                  f"{o['company'][:18]:18s} {o['date']}")
            if o["verdict"].startswith(("HOLD", "NO_", "ERROR")):
                print(f"              {o['verdict_detail'][:150]}")
            elif o["found_prefix"]:
                print(f"              {o['found_prefix']}")
                if o["match_basis"] != "host+candidate+company+date":
                    print(f"              basis: {o['match_basis']}")
    print("\n" + "=" * 76)
    print(f"CSV: {a.out}")
    print("Nothing was changed. Review, then run sf_apply_meeting_ids.py.")
    print("=" * 76)


if __name__ == "__main__":
    main()
