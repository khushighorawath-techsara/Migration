#!/usr/bin/env python3
"""
READ-ONLY access check for the Google service account kept in AWS Secrets Manager.
Prints PASS / FAIL per capability and why. Never prints the private key. Changes nothing anywhere.

On the s3-migration-runner EC2 (as ec2-user, in ~/Migration):
  source ~/venv/bin/activate
  pip install google-auth google-api-python-client      # once
  python3 google_access_check.py --user arch.dedakiya@techsarasolutions.com --admin <google-admin-email> --date 2026-08-18

  --secret  default preprod/google/calendar/service-account-prod
  --user    one IS person's work e-mail (whose Drive/Calendar we look at)
  --admin   a Google Workspace admin e-mail (only for the Drive audit log test; skip if unknown)
  --date    a mock date (YYYY-MM-DD) to test history that far back
"""
import argparse, json, os, sys, datetime as dt
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import boto3

ap = argparse.ArgumentParser()
ap.add_argument("--secret", default="preprod/google/calendar/service-account-prod")
ap.add_argument("--region", default="us-east-1")
ap.add_argument("--user", required=True)
ap.add_argument("--admin", default="")
ap.add_argument("--date", default="2026-08-18")
a = ap.parse_args()

results = []
def report(name, ok, detail=""):
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f"  ->  {detail}" if detail else ""), flush=True)

def why(e):
    s = str(e)
    if "unauthorized_client" in s: return "domain-wide delegation does NOT allow this scope (Google admin must add it)"
    if "accessNotConfigured" in s or "has not been used in project" in s or "SERVICE_DISABLED" in s:
        return "this API is NOT enabled in the Google Cloud project (enable it)"
    if "invalid_grant" in s: return "bad user e-mail / user not in the domain / key revoked: " + s[:160]
    if "insufficientPermissions" in s or "Not Authorized" in s or "403" in s: return "no permission: " + s[:200]
    return s[:220]

# 1. Secret readable from this EC2
try:
    raw = boto3.client("secretsmanager", region_name=a.region).get_secret_value(SecretId=a.secret)["SecretString"]
    info = json.loads(raw)
    if "private_key" not in info:   # key stored nested under another field
        for k, v in list(info.items()):
            try:
                inner = json.loads(v) if isinstance(v, str) else v
                if isinstance(inner, dict) and "private_key" in inner:
                    print(f"   (key found inside field '{k}'; other fields: {[x for x in info if x != k]})"); info = inner; break
            except Exception:
                pass
    report("1 secret readable", True, f"type={info.get('type')} project={info.get('project_id')} "
           f"client_email={info.get('client_email')} client_id={info.get('client_id')}")
except Exception as e:
    report("1 secret readable", False, str(e)[:250]); sys.exit(1)

try:
    from google.oauth2 import service_account
    from googleapiclient.discovery import build
except ImportError:
    print("Run first:  pip install google-auth google-api-python-client"); sys.exit(1)

def creds(scopes, subject=None):
    c = service_account.Credentials.from_service_account_info(info, scopes=scopes)
    return c.with_subject(subject) if subject else c

day0 = dt.datetime.fromisoformat(a.date).replace(tzinfo=dt.timezone.utc)
day1 = day0 + dt.timedelta(days=1)

# 2. Key itself works (no impersonation)
try:
    import google.auth.transport.requests as gr
    c = creds(["https://www.googleapis.com/auth/cloud-platform"]); c.refresh(gr.Request())
    report("2 key valid", True)
except Exception as e:
    report("2 key valid", False, why(e))

# 3. Calendar as the IS person (what the secret is named for): events on the mock date + attachments
for scope in ("https://www.googleapis.com/auth/calendar.readonly", "https://www.googleapis.com/auth/calendar"):
    try:
        cal = build("calendar", "v3", credentials=creds([scope], a.user), cache_discovery=False)
        ev = cal.events().list(calendarId="primary", timeMin=day0.isoformat(), timeMax=day1.isoformat(),
                               singleEvents=True, maxResults=50).execute().get("items", [])
        att = sum(len(x.get("attachments", [])) for x in ev)
        report(f"3 calendar ({scope.rsplit('/',1)[1]})", True, f"{len(ev)} events on {a.date}, {att} attached files")
        break
    except Exception as e:
        report(f"3 calendar ({scope.rsplit('/',1)[1]})", False, why(e))

# 4. Drive as the IS person: list docs, then version history of one doc
doc_id = None
for scope in ("https://www.googleapis.com/auth/drive.readonly", "https://www.googleapis.com/auth/drive.metadata.readonly"):
    try:
        drv = build("drive", "v3", credentials=creds([scope], a.user), cache_discovery=False)
        q = f"mimeType='application/vnd.google-apps.document' and modifiedTime > '{day0.isoformat()}'"
        fl = drv.files().list(q=q, pageSize=5, fields="files(id,name,modifiedTime,owners(emailAddress))",
                              includeItemsFromAllDrives=True, supportsAllDrives=True).execute().get("files", [])
        report(f"4a drive list ({scope.rsplit('/',1)[1]})", True, f"{len(fl)} docs modified since {a.date}")
        if fl:
            doc_id = fl[0]["id"]
            rv = drv.revisions().list(fileId=doc_id, fields="revisions(id,modifiedTime,lastModifyingUser(emailAddress))",
                                      pageSize=200).execute().get("revisions", [])
            report("4b doc version history", True, f"{len(rv)} versions on one doc, oldest {rv[0]['modifiedTime'] if rv else '-'}")
            if "metadata" not in scope:
                try:
                    txt = drv.files().export(fileId=doc_id, mimeType="text/plain").execute()
                    report("4c doc text export", True, f"{len(txt)} bytes")
                except Exception as e:
                    report("4c doc text export", False, why(e))
        break
    except Exception as e:
        report(f"4a drive list ({scope.rsplit('/',1)[1]})", False, why(e))

# 4n. Drive as the service account itself (no impersonation): docs shared directly with it
try:
    drv0 = build("drive", "v3", credentials=creds(["https://www.googleapis.com/auth/drive.readonly"]), cache_discovery=False)
    fl0 = drv0.files().list(q="mimeType='application/vnd.google-apps.document'", pageSize=5,
                            fields="files(id,name,modifiedTime)", includeItemsFromAllDrives=True,
                            supportsAllDrives=True).execute().get("files", [])
    report("4n drive as service account itself", True, f"{len(fl0)}+ docs shared with the service account")
    if fl0:
        rv0 = drv0.revisions().list(fileId=fl0[0]["id"], fields="revisions(id,modifiedTime)", pageSize=200).execute().get("revisions", [])
        report("4n doc version history (own access)", True, f"{len(rv0)} versions on one shared doc")
except Exception as e:
    report("4n drive as service account itself", False, why(e))

# 5. Drive Activity API as the IS person: who edited what, when (history)
try:
    act = build("driveactivity", "v2", credentials=creds(["https://www.googleapis.com/auth/drive.activity.readonly"], a.user),
                cache_discovery=False)
    body = {"pageSize": 10, "filter": f'time >= "{day0.isoformat()}" AND time < "{day1.isoformat()}" AND detail.action_detail_case:EDIT'}
    acts = act.activity().query(body=body).execute().get("activities", [])
    report("5 drive activity history", True, f"{len(acts)} edit activities on {a.date}")
except Exception as e:
    report("5 drive activity history", False, why(e))

# 6. Workspace Drive audit log (needs a Google admin to impersonate)
if a.admin:
    try:
        rep = build("admin", "reports_v1", credentials=creds(["https://www.googleapis.com/auth/admin.reports.audit.readonly"], a.admin),
                    cache_discovery=False)
        it = rep.activities().list(userKey=a.user, applicationName="drive", eventName="edit",
                                   startTime=day0.isoformat().replace("+00:00", "Z"),
                                   endTime=day1.isoformat().replace("+00:00", "Z"), maxResults=10).execute().get("items", [])
        report("6 drive audit log", True, f"{len(it)} edit events for {a.user} on {a.date}")
    except Exception as e:
        report("6 drive audit log", False, why(e))
else:
    report("6 drive audit log", False, "skipped: pass --admin <google admin e-mail>")

print("\nSUMMARY")
for n, ok, d in results:
    print(f"  {'PASS' if ok else 'FAIL'}  {n}")
