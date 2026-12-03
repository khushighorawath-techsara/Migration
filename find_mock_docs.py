#!/usr/bin/env python3
"""
READ-ONLY. For every backfilled IR mock, look inside its S3 folders (IS copy, IS original, IR folder)
for Google Doc / Sheet / Drive links (mostly in Zoom CHAT files), and list any non-standard files
(e.g. an existing doc.txt). Writes only local CSV files. Needs no Google access.

On the s3-migration-runner EC2 (as ec2-user, in ~/Migration):
  source ~/venv/bin/activate
  python3 -u find_mock_docs.py mocks_final.csv ii_ids.csv
Outputs:
  mock_docs_links.csv    one row per link found (mock, side, file, chat time, sender, doc id, url)
  mock_docs_summary.csv  one row per mock: status ONE_DOC / MULTI_DOC / NO_LINK / NO_FOLDER, doc ids, other files
"""
import sys, re, csv, os, collections
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import boto3
from concurrent.futures import ThreadPoolExecutor

BUCKET = "zoom-automation-bucket"
s3 = boto3.client("s3")

LINK_RE = re.compile(r"https?://(?:docs|drive)\.google\.com/[^\s<>\"')\]]+", re.I)
ID_RE = re.compile(r"/d/([A-Za-z0-9_-]{20,})|[?&]id=([A-Za-z0-9_-]{20,})")
KIND_RE = re.compile(r"google\.com/(document|spreadsheets|presentation|file|drive|open)", re.I)
HDR_RE = re.compile(r"^\s*(\d{1,2}:\d{2}:\d{2})\s+From\s+(.+?)(?:\s+to\s+.+?)?\s*:\s*(.*)$", re.I)
STANDARD = re.compile(r"(?i)(\.mp4|\.m4a|\.vtt|participants\.json)$")
TEXT_EXT = (".txt", ".vtt", ".json", ".csv", ".md", ".html")
MAX_BYTES = 3_000_000


def list_keys(prefix):
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if tok: kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            keys.append((o["Key"], o["Size"]))
        if not r.get("IsTruncated"): return keys
        tok = r["NextContinuationToken"]


def scan_folder(folder):
    """Returns (links, other_files, n_chat). Skips analysis/ output."""
    links, other, n_chat = [], [], 0
    if not folder: return links, other, n_chat
    folder = folder if folder.endswith("/") else folder + "/"
    for key, size in list_keys(folder):
        rel = key[len(folder):]
        if rel.startswith("analysis/"): continue
        if "chat" in rel.lower(): n_chat += 1
        if not STANDARD.search(rel): other.append(rel)
        if not key.lower().endswith(TEXT_EXT) or size > MAX_BYTES: continue
        try:
            text = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode("utf-8", "replace")
        except Exception as e:
            other.append(f"{rel} (read error {e.__class__.__name__})"); continue
        t, sender = "", ""
        for line in text.splitlines():
            m = HDR_RE.match(line)
            if m: t, sender = m.group(1), m.group(2).strip()
            for url in LINK_RE.findall(line):
                url = url.rstrip(".,;")
                im = ID_RE.search(url); km = KIND_RE.search(url)
                links.append({"file": rel, "chat_time": t, "sender": sender,
                              "doc_kind": (km.group(1).lower() if km else ""),
                              "doc_id": (im.group(1) or im.group(2)) if im else "", "url": url})
    return links, other, n_chat


def main():
    mocks = list(csv.DictReader(open(sys.argv[1], newline="", encoding="utf-8")))
    ii = {}
    if len(sys.argv) > 2 and os.path.exists(sys.argv[2]):
        ii = {r["mock_key"]: r["internal_interview_id"] for r in csv.DictReader(open(sys.argv[2], encoding="utf-8"))}

    jobs = []
    for m in mocks:
        key = m.get("mock_key") or m.get("mock_no")
        seen = set()
        for side, col in (("is", "is_target_folder"), ("is_orig", "is_source_folder"), ("ir", "ir_folder")):
            f = (m.get(col) or "").strip()
            if f and f not in seen:
                seen.add(f); jobs.append((key, side, f))

    print(f"{len(mocks)} mocks, {len(jobs)} folders to scan", flush=True)
    results = {}
    with ThreadPoolExecutor(16) as ex:
        for i, ((key, side, f), res) in enumerate(zip(jobs, ex.map(lambda j: scan_folder(j[2]), jobs)), 1):
            results[(key, side)] = (f, res)
            if i % 50 == 0: print(f"  {i}/{len(jobs)}", flush=True)

    with open("mock_docs_links.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["mock_key", "internal_interview_id", "side", "folder", "file", "chat_time", "sender", "doc_kind", "doc_id", "url"])
        for (key, side), (f, (links, _, _)) in results.items():
            for l in links:
                w.writerow([key, ii.get(key, ""), side, f, l["file"], l["chat_time"], l["sender"], l["doc_kind"], l["doc_id"], l["url"]])

    counts = collections.Counter()
    with open("mock_docs_summary.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["mock_key", "internal_interview_id", "mock_date", "start_ist", "end_ist", "candidate", "is_person",
                    "is_meeting_id", "status", "doc_ids_documents", "doc_ids_other", "senders", "chat_files", "other_files"])
        for m in mocks:
            key = m.get("mock_key") or m.get("mock_no")
            rows = [(s, v) for (k, s), v in results.items() if k == key]
            docs, others, senders, other_files, n_chat = [], [], set(), [], 0
            for side, (f, (links, other, nc)) in rows:
                n_chat += nc
                other_files += [f"{side}:{o}" for o in other]
                for l in links:
                    if not l["doc_id"]: continue
                    bucket = docs if l["doc_kind"] == "document" else others
                    if l["doc_id"] not in bucket: bucket.append(l["doc_id"])
                    if l["sender"]: senders.add(l["sender"])
            status = "NO_FOLDER" if not rows else ("ONE_DOC" if len(docs) == 1 else "MULTI_DOC" if len(docs) > 1 else "NO_LINK")
            counts[status] += 1
            w.writerow([key, ii.get(key, ""), m.get("mock_date", ""), m.get("start_ist", ""), m.get("end_ist", ""),
                        m.get("candidate", ""), m.get("is_person_final") or m.get("is_person", ""), m.get("is_meeting_id", ""),
                        status, " ".join(docs), " ".join(others), "; ".join(sorted(senders)), n_chat, " | ".join(other_files[:15])])

    print("\nDone.", dict(counts))
    print("Files: mock_docs_links.csv, mock_docs_summary.csv")


if __name__ == "__main__":
    main()
