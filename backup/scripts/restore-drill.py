#!/usr/bin/env python3
"""Monthly restore drill — proves the encrypted Azure archive can actually be read back.

Two things this job is the only place to prove:

  1. Hot-tier chains (db dumps, app files, etcd snapshots, configs, immich-db): download the
     newest object of each source from Azure, decrypt it with the ABK1 key from the sealed
     secret, verify the sha256 header, then validate the payload itself:
       pg dump      starts with PGDMP and `pg_restore --list` reads its TOC
       sqlite tar   member is a SQLite 3 database and `PRAGMA quick_check` says ok
       app files    tar.gz with uploads/ and vector_db/
       etcd         ABK1 + sha256, >= 1 MiB, snapshot payload intact
       pve/truenas/openwrt configs  ABK1 + sha256 and the tar/tar.gz listing is readable
  2. Archive-tier chains (immich-photos/, docs/): rehydrating a whole library monthly is not
     affordable, so each run downloads and verifies the blob rehydrated *last* run (proof that
     the key matches the archived data), restores its Archive tier, and initiates rehydration
     (High priority) of one small random photo and one doc for next month.

State lives on the backup-state PVC (/state/restore-drill.json): the pending rehydrations and
the outcome of the last drill (the backup-audit reads it to fail if the drill stops running).
"""
import base64, datetime, hashlib, hmac, io, json, os, random, re, sqlite3, subprocess, sys
import tarfile, tempfile, urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

ACCT = "nasxeon"
CONTAINER = "nas-backup"
VER = "2021-12-02"
STATE = "/state/restore-drill.json"
WH = open("/secrets/discord-webhook").read().strip()
AZKEY = base64.b64decode(open("/secrets/azure-account-key").read().strip())
ENCKEY_HEX = open("/secrets/azure-backup-key").read().strip()
MAGIC = b"ABK1"
NOW = datetime.datetime.now(datetime.timezone.utc)
MAX_DRILL_BYTES = 8 * 1024 * 1024
results = []

PG_DBS = ["tandoor", "hydra", "kratos", "grafana", "openwebui", "donetick", "seerr"]
SQLITE_HOSTS = ["ct104", "ct111", "heimdall-lan"]
OPENWRT_HOSTS = ["owrt-main", "owrt-familyroom", "owrt-bedroom", "owrt-officeroom"]


def log(msg):
    print("%s %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def chk(name, ok, detail):
    results.append((ok, name, detail))
    log("%s %-28s %s" % ("PASS" if ok else "FAIL", name, detail))


# ---------- Azure (SharedKey) ----------
def az(verb, path="", query="", data=None, extra=None, timeout=300):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    h = {"x-ms-date": now, "x-ms-version": VER}
    for k, v in (extra or {}).items():
        h[k] = v
    ctype = ""
    if data is not None:
        ctype = "application/octet-stream"
        h["x-ms-blob-type"] = "BlockBlob"
        h["Content-Type"] = ctype
        h["Content-Length"] = str(len(data))
    elif verb in ("PUT", "POST"):
        h["Content-Length"] = "0"
    ch = "".join("%s:%s\n" % (k.lower(), h[k]) for k in sorted(h) if k.lower().startswith("x-ms-"))
    enc = urllib.parse.quote(path or "", safe="/")
    cr = "/%s/%s/%s" % (ACCT, CONTAINER, enc)
    for kv in sorted([q for q in query.split("&") if q]):
        k, v = (kv.split("=", 1) + [""])[:2]
        cr += "\n%s:%s" % (k, urllib.parse.unquote(v))
    cl = h.get("Content-Length", "")
    if cl == "0":
        cl = ""  # Azure canonicalises a zero Content-Length to empty in the string-to-sign
    parts = [verb, "", "", cl, "", ctype, "", "", "", "", "", ""]
    sts = "\n".join(parts) + "\n" + ch + cr
    sig = base64.b64encode(hmac.new(AZKEY, sts.encode(), hashlib.sha256).digest()).decode()
    h["Authorization"] = "SharedKey %s:%s" % (ACCT, sig)
    url = "https://%s.blob.core.windows.net/%s/%s" % (ACCT, CONTAINER, enc)
    if query:
        url += "?" + query
    return urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h, method=verb),
                                  timeout=timeout)


def list_blobs(prefix):
    """[{name,size,tier,archive_status,lm}] for every blob under prefix."""
    out, marker = [], ""
    while True:
        q = "restype=container&comp=list&prefix=%s&maxresults=2000" % urllib.parse.quote(prefix)
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        root = ET.fromstring(az("GET", "", q).read())
        for bl in root.iter("Blob"):
            n = bl.findtext("Name")
            if not n:
                continue
            out.append({
                "name": n,
                "size": int(bl.findtext("Properties/Content-Length") or 0),
                "tier": bl.findtext("Properties/AccessTier") or "",
                "archive_status": bl.findtext("Properties/ArchiveStatus") or "",
                "lm": bl.findtext("Properties/Last-Modified") or "",
            })
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return out


def newest_blob(prefix):
    blobs = list_blobs(prefix)
    if not blobs:
        return None
    return max(blobs, key=lambda b: (b["lm"], b["name"]))


def set_tier(blob, tier, priority=None):
    extra = {"x-ms-access-tier": tier}
    if priority:
        extra["x-ms-rehydrate-priority"] = priority
    az("PUT", blob, query="comp=tier", extra=extra)


# ---------- ABK1 ----------
def decrypt(blob_bytes):
    if blob_bytes[:4] != MAGIC:
        raise ValueError("not an ABK1 object (starts %r)" % blob_bytes[:8])
    iv, want, ct = blob_bytes[4:20], blob_bytes[20:52], blob_bytes[52:]
    payload = subprocess.run(["openssl", "enc", "-d", "-aes-256-ctr", "-K", ENCKEY_HEX,
                              "-iv", iv.hex(), "-nosalt"], input=ct,
                             capture_output=True, check=True).stdout
    if hashlib.sha256(payload).digest() == want:
        return payload
    plain = subprocess.run(["zstd", "-d", "-q", "-c", "-"], input=payload,
                           capture_output=True, check=True).stdout
    if hashlib.sha256(plain).digest() != want:
        raise ValueError("sha256 mismatch after decompression")
    return plain


def fetch_plain(blob):
    return decrypt(az("GET", blob).read())


# ---------- payload validators ----------
def check_pg_dump(payload):
    if payload[:5] != b"PGDMP":
        raise ValueError("not a pg_dump custom-format archive (starts %r)" % payload[:5])
    with tempfile.NamedTemporaryFile(suffix=".dump", delete=False) as fh:
        fh.write(payload)
        path = fh.name
    try:
        p = subprocess.run(["pg_restore", "--list", path], capture_output=True)
        if p.returncode != 0:
            raise ValueError("pg_restore --list failed: %s" % p.stderr.decode()[-200:])
        toc = [l for l in p.stdout.decode(errors="replace").splitlines() if l.strip()]
        if len(toc) < 5:
            raise ValueError("pg_restore TOC has only %d entries" % len(toc))
        return "%d TOC entries" % len(toc)
    finally:
        os.unlink(path)


def check_sqlite_tar(payload, want_uploads=False):
    tf = tarfile.open(fileobj=io.BytesIO(payload), mode="r:*")
    members = [m for m in tf.getmembers() if m.isfile()]
    if not members:
        raise ValueError("tar has no files")
    if want_uploads:
        names = [m.name for m in members]
        if not any(n.startswith("uploads") for n in names) or not any(n.startswith("vector_db") for n in names):
            raise ValueError("tar lacks uploads/ or vector_db/ (has %s)" % names[:5])
        return "%d file(s), %.1f MiB" % (len(members), len(payload) / 2**20)
    dbm = [m for m in members if m.name.endswith((".db", ".sqlite"))]
    if not dbm:
        raise ValueError("tar has no .db member")
    raw = tf.extractfile(dbm[0]).read()
    if raw[:16] != b"SQLite format 3\x00":
        raise ValueError("%s is not a SQLite database" % dbm[0].name)
    with tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False) as fh:
        fh.write(raw)
        path = fh.name
    try:
        con = sqlite3.connect(path)
        try:
            c = con.execute("PRAGMA quick_check").fetchone()[0]
            nt = con.execute("SELECT count(*) FROM sqlite_master").fetchone()[0]
            if c != "ok":
                raise ValueError("PRAGMA quick_check: %s" % c)
            return "%d objects, quick_check ok" % nt
        finally:
            con.close()
    finally:
        os.unlink(path)


def check_targz_listing(payload, suffix=None):
    tf = tarfile.open(fileobj=io.BytesIO(payload), mode="r:*")
    names = tf.getnames()
    if not names:
        raise ValueError("archive is empty")
    if suffix and not any(n.endswith(suffix) for n in names):
        raise ValueError("no %s member in %s" % (suffix, names[:4]))
    return "%d entries" % len(names)


# ---------- Hot-tier chain check ----------
def verify_chain(label, prefix, validator):
    b = newest_blob(prefix)
    if not b:
        chk(label, False, "no blob under %s" % prefix)
        return
    try:
        plain = fetch_plain(b["name"])
        detail = validator(plain)
        chk(label, True, "%s — %s" % (b["name"].split("/")[-1][:46], detail))
    except Exception as e:
        chk(label, False, "%s — %s" % (b["name"], str(e)[:140]))


def node_of(name):
    m = re.search(r"(?:etcd-snapshot-|offline-|snapshot-)?([a-z0-9][a-z0-9.-]+?)-(?:1[6-9]\d{8,}|\d{10,})",
                  os.path.basename(name))
    return m.group(1) if m else "unknown"


def verify_etcd():
    blobs = list_blobs("etcd/")
    if not blobs:
        chk("etcd snapshots", False, "no blobs under etcd/")
        return
    per_node = {}
    for b in blobs:
        n = node_of(b["name"])
        if n not in per_node or (b["lm"], b["name"]) > (per_node[n]["lm"], per_node[n]["name"]):
            per_node[n] = b
    for node, b in sorted(per_node.items()):
        try:
            payload = fetch_plain(b["name"])
            if len(payload) < 1024 * 1024:
                raise ValueError("snapshot only %d bytes" % len(payload))
            chk("etcd %s" % node, True, "%s (%.1f MiB)" % (b["name"].split("/")[-1], len(payload) / 2**20))
        except Exception as e:
            chk("etcd %s" % node, False, "%s — %s" % (b["name"], str(e)[:140]))


ARCHIVE_LABELS = [("photos", "immich-photos/"), ("docs", "docs/")]


def archive_drill(state):
    pending = state.setdefault("pending", {})
    for label, prefix in ARCHIVE_LABELS:
        pnd = pending.get(label)
        if pnd:
            try:
                blobs = {b["name"]: b for b in list_blobs(prefix)}
                b = blobs.get(pnd["blob"])
                if not b:
                    chk("%s drill" % label, False, "pending blob %s vanished" % pnd["blob"])
                    pending.pop(label, None)
                    continue
                if b["tier"] in ("Hot", "Cool"):
                    plain = fetch_plain(b["name"])
                    if len(plain) < 1024:
                        raise ValueError("decrypted payload only %d bytes" % len(plain))
                    chk("%s restore drill" % label, True,
                        "%s rehydrated, ABK1+sha256 ok, %d bytes" % (b["name"].split("/")[-1], len(plain)))
                    set_tier(b["name"], "Archive")
                    pending.pop(label, None)
                    continue
                if b["archive_status"]:
                    age_h = (datetime.datetime.now(datetime.timezone.utc) -
                             datetime.datetime.fromisoformat(pnd["at"])).total_seconds() / 3600
                    chk("%s restore drill" % label, age_h < 168,
                        "%s rehydrating (%.1fh elapsed, %s)" % (b["name"], age_h, b["archive_status"]))
                    continue
                # the blob is back in Archive with no pending tag — re-request
                set_tier(b["name"], "Hot", priority="High")
                pending[label] = {"blob": b["name"], "size": b["size"],
                                  "at": datetime.datetime.now(datetime.timezone.utc).isoformat()}
                log("re-initiated rehydration for %s" % b["name"])
                continue
            except Exception as e:
                chk("%s restore drill" % label, False, str(e)[:160])
                pending.pop(label, None)
                continue

        # nothing pending: pick one small archived blob and initiate rehydration for next run
        try:
            cands = [b for b in list_blobs(prefix)
                     if b["tier"] == "Archive" and 10 * 1024 < b["size"] <= MAX_DRILL_BYTES
                     and not os.path.basename(b["name"]).startswith("_")]
            if not cands:
                chk("%s drill pick" % label, False, "no small Archive blob to rehydrate")
                continue
            pick = random.choice(sorted(cands, key=lambda x: x["name"]))
            set_tier(pick["name"], "Hot", priority="High")
            pending[label] = {"blob": pick["name"], "size": pick["size"],
                              "at": datetime.datetime.now(datetime.timezone.utc).isoformat()}
            chk("%s drill pick" % label, True,
                "rehydrating %s (%d bytes) for next run" % (pick["name"].split("/")[-1], pick["size"]))
        except Exception as e:
            chk("%s drill pick" % label, False, str(e)[:160])


def post(msg):
    body = json.dumps({"content": msg[:1900], "allowed_mentions": {"parse": []}}).encode()
    try:
        urllib.request.urlopen(urllib.request.Request(
            WH, data=body, headers={"Content-Type": "application/json",
                                    "User-Agent": "HermesRestoreDrill/1.0"}), timeout=30)
    except Exception as e:
        log("discord post failed: %s" % e)


def main():
    state = {}
    if os.path.exists(STATE):
        try:
            state = json.load(open(STATE))
        except Exception:
            state = {}

    log("== db chains")
    for db in PG_DBS:
        verify_chain("db pg/%s" % db, "db/pg/%s/" % db, check_pg_dump)
    for h in SQLITE_HOSTS:
        verify_chain("db sqlite/%s" % h, "db/sqlite/%s/" % h, check_sqlite_tar)
    verify_chain("db files/openwebui", "db/files/openwebui/",
                 lambda p: check_sqlite_tar(p, want_uploads=True))

    log("== etcd + configs")
    verify_etcd()
    verify_chain("pve config", "config/pve-config-", lambda p: check_targz_listing(p, ".json"))
    verify_chain("truenas config", "configs/truenas/", lambda p: check_targz_listing(p))
    for h in OPENWRT_HOSTS:
        verify_chain("openwrt %s" % h, "configs/openwrt/%s/" % h, lambda p: check_targz_listing(p))
    verify_chain("immich db", "immich-db/", check_pg_dump)

    log("== archive restore drill")
    archive_drill(state)

    fails = [r for r in results if not r[0]]
    ok = not fails
    state["last"] = {"at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                     "ok": ok, "passed": len(results) - len(fails), "failed": len(fails),
                     "failures": [n for _o, n, _d in fails][:10]}
    tmp = STATE + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(state, fh, indent=1)
    os.replace(tmp, STATE)

    lines = ["**restore drill %s** — %d passed, %d failed"
             % ("PASS" if ok else "FAIL", len(results) - len(fails), len(fails))]
    for o, n, d in results:
        if not o:
            lines.append("❌ %s — %s" % (n, d[:140]))
    post("\n".join(lines)[:1900])
    log("%d passed, %d failed" % (len(results) - len(fails), len(fails)))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
