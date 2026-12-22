#!/usr/bin/env python3
"""Nightly database backups: pg-shared + the sqlite-only apps.

Postgres (pg-shared, namespace pg): one `pg_dump -Fc` per application database, taken over the
network as the owning role (no superuser, no kubectl exec). Runs from the postgres:19-alpine job
image so the client major matches the server.

SQLite (apps with no Postgres backend):
  ct104             media stack (prowlarr, radarr, sonarr, jellyfin, sabnzbd, maintainerr, aurral)
  ct111             heimdall (the CT111 docker instance)
  heimdall-lan      the k8s heimdall on the truenas-iscsi PVC (read through the Kubernetes exec API)
Each file is copied with sqlite3's online backup API inside the app's own host — the app keeps
running and the snapshot is consistent even with a hot journal or WAL.

App files not held in Postgres:
  openwebui         /app/backend/data/{uploads,vector_db} from the open-webui pod (tar via exec)

Every payload is encrypted with the same ABK1 format as the photos/docs/configs archive (zstd +
AES-256-CTR + sha256 header), uploaded to Hot tier, read back and compared before any older copy
is pruned (keep 2 per source). A plaintext copy stays in the HDD-pool staging folder.

NOTE: encrypt()/decrypt() must stay byte-identical with immich-azure-sync.py — one key, one format.
"""
import base64, datetime, hashlib, hmac, io, os, subprocess, sys, tarfile, tempfile
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

ACCT = "nasxeon"
CONTAINER = "nas-backup"
VER = "2021-12-02"
PREFIX = "db/"
LOCAL_ROOT = "/staging/configs/db"
KEEP_AZURE = 2
KEEP_LOCAL = 2

PG_HOST = "pg-shared.pg.svc.cluster.local"
PG_DBS = ["tandoor", "hydra", "kratos", "grafana", "openwebui", "donetick", "seerr"]

SECRETS = "/dbsecrets"
SSH_KEY = SECRETS + "/ssh-key"

# ssh targets: name -> (host, user, sqlite paths) — sqlite3 .backup runs on the host as root
SQLITE_HOSTS = {
    "ct104": ("192.168.12.142", "nikhil", [
        "/opt/appdata/prowlarr/prowlarr.db",
        "/opt/appdata/radarr/radarr.db",
        "/opt/appdata/sonarr/sonarr.db",
        "/opt/appdata/jellyfin/data/jellyfin.db",
        "/opt/appdata/sabnzbd/admin/history1.db",
        "/opt/appdata/maintainerr/maintainerr.sqlite",
        "/opt/appdata/aurral/aurral.db",
    ]),
    "ct111": ("192.168.12.173", "nikhil", [
        "/opt/ory/heimdall/config/www/app.sqlite",
    ]),
}

AZKEY = base64.b64decode(open("/secrets/azure-account-key").read().strip())
ENCKEY_HEX = open("/secrets/azure-backup-key").read().strip()
MAGIC = b"ABK1"
STAMP = datetime.datetime.now().strftime("%Y%m%d-%H%M")


def log(msg):
    print("%s %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


# ---------- Azure (SharedKey) ----------
def az(verb, path="", query="", data=None, ctype="", timeout=300, tier=None):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    h = {"x-ms-date": now, "x-ms-version": VER}
    if data is not None:
        ctype = ctype or "application/octet-stream"
        h["x-ms-blob-type"] = "BlockBlob"
        if tier:
            h["x-ms-access-tier"] = tier
        h["Content-Type"] = ctype
        h["Content-Length"] = str(len(data))
    ch = "".join("%s:%s\n" % (k.lower(), h[k]) for k in sorted(h) if k.lower().startswith("x-ms-"))
    enc = urllib.parse.quote(path or "", safe="/")
    cr = "/%s/%s/%s" % (ACCT, CONTAINER, enc)
    for kv in sorted([q for q in query.split("&") if q]):
        k, v = (kv.split("=", 1) + [""])[:2]
        cr += "\n%s:%s" % (k, urllib.parse.unquote(v))
    parts = [verb, "", "", h.get("Content-Length", ""), "", ctype, "", "", "", "", "", ""]
    sts = "\n".join(parts) + "\n" + ch + cr
    sig = base64.b64encode(hmac.new(AZKEY, sts.encode(), hashlib.sha256).digest()).decode()
    h["Authorization"] = "SharedKey %s:%s" % (ACCT, sig)
    url = "https://%s.blob.core.windows.net/%s/%s" % (ACCT, CONTAINER, enc)
    if query:
        url += "?" + query
    return urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h, method=verb),
                                  timeout=timeout)


def list_prefix(prefix):
    out, marker = [], ""
    while True:
        q = "restype=container&comp=list&prefix=%s&maxresults=1000" % urllib.parse.quote(prefix)
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        root = ET.fromstring(az("GET", "", q).read())
        for bl in root.iter("Blob"):
            n, s, lm = bl.findtext("Name"), bl.findtext("Properties/Content-Length"), \
                bl.findtext("Properties/Last-Modified")
            if n:
                out.append((n, int(s or 0), lm))
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return out


# ---------- ABK1 (identical to immich-azure-sync.py) ----------
def encrypt(data, compress_level=0):
    payload = data
    if compress_level:
        payload = subprocess.run(["zstd", "-q", "-c", "-%d" % compress_level, "-"],
                                 input=payload, capture_output=True, check=True).stdout
    iv = os.urandom(16)
    ct = subprocess.run(["openssl", "enc", "-aes-256-ctr", "-K", ENCKEY_HEX,
                         "-iv", iv.hex(), "-nosalt"], input=payload,
                        capture_output=True, check=True).stdout
    return MAGIC + iv + hashlib.sha256(data).digest() + ct


def decrypt(blob_bytes):
    if blob_bytes[:4] != MAGIC:
        raise ValueError("not an ABK1 object")
    iv, want, ct = blob_bytes[4:20], blob_bytes[20:52], blob_bytes[52:]
    payload = subprocess.run(["openssl", "enc", "-d", "-aes-256-ctr", "-K", ENCKEY_HEX,
                              "-iv", iv.hex(), "-nosalt"], input=ct,
                             capture_output=True, check=True).stdout
    if hashlib.sha256(payload).digest() == want:
        return payload, False
    plain = subprocess.run(["zstd", "-d", "-q", "-c", "-"], input=payload,
                           capture_output=True, check=True).stdout
    if hashlib.sha256(plain).digest() != want:
        raise ValueError("sha256 mismatch after decompression")
    return plain, True


# ---------- sources ----------
def pg_dump(db):
    env = dict(os.environ, PGPASSWORD=os.environ[db.upper() + "_PASSWORD"])
    p = subprocess.run(["pg_dump", "-Fc", "-h", PG_HOST, "-p", "5432", "-U", db, "-d", db],
                       env=env, capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("pg_dump %s failed: %s" % (db, p.stderr.decode()[:300]))
    return p.stdout


REMOTE_SCRIPT = r'''import sqlite3, sys, tarfile, tempfile, os
paths = __PATHS__
out = sys.stdout.buffer
tf = tarfile.open(fileobj=out, mode="w|")
for p in paths:
    if not os.path.exists(p):
        sys.stderr.write("missing %s\n" % p)
        continue
    fd, tmp = tempfile.mkstemp(suffix=".db", dir="/tmp"); os.close(fd)
    src = sqlite3.connect(p, timeout=20)
    dst = sqlite3.connect(tmp)
    src.backup(dst); dst.close(); src.close()
    tf.add(tmp, arcname=p.lstrip("/"))
    os.unlink(tmp)
tf.close()
'''


def tar_from_host(name):
    host, user, paths = SQLITE_HOSTS[name]
    p = subprocess.run(
        ["ssh", "-i", SSH_KEY, "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
         "-o", "UserKnownHostsFile=/dev/null", "-o", "ConnectTimeout=15",
         "%s@%s" % (user, host), "sudo -n python3 -"],
        input=REMOTE_SCRIPT.replace("__PATHS__", repr(paths)).encode(), capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("ssh %s failed: %s" % (host, p.stderr.decode()[-300:]))
    if len(p.stdout) < 512:
        raise RuntimeError("ssh %s returned %d bytes" % (host, len(p.stdout)))
    if p.stderr:
        log("  %s stderr: %s" % (name, p.stderr.decode().strip().replace("\n", "; ")[:200]))
    return p.stdout


def heimdall_lan_tar():
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    base = ["kubectl", "--server=https://kubernetes.default.svc",
            "--token=" + open(sa + "/token").read().strip(),
            "--certificate-authority=" + sa + "/ca.crt", "-n", "admin-dash"]
    gp = subprocess.run(base + ["get", "pods", "-l", "app=heimdall-lan", "-o",
                                "jsonpath={.items[0].metadata.name}"], capture_output=True)
    if gp.returncode != 0 or not gp.stdout.strip():
        raise RuntimeError("heimdall-lan pod lookup failed: %s" % gp.stderr.decode()[-200:])
    pod = gp.stdout.decode().strip()
    p = subprocess.run(base + ["exec", pod, "-c", "heimdall", "--", "sh", "-c",
                               "base64 -w0 /config/www/app.sqlite"], capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("kubectl exec failed: %s" % p.stderr.decode()[-300:])
    raw = base64.b64decode(p.stdout.strip())
    if not raw.startswith(b"SQLite format 3"):
        raise RuntimeError("heimdall-lan app.sqlite: unexpected header %r" % raw[:16])
    buf = io.BytesIO()
    tf = tarfile.open(fileobj=buf, mode="w")
    ti = tarfile.TarInfo("config/www/app.sqlite")
    ti.size = len(raw)
    ti.mtime = int(datetime.datetime.now().timestamp())
    tf.addfile(ti, io.BytesIO(raw))
    tf.close()
    return buf.getvalue()


# ---------- ship one source ----------
def ship(src, ext, payload):
    """Encrypt, upload Hot, verify round trip, keep 2 in azure + 2 plaintext local copies."""
    prefix = PREFIX + src + "/"
    name = "%s-%s.%s" % (src.split("/")[-1], STAMP, ext)
    blob = prefix + name + ".zst.enc"

    enc = encrypt(payload, compress_level=3)
    az("PUT", blob, data=enc, tier="Hot")
    back = az("GET", blob).read()
    plain, decompressed = decrypt(back)
    if hashlib.sha256(plain).hexdigest() != hashlib.sha256(payload).hexdigest():
        raise RuntimeError("round-trip mismatch for %s — NOT pruning older copies" % src)
    log("  %-24s %8.1f KiB raw -> %7.1f KiB enc, verified%s"
        % (src, len(payload) / 1024.0, len(enc) / 1024.0, " (zstd)" if decompressed else ""))

    # local plaintext copy for a quick restore
    ldir = os.path.join(LOCAL_ROOT, src)
    os.makedirs(ldir, exist_ok=True)
    tmp = os.path.join(ldir, name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(payload)
    os.replace(tmp, os.path.join(ldir, name))
    local = sorted(f for f in os.listdir(ldir) if not f.endswith(".tmp"))
    for old in local[:-KEEP_LOCAL]:
        os.remove(os.path.join(ldir, old))

    # retention in azure, only after the new blob is proven
    blobs = sorted((b[0] for b in list_prefix(prefix)), reverse=True)
    for old in blobs[KEEP_AZURE:]:
        try:
            az("DELETE", old)
        except urllib.error.HTTPError as e:
            log("  prune %s failed: %s" % (old, e.code))
    return blob


def openwebui_files_tar():
    """User uploads + vector store live on the open-webui PVC, not in Postgres."""
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    base = ["kubectl", "--server=https://kubernetes.default.svc",
            "--token=" + open(sa + "/token").read().strip(),
            "--certificate-authority=" + sa + "/ca.crt", "-n", "llm"]
    gp = subprocess.run(base + ["get", "pods", "-l", "app=open-webui", "-o",
                                "jsonpath={.items[0].metadata.name}"], capture_output=True)
    if gp.returncode != 0 or not gp.stdout.strip():
        raise RuntimeError("open-webui pod lookup failed: %s" % gp.stderr.decode()[-200:])
    pod = gp.stdout.decode().strip()
    p = subprocess.run(base + ["exec", pod, "-c", "open-webui", "--", "sh", "-c",
                               "cd /app/backend/data && tar czf - uploads vector_db | base64 -w0"],
                       capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("kubectl exec failed: %s" % p.stderr.decode()[-300:])
    raw = base64.b64decode(p.stdout.strip())
    names = tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz").getnames()
    if not names:
        raise RuntimeError("open-webui tar is empty")
    return raw


def main():
    failed = []
    log("== postgres (pg-shared)")
    for db in PG_DBS:
        try:
            ship("pg/" + db, "dump", pg_dump(db))
        except Exception as e:
            log("FAIL pg/%s: %s" % (db, e))
            failed.append("pg/" + db)

    log("== sqlite")
    targets = [(n, tar_from_host) for n in SQLITE_HOSTS]
    targets.append(("heimdall-lan", lambda name: heimdall_lan_tar()))
    for name, fn in targets:
        try:
            ship("sqlite/" + name, "tar", fn(name))
        except Exception as e:
            log("FAIL sqlite/%s: %s" % (name, e))
            failed.append("sqlite/" + name)

    log("== app files")
    try:
        ship("files/openwebui", "tar.gz", openwebui_files_tar())
    except Exception as e:
        log("FAIL files/openwebui: %s" % (e,))
        failed.append("files/openwebui")

    if failed:
        log("FAILED sources: %s" % ", ".join(failed))
        return 1
    log("all %d sources backed up and verified" % (len(PG_DBS) + len(targets) + 1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
