#!/usr/bin/python3
"""Back up Immich photos, Docs and database dumps to Azure Blob — compressed and encrypted.

Design
  * Every object is compressed (zstd) then encrypted (AES-256-CTR with a random per-file IV).
    Header layout: b"ABK1" | iv(16) | sha256(plaintext)(32) | ciphertext
    The sha256 lets a restore verify a file before it is written back.
  * The master key lives at /root/.azure-backup.key (0600, root only) and is NOT stored in the
    blob. Without that file the backups are unrecoverable — copy it somewhere safe.
  * Delta: a local manifest records (size, mtime, stored size) per file, so unchanged files cost
    one stat() and nothing else: no re-read, no re-encrypt, no upload.
  * Archive tier for photos and docs (large, immutable, restore is rare); Hot for the small
    database dumps.

Usage
  immich-azure-sync.py --photos            sync the Immich library (Archive)
  immich-azure-sync.py --docs              sync /mnt/Generic_1TB/Docs minus workspace/ (Archive)
  immich-azure-sync.py --db                upload staged pg_dump (Hot), keep 2
  immich-azure-sync.py --verify 5          download+decrypt N random blobs, check sha256
  immich-azure-sync.py --photos --dry-run --limit 10
"""
import argparse, base64, datetime, hashlib, hmac, json, os, random, subprocess
import urllib.error, urllib.parse, urllib.request, xml.etree.ElementTree as ET

ACCT = "nasxeon"
CONTAINER = "nas-backup"
LIBRARY = "/mnt/Generic_1TB/k3s_pool/k8s-nfs/vols/pvc-58703ee0-d9a1-4d31-8761-2efdf21a7e61"
PHOTO_PREFIX = "immich-photos/"
DOCS_SRC = "/mnt/Generic_1TB/Docs"
DOCS_PREFIX = "docs/"
DOCS_EXCLUDE = {"workspace"}
DB_STAGING = "/mnt/Generic_1TB/backups/azure-staging/immich-db"
DB_PREFIX = "immich-db/"
DB_KEEP = 2
MANIFEST_DIR = "/mnt/Generic_1TB/backups/azure-staging/manifests"
KEYFILE_ENC = "/secrets/azure-backup-key"
VER = "2021-12-02"
MAGIC = b"ABK1"


def notify(msg):
    """Post a one-line run summary to #general, same channel the other backup jobs use."""
    try:
        path = "/root/.discord-general-webhook"
        if not os.path.exists(path):
            return
        url = open(path).read().strip()
        body = json.dumps({"content": msg[:1900], "allowed_mentions": {"parse": []}}).encode()
        req = urllib.request.Request(url, data=body,
                                     headers={"Content-Type": "application/json",
                                              "User-Agent": "HermesBackup/1.0"}, method="POST")
        urllib.request.urlopen(req, timeout=30)
    except Exception as e:
        log("notify failed: %s" % str(e)[:120])


def log(msg):
    print("%s %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def az_key():
    # was midclt against TrueNAS middleware; the key now arrives from the sealed secret so the
    # job can run from a pod instead of the NAS itself
    return base64.b64decode(open("/secrets/azure-account-key").read().strip())


AZKEY = az_key()
with open(KEYFILE_ENC) as _fh:
    ENCKEY_HEX = _fh.read().strip()


def _sign(verb, path, query, content_length=0, content_type="", xms_headers=None):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    hdrs = {"x-ms-date": now, "x-ms-version": VER}
    if xms_headers:
        hdrs.update(xms_headers)
    ch = "".join("%s:%s\n" % (k.lower(), hdrs[k]) for k in sorted(hdrs))
    cr = "/%s/%s" % (ACCT, path)
    if query:
        for kv in sorted(query.split("&")):
            k, v = (kv.split("=", 1) + [""])[:2]
            cr += "\n%s:%s" % (k, urllib.parse.unquote(v))
    sts = "\n".join([verb, "", "", str(content_length) if content_length else "",
                     "", content_type, "", "", "", "", "", ""]) + "\n" + ch + cr
    sig = base64.b64encode(hmac.new(AZKEY, sts.encode("utf-8"), hashlib.sha256).digest()).decode()
    return now, sig


def request(verb, path, query="", data=None, tier=None, blob_type=None):
    xms = {}
    if tier:
        xms["x-ms-access-tier"] = tier
    if blob_type:
        xms["x-ms-blob-type"] = blob_type
    n = len(data) if data is not None else 0
    ctype = "application/octet-stream" if data is not None else ""
    enc = urllib.parse.quote(path, safe="/")
    now, sig = _sign(verb, enc, query, n, ctype, xms)
    url = "https://%s.blob.core.windows.net/%s" % (ACCT, enc) + ("?" + query if query else "")
    h = {"x-ms-date": now, "x-ms-version": VER, "Authorization": "SharedKey %s:%s" % (ACCT, sig)}
    h.update(xms)
    if data is not None:
        h["Content-Type"] = ctype
        h["Content-Length"] = str(n)
    return urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h, method=verb), timeout=300)


def list_blobs(prefix):
    found, marker = {}, ""
    while True:
        q = "restype=container&comp=list&prefix=%s&maxresults=5000" % urllib.parse.quote(prefix)
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        root = ET.fromstring(request("GET", CONTAINER, q).read())
        for bl in root.iter("Blob"):
            n = bl.findtext("Name")
            s = bl.findtext("Properties/Content-Length")
            if n:
                found[n] = int(s or 0)
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return found


def put(blob, data, tier):
    request("PUT", "%s/%s" % (CONTAINER, blob), "", data=data, tier=tier, blob_type="BlockBlob")


def get_blob(blob):
    return request("GET", "%s/%s" % (CONTAINER, blob)).read()


def delete(blob):
    request("DELETE", "%s/%s" % (CONTAINER, blob))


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


def _mpath(label):
    return os.path.join(MANIFEST_DIR, ".manifest-%s.json" % label)


def load_manifest(label):
    p = _mpath(label)
    if os.path.exists(p):
        with open(p) as fh:
            return json.load(fh)
    return {}


def save_manifest(label, man):
    os.makedirs(MANIFEST_DIR, exist_ok=True)
    tmp = _mpath(label) + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(man, fh)
    os.replace(tmp, _mpath(label))
    os.chmod(_mpath(label), 0o600)


def sync_tree(src, prefix, tier, label, compress_level, excludes, dry, limit):
    log("%s: start src=%s prefix=%s tier=%s compress=%s" % (label, src, prefix, tier.upper(), compress_level or "off"))
    man = load_manifest(label)
    remote = list_blobs(prefix)
    log("%s: remote blobs=%d manifest=%d" % (label, len(remote), len(man)))

    local = []
    for dirpath, _, files in os.walk(src):
        for f in files:
            if f.startswith("."):
                continue
            p = os.path.join(dirpath, f)
            rel = os.path.relpath(p, src)
            parts = rel.split(os.sep)
            if any(x.startswith(".") for x in parts):
                continue
            if excludes and any(x in excludes for x in parts):
                continue
            try:
                st = os.stat(p)
            except OSError:
                continue
            local.append((rel, st.st_size, st.st_mtime_ns, p))
    log("%s: local files=%d (%.2f GiB)" % (label, len(local), sum(x[1] for x in local) / 2**30))

    todo = []
    for rel, size, mtime, path in local:
        blob = prefix + rel.replace(os.sep, "/") + (".zst.enc" if compress_level else ".enc")
        ent = man.get(rel)
        if ent and ent[0] == size and ent[1] == mtime and remote.get(blob) == ent[2]:
            continue
        todo.append((rel, size, mtime, path, blob))
    log("%s: to upload=%d" % (label, len(todo)))
    if limit:
        todo = todo[:limit]
        log("%s: limited to %d" % (label, len(todo)))

    done = uploaded = 0
    for rel, size, mtime, path, blob in todo:
        if dry:
            log("DRY would upload %s (%.1f MiB)" % (blob, size / 2**20))
            continue
        try:
            with open(path, "rb") as fh:
                plain = fh.read()
            body = encrypt(plain, compress_level)
            put(blob, body, tier)
            man[rel] = [size, mtime, len(body)]
            uploaded += size
            done += 1
            if done % 100 == 0:
                log("%s: progress %d uploaded (%.2f GiB in, %.2f GiB stored)"
                    % (label, done, uploaded / 2**30, sum(v[2] for v in man.values()) / 2**30))
        except Exception as e:
            log("%s: FAILED %s: %s" % (label, blob, str(e)[:160]))
    if not dry:
        save_manifest(label, man)
    stored_all = sum(v[2] for v in man.values())
    log("%s: done uploaded=%d plaintext=%.2f GiB stored=%.2f GiB"
        % (label, done, uploaded / 2**30, stored_all / 2**30))
    if not dry:
        notify("**%s archive %s** %d new/changed (%.2f GiB in, %.2f GiB stored), "
               "total in Azure: %.2f GiB, tier %s"
               % (label.capitalize(), "OK" if done or not todo else "noop", done,
                  uploaded / 2**30, stored_all / 2**30, stored_all / 2**30, tier.upper()))


def sync_photos(dry, limit):
    sync_tree(LIBRARY, PHOTO_PREFIX, "Archive", "photos", 1, None, dry, limit)


def sync_docs(dry, limit):
    sync_tree(DOCS_SRC, DOCS_PREFIX, "Archive", "docs", 3, DOCS_EXCLUDE, dry, limit)


def sync_db():
    if not os.path.isdir(DB_STAGING):
        log("db: staging dir missing")
        return
    staged = sorted(f for f in os.listdir(DB_STAGING) if f.startswith("immich-") and f.endswith(".dump"))
    if not staged:
        log("db: nothing staged")
        return
    man = load_manifest("db")
    remote = list_blobs(DB_PREFIX)
    for fname in staged:
        local = os.path.join(DB_STAGING, fname)
        size = os.path.getsize(local)
        blob = DB_PREFIX + fname + ".enc"
        ent = man.get(fname)
        if ent and ent[0] == size and remote.get(blob):
            log("db: %s already stored" % fname)
            continue
        with open(local, "rb") as fh:
            body = encrypt(fh.read(), 0)
        put(blob, body, "Hot")
        man[fname] = [size, 0, len(body)]
        log("db: uploaded %s (%.1f MiB -> %.1f MiB stored, HOT)" % (fname, size / 2**20, len(body) / 2**20))
    save_manifest("db", man)
    names = sorted(k for k in remote if k.endswith(".enc"))
    pruned = 0
    for old in names[:-DB_KEEP]:
        delete(old)
        pruned += 1
        log("db: pruned remote %s" % old)
    kept = sorted(k for k in list_blobs(DB_PREFIX) if k.endswith(".enc"))
    notify("**Immich db archive OK** %d cop(ies) in Azure Hot: %s"
           % (len(kept), ", ".join(k.split("/")[-1] for k in kept)))


def verify(prefix, n):
    blobs = list(list_blobs(prefix).keys())
    if not blobs:
        log("verify: nothing under %s" % prefix)
        return
    ok = bad = 0
    for b in random.sample(blobs, min(n, len(blobs))):
        try:
            plain, was_z = decrypt(get_blob(b))
            log("verify OK   %-62s %8.2f MiB compressed=%s" % (b[:62], len(plain) / 2**20, was_z))
            ok += 1
        except Exception as e:
            log("verify FAIL %-62s %s" % (b[:62], str(e)[:110]))
            bad += 1
    log("verify: %d ok, %d failed" % (ok, bad))


def selftest():
    """Prove encrypt -> upload -> download -> decrypt -> sha256 on a throwaway Hot blob.
    Archive blobs can't be read back without rehydration, so this uses Hot."""
    payload = (b"selftest " + os.urandom(64)) * 2000
    body = encrypt(payload, 3)
    blob = "_selftest/%s.bin" % os.urandom(6).hex()
    put(blob, body, "Hot")
    try:
        back, was_z = decrypt(get_blob(blob))
        ok = back == payload
        log("selftest: roundtrip=%s compressed=%s plaintext=%d stored=%d (%.1f%% saved)"
            % (ok, was_z, len(payload), len(body), 100.0 * (1 - len(body) / len(payload))))
    finally:
        delete(blob)
    if not ok:
        raise SystemExit("selftest FAILED")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--photos", action="store_true")
    ap.add_argument("--docs", action="store_true")
    ap.add_argument("--db", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--verify", type=int, default=0)
    ap.add_argument("--verify-prefix", default=PHOTO_PREFIX)
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    if a.selftest:
        selftest()
    if a.list:
        for p in (PHOTO_PREFIX, DOCS_PREFIX, DB_PREFIX):
            r = list_blobs(p)
            log("remote %-16s blobs=%d stored=%.2f GiB" % (p, len(r), sum(r.values()) / 2**30))
    if a.photos:
        sync_photos(a.dry_run, a.limit)
    if a.docs:
        sync_docs(a.dry_run, a.limit)
    if a.db:
        sync_db()
    if a.verify:
        verify(a.verify_prefix, a.verify)
