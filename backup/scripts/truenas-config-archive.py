#!/usr/bin/env python3
"""Back up the TrueNAS configuration: native export, local copy, encrypted offsite copy.

1. POST /api/v2.0/config/save {"secretseed": true} — the appliance returns the config tar
   (freenas-v1.db + pwenc_secret) in the response body. Nothing is written on the appliance and
   nothing is scheduled there.
2. Keep the plaintext tar in the HDD-pool staging folder for a fast local restore.
3. Encrypt it with the same ABK1 format as the photo/Docs archive (zstd + AES-256-CTR + sha256
   header) and upload to Hot tier — these are ~1 MB, so the cold tiers' minimum retention would
   cost more than Hot and a restore should not wait on rehydration.
4. Read the blob back, decrypt it and compare sha256 before touching any older copy. Retention is
   "keep 2, prune only after the new one is proven", so a failed run never deletes the last copy.

NOTE: encrypt()/decrypt() must stay byte-identical with immich-azure-sync.py — one key, one format.
"""
import base64, datetime, email.utils, hashlib, hmac, os, ssl, subprocess, sys
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

TN = "https://192.168.12.50/api/v2.0"
TKEY = open("/secrets/truenas-api-key").read().strip()
ACCT = "nasxeon"
CONTAINER = "nas-backup"
PREFIX = "configs/truenas/"
VER = "2021-12-02"
LOCAL_DIR = "/mnt/Generic_1TB/backups/azure-staging/configs/truenas"
KEEP_AZURE = 2
KEEP_LOCAL = 6

AZKEY = base64.b64decode(open("/secrets/azure-account-key").read().strip())
ENCKEY_HEX = open("/secrets/azure-backup-key").read().strip()
MAGIC = b"ABK1"
CTX = ssl.create_default_context(); CTX.check_hostname = False; CTX.verify_mode = ssl.CERT_NONE


def log(msg):
    print("%s %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


# ---------- Azure (SharedKey) ----------
def az(verb, path="", query="", data=None, ctype="", timeout=300, tier=None):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    h = {"x-ms-date": now, "x-ms-version": VER}
    if data is not None:
        # the header and the string-to-sign must carry the SAME Content-Type, so resolve the
        # default into the variable rather than only into the header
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


# ---------- TrueNAS export ----------
def fetch_config():
    r = urllib.request.Request(TN + "/config/save", data=b'{"secretseed": true}', method="POST",
                               headers={"Authorization": "Bearer " + TKEY,
                                        "Content-Type": "application/json"})
    return urllib.request.urlopen(r, timeout=300, context=CTX).read()


def stamp_of(name):
    """truenas-config-20261216-1730.tar(.zst.enc) -> datetime, for retention ordering."""
    base = os.path.basename(name)
    try:
        d = base.split("truenas-config-")[1][:13]  # YYYYMMDD-HHMM
        return datetime.datetime.strptime(d, "%Y%m%d-%H%M")
    except Exception:
        return datetime.datetime.min


def main():
    try:
        tar = fetch_config()
    except Exception as e:
        log("FAIL: TrueNAS config save failed: %s" % e)
        return 1
    if len(tar) < 10000 or tar[257:262] != b"ustar":
        log("FAIL: response is not a tar (%d bytes, magic %r)" % (len(tar), tar[257:262]))
        return 1
    log("got config tar %d bytes, sha256=%s" % (len(tar), hashlib.sha256(tar).hexdigest()[:12]))

    now = datetime.datetime.now()
    stem = "truenas-config-%s" % now.strftime("%Y%m%d-%H%M")

    # 1. local plaintext copy (fast restore, no rehydration, sits on the box that holds the secrets)
    os.makedirs(LOCAL_DIR, exist_ok=True)
    local_path = os.path.join(LOCAL_DIR, stem + ".tar")
    tmp = local_path + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(tar)
    os.replace(tmp, local_path)
    log("local copy %s (%d bytes)" % (local_path, len(tar)))

    # 2. encrypted offsite copy
    blob = PREFIX + stem + ".tar.zst.enc"
    enc = encrypt(tar, compress_level=3)
    az("PUT", blob, data=enc, tier="Hot")
    log("uploaded %s (%d bytes encrypted, %.0f%% of plaintext)"
        % (blob, len(enc), 100.0 * len(enc) / len(tar)))

    # 3. prove it before pruning anything
    back = az("GET", blob).read()
    plain, decompressed = decrypt(back)
    if hashlib.sha256(plain).hexdigest() != hashlib.sha256(tar).hexdigest():
        log("FAIL: round-trip comparison failed — NOT pruning older copies")
        return 1
    log("verified round trip: download+decrypt+sha256 ok (decompressed=%s)" % decompressed)

    # 4. retention — only reached once the new copy is proven
    blobs = sorted(list_prefix(PREFIX), key=lambda b: stamp_of(b[0]), reverse=True)
    for name, _size, _lm in blobs[KEEP_AZURE:]:
        try:
            az("DELETE", name)
            log("pruned azure %s" % name)
        except urllib.error.HTTPError as e:
            log("prune failed %s: %s" % (name, e.code))
    log("azure now holds %d copy(ies), newest %s" % (min(KEEP_AZURE, len(blobs)), blobs[0][0] if blobs else "-"))

    local = sorted((f for f in os.listdir(LOCAL_DIR) if f.endswith(".tar")),
                   key=stamp_of, reverse=True)
    for old in local[KEEP_LOCAL:]:
        os.remove(os.path.join(LOCAL_DIR, old))
        log("pruned local %s" % old)
    log("done: local=%d azure=%d" % (min(KEEP_LOCAL, len(local)), min(KEEP_AZURE, len(blobs))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
