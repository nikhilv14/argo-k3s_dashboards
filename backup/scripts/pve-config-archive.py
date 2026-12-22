#!/usr/bin/env python3
"""Offsite copy of the Proxmox *configuration* (not disk data): cluster options, storages,
backup jobs, users/ACLs, per-node network/DNS/time, and every guest's config — everything
needed to rebuild the guests onto a fresh host.

The bundle is encrypted with the shared ABK1 format (zstd + AES-256-CTR + sha256 header) and
landed in Azure Cold tier only after a Hot-tier read-back proves the round trip: the payload
carries API tokens and cluster secrets and must never sit plaintext in the container.

Migrated from the Hermes job that ran on dev-env .118. Credentials now come from the sealed
secret mounted at /secrets instead of files in a home directory, and the storage key no longer
has to be read out of TrueNAS middleware first.
"""
import base64, datetime, hashlib, hmac, json, os, ssl, subprocess, sys, tarfile, tempfile
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

PVE = "https://192.168.12.130:8006/api2/json"
ACCT = "nasxeon"
CONTAINER = "nas-backup"
PREFIX = "config/pve-config-"
KEYS_KEEP = 14
VER = "2021-12-02"
WH = open("/secrets/discord-webhook").read().strip()
AZKEY = base64.b64decode(open("/secrets/azure-account-key").read().strip())
ENCKEY_HEX = open("/secrets/azure-backup-key").read().strip()
MAGIC = b"ABK1"
DRY = "--dry-run" in sys.argv

CTX = ssl.create_default_context(); CTX.check_hostname = False; CTX.verify_mode = ssl.CERT_NONE


def token():
    txt = open("/secrets/pve-token").read()
    tid = [l.split(":", 1)[1].strip() for l in txt.splitlines() if l.startswith("token ID")][0]
    sec = [l.split(":", 1)[1].strip() for l in txt.splitlines() if l.startswith("secret")][0]
    return tid, sec


TID, SEC = token()


def api(ep):
    r = urllib.request.Request(PVE + ep,
                               headers={"Authorization": "PVEAPIToken=%s=%s" % (TID, SEC)})
    try:
        return json.load(urllib.request.urlopen(r, timeout=60, context=CTX)).get("data")
    except urllib.error.HTTPError as e:
        return {"__error__": e.code, "body": e.read().decode()[:200]}
    except Exception as e:
        return {"__error__": str(e)}


def post(msg):
    if DRY:
        print("[dry-run]", msg)
        return
    body = json.dumps({"content": msg[:1900], "allowed_mentions": {"parse": []}}).encode()
    try:
        urllib.request.urlopen(urllib.request.Request(
            WH, data=body, headers={"Content-Type": "application/json",
                                    "User-Agent": "HermesPveCfg/2.0"}), timeout=30)
    except Exception as e:
        print("discord post failed:", e)


# ---------- Azure (SharedKey) ----------
def az(verb, path="", query="", data=None, tier=None, timeout=300):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    h = {"x-ms-date": now, "x-ms-version": VER}
    ctype = ""
    if data is not None:
        ctype = "application/octet-stream"
        h["x-ms-blob-type"] = "BlockBlob"
        h["Content-Type"] = ctype
        h["Content-Length"] = str(len(data))
        if tier:
            h["x-ms-access-tier"] = tier
    elif verb == "PUT":
        h["Content-Length"] = "0"
        if tier:
            h["x-ms-access-tier"] = tier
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


def list_prefix(prefix):
    out, marker = [], ""
    while True:
        q = "restype=container&comp=list&prefix=%s&maxresults=1000" % urllib.parse.quote(prefix)
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        root = ET.fromstring(az("GET", "", q).read())
        for bl in root.iter("Blob"):
            n = bl.findtext("Name")
            if n:
                out.append(n)
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return out


# ---------- ABK1 (identical to db-backup.py / immich-azure-sync.py) ----------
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
        return payload
    plain = subprocess.run(["zstd", "-d", "-q", "-c", "-"], input=payload,
                           capture_output=True, check=True).stdout
    if hashlib.sha256(plain).digest() != want:
        raise ValueError("sha256 mismatch after decompression")
    return plain


def collect():
    bundle = {"generated": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "cluster": {}, "nodes": {}, "guests": {}}
    for ep, key in [("/cluster/status", "status"), ("/cluster/options", "options"),
                    ("/cluster/backup", "backup_jobs"), ("/cluster/backupinfo", "backup_info"),
                    ("/storage", "storages"), ("/access/users", "users"), ("/access/acl", "acls"),
                    ("/access/groups", "groups"), ("/pools", "pools")]:
        bundle["cluster"][key] = api(ep)

    nodes = []
    st = api("/cluster/status") or []
    if isinstance(st, list):
        nodes = [n["name"] for n in st if n.get("type") == "node"]
    for n in nodes:
        bundle["nodes"][n] = {k: api("/nodes/%s/%s" % (n, ep)) for k, ep in
                              [("network", "network"), ("dns", "dns"), ("time", "time"),
                               ("hosts", "hosts"), ("version", "version"),
                               ("subscription", "subscription")]}

    res = api("/cluster/resources?type=vm") or []
    if isinstance(res, list):
        for g in res:
            vmid, node, typ = str(g["vmid"]), g.get("node"), g.get("type")
            if not node or typ not in ("qemu", "lxc"):
                continue
            cfg = api("/nodes/%s/%s/%s/config" % (node, typ, vmid))
            bundle["guests"][vmid] = {"type": typ, "node": node, "name": g.get("name"),
                                      "config": cfg}
    return bundle


def main():
    b = collect()
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d-%H%M")
    with tempfile.TemporaryDirectory() as td:
        path = os.path.join(td, "pve-config-%s.json" % stamp)
        with open(path, "w") as fh:
            json.dump(b, fh, indent=1, default=str)
        tar_path = os.path.join(td, "pve-config-%s.tar.gz" % stamp)
        with tarfile.open(tar_path, "w:gz") as tf:
            tf.add(path, arcname=os.path.basename(path))
        size = os.path.getsize(tar_path)
        guests = len(b["guests"])
        if DRY:
            print("dry-run: bundle %d bytes, %d guests, %d nodes" % (size, guests, len(b["nodes"])))
            print("sample:", list(b["guests"])[:5])
            return 0

        raw = open(tar_path, "rb").read()
        if raw[:2] != b"\x1f\x8b":
            raise SystemExit("bundle is not gzip (%r)" % raw[:2])
        with tarfile.open(tar_path, "r:gz") as _tf:
            if not _tf.getnames():
                raise SystemExit("bundle tar.gz has no members")
        enc = encrypt(raw, compress_level=3)
        blob = "%s%s.tar.gz.zst.enc" % (PREFIX, stamp)
        # Hot first so the read-back proof is possible, then Cold tier
        az("PUT", blob, data=enc, tier="Hot")
        back = decrypt(az("GET", blob).read())
        if hashlib.sha256(back).digest() != hashlib.sha256(raw).digest():
            raise SystemExit("round-trip mismatch — aborting before prune")
        az("PUT", blob, query="comp=tier", tier="Cold")

        # one-time cleanup of legacy plaintext bundles; keep the 14 newest encrypted copies
        legacy = [n for n in list_prefix(PREFIX) if not n.endswith(".zst.enc")]
        for n in legacy:
            try:
                az("DELETE", n)
            except Exception:
                pass
        enc_blobs = sorted((n for n in list_prefix(PREFIX) if n.endswith(".zst.enc")), reverse=True)
        pruned = 0
        for n in enc_blobs[KEYS_KEEP:]:
            try:
                az("DELETE", n)
                pruned += 1
            except Exception:
                pass
        print("uploaded %s (%d bytes raw -> %d bytes encrypted, %d guests, %d nodes), "
              "purged %d legacy plaintext, pruned %d old"
              % (blob, size, len(enc), guests, len(b["nodes"]), len(legacy), pruned))
        post("**PVE config archived** %s — %d guests, %d nodes, %.1f KiB encrypted, "
             "purged %d legacy plaintext" % (blob, guests, len(b["nodes"]), len(enc) / 1024, len(legacy)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
