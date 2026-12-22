#!/usr/bin/env python3
"""Ship the newest k3s etcd snapshot per control-plane node to Azure Archive.

Replaces the Hermes job etcd-archive-daily (which ran on dev-env .118 and SSHed to the nodes).
Now everything arrives through one path: each control-plane node's collector DaemonSet copies its
local snapshots onto the NAS export, and node1 writes there directly via etcd-snapshot-dir.
No SSH, no node credentials.

  /collected/*            snapshots collected from the two VM control planes
  keeps 7 per node in Azure Hot tier (small, needs a fast restore), ABK1 encrypted
  (a k3s etcd snapshot holds every cluster Secret: CA keys, tokens, SealedSecrets key)
"""
import base64, datetime, hashlib, hmac, json, os, re, ssl, subprocess, sys
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

ACCT = "nasxeon"
CONTAINER = "nas-backup"
PREFIX = "etcd/"
SRC = "/collected/k3s-snapshots"
KEEP_PER_NODE = 7
VER = "2021-12-02"
WH = open("/secrets/discord-webhook").read().strip()
AZKEY = open("/secrets/azure-account-key").read().strip()
KEY = base64.b64decode(AZKEY)
ENCKEY_HEX = open("/secrets/azure-backup-key").read().strip()
MAGIC = b"ABK1"


# ---------- ABK1 (identical to db-backup.py / immich-azure-sync.py) ----------
def encrypt(data, compress_level=3):
    payload = subprocess.run(["zstd", "-q", "-c", "-%d" % compress_level, "-"],
                             input=data, capture_output=True, check=True).stdout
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


def blob_request(verb, path, query="", data=None, tier=None, headers=None):
    """Signed SharedKey request. Two things bite here and both give a bare 403:
    every x-ms-* header must appear in the canonical headers (sorted, lowercased), and
    Content-Length/Content-Type must sit in slots 4 and 6 of the string-to-sign."""
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    h = {"x-ms-date": now, "x-ms-version": VER}
    for k, v in (headers or {}).items():
        h[k] = v
    ctype = ""
    if tier:
        h["x-ms-access-tier"] = tier
    if data is not None:
        ctype = "application/octet-stream"
        h["x-ms-blob-type"] = "BlockBlob"
        h["Content-Type"] = ctype
        h["Content-Length"] = str(len(data))
    elif verb == "PUT":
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
    sig = base64.b64encode(hmac.new(KEY, sts.encode(), hashlib.sha256).digest()).decode()
    h["Authorization"] = "SharedKey %s:%s" % (ACCT, sig)
    url = "https://%s.blob.core.windows.net/%s/%s" % (ACCT, CONTAINER, enc)
    if query:
        url += "?" + query
    return urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h, method=verb),
                                  timeout=300)


def list_prefix(prefix):
    out, marker = [], ""
    while True:
        q = "restype=container&comp=list&prefix=%s&maxresults=2000" % urllib.parse.quote(prefix)
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        root = ET.fromstring(blob_request("GET", "", q).read())
        for bl in root.iter("Blob"):
            n = bl.findtext("Name"); s = bl.findtext("Properties/Content-Length")
            if n:
                out.append((n, int(s or 0)))
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return out


def post(msg):
    body = json.dumps({"content": msg[:1900], "allowed_mentions": {"parse": []}}).encode()
    try:
        urllib.request.urlopen(urllib.request.Request(
            WH, data=body, headers={"Content-Type": "application/json",
                                    "User-Agent": "HermesEtcd/2.0"}), timeout=30)
    except Exception as e:
        print("discord post failed:", e)


HOST_RE = re.compile(r"(?:etcd-snapshot-|offsite-|snapshot-)?([a-z0-9][a-z0-9.-]+?)-(?:1[6-9]\d{8,}|\d{10,})")


def node_of(name):
    m = HOST_RE.search(name)
    return m.group(1) if m else "unknown"


def main():
    if not os.path.isdir(SRC):
        post("**etcd archive FAILED** — collector path %s missing" % SRC)
        return 1

    files = {}
    for f in sorted(os.listdir(SRC)):
        p = os.path.join(SRC, f)
        if not os.path.isfile(p) or f.startswith("."):
            continue
        node = node_of(f)
        prev = files.get(node)
        if prev is None or os.path.getmtime(p) > os.path.getmtime(prev):
            files[node] = p

    if not files:
        print("FAIL: no snapshots under %s" % SRC)
        post("**etcd archive FAILED** — no snapshots found under %s" % SRC)
        return 1

    existing = dict(list_prefix(PREFIX))

    uploaded, present, failed = [], [], []
    for node, path in sorted(files.items()):
        blob = PREFIX + os.path.basename(path)
        size = os.path.getsize(path)
        if blob in existing:
            present.append("%s (%s)" % (node, "%d MiB" % (size // 2**20)))
            continue
        try:
            with open(path, "rb") as fh:
                raw = fh.read()
            enc = encrypt(raw)
            # Hot tier on purpose: ~8 MiB compressed each, restore must not wait on rehydration,
            # and the monthly restore-drill reads them back to prove the key
            blob_request("PUT", blob, data=enc, tier="Hot")
            back = decrypt(blob_request("GET", blob).read())
            if hashlib.sha256(back).digest() != hashlib.sha256(raw).digest():
                raise RuntimeError("round-trip mismatch after upload")
            print("uploaded %s (%d MiB raw -> %d MiB encrypted, verified)"
                  % (blob, size // 2**20, len(enc) // 2**20))
            uploaded.append("%s (%d MiB)" % (node, size // 2**20))
        except urllib.error.HTTPError as e:
            detail = "%s %s" % (e.code, e.read().decode()[:140])
            print("upload failed %s: %s" % (blob, detail))
            failed.append("%s: %s" % (node, detail))
        except Exception as e:
            print("upload failed %s: %s" % (blob, str(e)[:140]))
            failed.append("%s: %s" % (node, str(e)[:80]))

    # prune per node in Azure
    pruned = 0
    by_node = {}
    for name, _size in list_prefix(PREFIX):
        by_node.setdefault(node_of(os.path.basename(name)), []).append(name)
    for node, names in by_node.items():
        names.sort(reverse=True)
        for old in names[KEEP_PER_NODE:]:
            try:
                blob_request("DELETE", old)
                pruned += 1
            except Exception:
                pass

    print("newest per node: %s" % {k: os.path.basename(v) for k, v in files.items()})
    print("uploaded=%d present=%d failed=%d pruned=%d"
          % (len(uploaded), len(present), len(failed), pruned))
    if failed:
        post("**etcd archive PARTIAL** %d uploaded, %d already archived, %d failed — %s"
             % (len(uploaded), len(present), len(failed), "; ".join(failed)[:600]))
        return 1
    post("**etcd archive OK** %d uploaded (ABK1 encrypted), %d already archived (%s), pruned %d old blob(s)"
         % (len(uploaded), len(present), ", ".join(uploaded or present)[:400], pruned))
    return 0


if __name__ == "__main__":
    sys.exit(main())
