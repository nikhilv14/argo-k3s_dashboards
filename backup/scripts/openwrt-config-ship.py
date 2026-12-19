#!/usr/bin/env python3
"""Ship the OpenWrt router config backups from the NAS staging dir to Azure.

Routers write `<id>-config-<YYYYMMDD-HHMM>.tar.gz` straight into
/mnt/Generic_1TB/backups/azure-staging/configs/openwrt/ (host-scoped NFS export).
This job encrypts each new archive with the same ABK1 format/key as photos and docs, puts it in
Azure under configs/openwrt/<id>/, reads it back and compares sha256 before pruning, then trims
Azure to the 2 newest per host and the local directory to the 14 newest.

NOTE: encrypt()/decrypt() must stay byte-identical with immich-azure-sync.py and
truenas-config-archive.py — one key, one format.
"""
import base64, datetime, hashlib, hmac, os, re, subprocess, sys
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

ACCT = "nasxeon"
CONTAINER = "nas-backup"
PREFIX = "configs/openwrt/"
SRC = "/staging/configs/openwrt"
VER = "2021-12-02"
KEEP_AZURE = 2
KEEP_LOCAL = 14

AZKEY = base64.b64decode(open("/secrets/azure-account-key").read().strip())
ENCKEY_HEX = open("/secrets/azure-backup-key").read().strip()
MAGIC = b"ABK1"
NAME_RE = re.compile(r"^(?P<host>.+)-config-(?P<stamp>\d{8}-\d{4})\.tar\.gz$")


def log(msg):
    print("%s %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


# ---------- Azure SharedKey (same signing rules as the other backup jobs) ----------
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


def list_blobs(prefix):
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


# ---------- ABK1 ----------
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


def main():
    if not os.path.isdir(SRC):
        log("no staging dir %s" % SRC)
        return 1

    files = {}
    for name in os.listdir(SRC):
        m = NAME_RE.match(name)
        if m and os.path.isfile(os.path.join(SRC, name)):
            files.setdefault(m.group("host"), []).append((m.group("stamp"), name))
    if not files:
        log("no archives in %s" % SRC)
        return 0

    remote = set(os.path.basename(n) for n in list_blobs(PREFIX))
    uploaded = verified = skipped = failed = 0

    for host in sorted(files):
        entries = sorted(files[host], reverse=True)          # newest first
        for stamp, name in entries:
            blob = "%s%s/%s.zst.enc" % (PREFIX, host, name)
            if "%s.zst.enc" % name in remote:
                skipped += 1
                continue
            with open(os.path.join(SRC, name), "rb") as fh:
                tar = fh.read()
            try:
                az("PUT", blob, data=encrypt(tar, compress_level=3), tier="Hot")
            except urllib.error.HTTPError as e:
                log("upload failed %s: %s" % (blob, e.code))
                failed += 1
                continue
            back = az("GET", blob).read()
            if hashlib.sha256(decrypt(back)).hexdigest() != hashlib.sha256(tar).hexdigest():
                log("verify FAILED for %s — not pruning" % blob)
                failed += 1
                continue
            uploaded += 1
            verified += 1
            log("uploaded+verified %s (%d -> %d bytes)"
                % (blob, len(tar), os.path.getsize(os.path.join(SRC, name))))

        # prune Azure for this host, only after everything above succeeded for it
        host_blobs = sorted((n for n in list_blobs("%s%s/" % (PREFIX, host))
                             if n.endswith(".zst.enc")), reverse=True)
        for old in host_blobs[KEEP_AZURE:]:
            try:
                az("DELETE", old)
                log("pruned azure %s" % old)
            except urllib.error.HTTPError as e:
                log("prune failed %s: %s" % (old, e.code))

        # local retention: keep the newest KEEP_LOCAL, only those already verified/uploaded
        for _stamp, name in entries[KEEP_LOCAL:]:
            if "%s.zst.enc" % name in remote or name in [os.path.basename(x) for x in host_blobs]:
                try:
                    os.remove(os.path.join(SRC, name))
                    log("pruned local %s" % name)
                except OSError as e:
                    log("local prune failed %s: %s" % (name, e))

    log("done: uploaded=%d verified=%d already=%d failed=%d hosts=%d"
        % (uploaded, verified, skipped, failed, len(files)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
