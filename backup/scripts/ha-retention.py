#!/usr/bin/python3
"""Retention for the HA backup container (ha-backups) and facts about the chain.

HA uploads its own automatic backups straight into ha-backups (pre-encrypted by HA, since
automatic backups carry a password). This tool only prunes.

  --list              show every blob with upload time and tier
  --keep N            delete all but the N newest  (dry-run unless --apply)
  --apply             actually delete
"""
import argparse, base64, datetime, email.utils, hashlib, hmac, json, os, re, subprocess
import urllib.error, urllib.parse, urllib.request

ACCT = "nasxeon"
CONTAINER = "ha-backups"
VER = "2021-12-02"


def az_key():
    # was midclt against TrueNAS middleware; the sealed secret supplies it inside the cluster
    return base64.b64decode(open("/secrets/azure-account-key").read().strip())


KEY = az_key()


def request(verb, path, query=""):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    ch = "x-ms-date:%s\nx-ms-version:%s\n" % (now, VER)
    cr = "/%s/%s" % (ACCT, path)
    if query:
        for kv in sorted(query.split("&")):
            k, v = (kv.split("=", 1) + [""])[:2]
            cr += "\n%s:%s" % (k, urllib.parse.unquote(v))
    sts = "%s\n\n\n\n\n\n\n\n\n\n\n\n%s%s" % (verb, ch, cr)
    sig = base64.b64encode(hmac.new(KEY, sts.encode(), hashlib.sha256).digest()).decode()
    url = "https://%s.blob.core.windows.net/%s" % (ACCT, urllib.parse.quote(path, safe="/"))
    if query:
        url += "?" + query
    return urllib.request.urlopen(urllib.request.Request(
        url, headers={"x-ms-date": now, "x-ms-version": VER,
                      "Authorization": "SharedKey %s:%s" % (ACCT, sig)}, method=verb), timeout=180)


def blobs():
    out, marker = [], ""
    while True:
        q = "restype=container&comp=list&maxresults=5000"
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        import xml.etree.ElementTree as ET
        root = ET.fromstring(request("GET", CONTAINER, q).read())
        for bl in root.iter("Blob"):
            n = bl.findtext("Name")
            s = bl.findtext("Properties/Content-Length")
            lm = bl.findtext("Properties/Last-Modified")
            t = bl.findtext("Properties/AccessTier")
            if n:
                out.append({"name": n, "size": int(s or 0), "tier": t or "?",
                            "when": email.utils.parsedate_to_datetime(lm).replace(tzinfo=None) if lm else None})
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return sorted(out, key=lambda b: b["when"] or datetime.datetime.min)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--keep", type=int, default=0)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    bs = blobs()
    total = sum(b["size"] for b in bs)
    print("  %d blobs, %.2f GiB in %s" % (len(bs), total / 2**30, CONTAINER))

    if a.list or not a.keep:
        for b in bs:
            print("   %s  %8.1f MiB %-6s %s"
                  % (b["when"].strftime("%Y-%m-%d %H:%M") if b["when"] else "-",
                     b["size"] / 2**20, b["tier"], b["name"][:78]))

    if a.keep:
        keep = bs[-a.keep:] if a.keep > 0 else []
        drop = bs[:-a.keep] if a.keep > 0 else bs
        frei = sum(b["size"] for b in drop)
        print("\n  keeping %d newest:" % len(keep))
        for b in keep:
            print("   KEEP %s  %8.1f MiB  %s" % (b["when"].strftime("%Y-%m-%d %H:%M"), b["size"] / 2**20, b["name"][:70]))
        print("  deleting %d blob(s), %.2f GiB" % (len(drop), frei / 2**30))
        if not a.apply:
            print("  (dry run — pass --apply to delete)")
            return
        gone = 0
        for b in drop:
            try:
                request("DELETE", "%s/%s" % (CONTAINER, b["name"]))
                gone += 1
            except Exception as e:
                print("   FAILED %s: %s" % (b["name"][:60], str(e)[:100]))
        print("  deleted %d blob(s)" % gone)


if __name__ == "__main__":
    main()
