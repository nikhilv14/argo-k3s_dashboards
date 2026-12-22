#!/usr/bin/env python3
"""Backup-chain audit — runs in k8s (CronJob backup-audit), replaces the .118 Hermes job.

Checks every chain end to end and posts to #general only when something needs attention
(or always with --post-all). Credentials come from files mounted from a SealedSecret:

  /root/azure-account-key   nasxeon storage key
  /root/truenas-api-key     TrueNAS API key
  /root/pve-token           PVE token file ("token ID: ..." / "secret: ...")
  /root/discord-webhook     #general webhook
"""
import datetime, json, os, ssl, sys, urllib.error, urllib.parse, urllib.request

AZ_ACCT = "nasxeon"
WH = open("/secrets/discord-webhook").read().strip()
AZKEY = open("/secrets/azure-account-key").read().strip()
TKEY = open("/secrets/truenas-api-key").read().strip()
TN = "https://192.168.12.50/api/v2.0"
PVE = "https://192.168.12.130:8006/api2/json"
CTX = ssl.create_default_context(); CTX.check_hostname = False; CTX.verify_mode = ssl.CERT_NONE
NOW = datetime.datetime.now(datetime.timezone.utc)
results = []


def chk(name, ok, detail, warn=False):
    results.append(("WARN" if (warn and not ok) else ("PASS" if ok else "FAIL"), name, detail))


def tn(ep, method="GET", payload=None):
    d = json.dumps(payload).encode() if payload is not None else None
    r = urllib.request.Request(TN + ep, data=d, method=method,
                               headers={"Authorization": "Bearer " + TKEY,
                                        "Content-Type": "application/json"})
    try:
        return json.load(urllib.request.urlopen(r, timeout=90, context=CTX))
    except urllib.error.HTTPError as e:
        return {"__http__": e.code}
    except Exception as e:
        return {"__error__": str(e)[:120]}


def pve(ep):
    txt = open("/secrets/pve-token").read()
    tid = [l.split(":", 1)[1].strip() for l in txt.splitlines() if l.startswith("token ID")][0]
    sec = [l.split(":", 1)[1].strip() for l in txt.splitlines() if l.startswith("secret")][0]
    r = urllib.request.Request(PVE + ep, headers={"Authorization": "PVEAPIToken=%s=%s" % (tid, sec)})
    try:
        return json.load(urllib.request.urlopen(r, timeout=60, context=CTX)).get("data")
    except Exception as e:
        return {"__error__": str(e)[:120]}


def az_list(container, prefix=""):
    """(name, size, last_modified) for every blob under prefix, using the account key."""
    import base64, email.utils, hashlib, hmac, xml.etree.ElementTree as ET
    key = base64.b64decode(AZKEY)
    out, marker = [], ""
    while True:
        q = "restype=container&comp=list&maxresults=5000"
        if prefix:
            q += "&prefix=" + urllib.parse.quote(prefix)
        if marker:
            q += "&marker=" + urllib.parse.quote(marker)
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
        canon_h = "x-ms-date:%s\nx-ms-version:2021-12-02\n" % now
        canon_r = "/%s/%s" % (AZ_ACCT, container)
        for kv in sorted(q.split("&")):
            k, v = (kv.split("=", 1) + [""])[:2]
            canon_r += "\n%s:%s" % (k, urllib.parse.unquote(v))
        sts = "GET\n\n\n\n\n\n\n\n\n\n\n\n" + canon_h + canon_r
        sig = base64.b64encode(hmac.new(key, sts.encode(), hashlib.sha256).digest()).decode()
        url = "https://%s.blob.core.windows.net/%s?%s" % (AZ_ACCT, container, q)
        req = urllib.request.Request(url, headers={"x-ms-date": now, "x-ms-version": "2021-12-02",
                                                   "Authorization": "SharedKey %s:%s" % (AZ_ACCT, sig)})
        try:
            root = ET.fromstring(urllib.request.urlopen(req, timeout=90).read())
        except Exception as e:
            raise RuntimeError("blob list failed for %s: %s" % (container, str(e)[:120]))
        for bl in root.iter("Blob"):
            n = bl.findtext("Name"); s = bl.findtext("Properties/Content-Length")
            lm = bl.findtext("Properties/Last-Modified")
            if n:
                out.append((n, int(s or 0),
                            email.utils.parsedate_to_datetime(lm) if lm else None))
        m = root.findtext("NextMarker")
        if not m:
            break
        marker = m
    return out


def age_h(ts):
    if not ts:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=datetime.timezone.utc)
    return (NOW - ts).total_seconds() / 3600


def newest(blobs):
    return max((b[2] for b in blobs if b[2]), default=None)


def main():
    # --- TrueNAS side
    pools = tn("/pool")
    free_gb = 0
    if isinstance(pools, list):
        for p in pools:
            if p.get("name") == "Generic_1TB":
                free_gb = (p.get("free") or 0) / 2**30
    chk("pool headroom", free_gb > 800, "%.0f GiB free" % free_gb)

    tasks = tn("/pool/snapshottask")
    have = {}
    if isinstance(tasks, list):
        for t in tasks:
            if t.get("enabled"):
                have.setdefault(t.get("dataset"), set()).add(t.get("lifetime_unit"))
    for ds in ("flash/k8s_iscsi", "flash/vms", "flash/images"):
        chk("snapshot policy %s" % ds, ds in have, "units: %s" % (",".join(sorted(have.get(ds, []))) or "none"))

    reps = tn("/replication")
    if isinstance(reps, list):
        chk("replication tasks", len(reps) >= 3, "%d task(s)" % len(reps))

    # --- PVE vzdumps
    jobs = pve("/cluster/backup")
    chk("pve backup jobs", isinstance(jobs, list) and len(jobs) >= 3,
        "%s job(s)" % (len(jobs) if isinstance(jobs, list) else "?"))

    # --- Azure chains
    try:
        etcd = az_list("nas-backup", "etcd/")
        h = age_h(newest(etcd))
        chk("etcd archive", h is not None and h < 30,
            "newest %s" % ("none" if h is None else "%.1fh old (%d blobs)" % (h, len(etcd))), warn=False)

        cfg = az_list("nas-backup", "config/")
        h = age_h(newest(cfg))
        chk("pve config bundle", h is not None and h < 45 * 24,
            "newest %s" % ("none" if h is None else "%.1f days old" % (h / 24)), warn=True)

        # Delta syncs only upload on change, so "newest blob" is the wrong liveness signal: a
        # quiet directory would read as a failure. The manifest is rewritten at the end of every
        # successful run, so its mtime is the "the job ran" proof; blob age stays as content info.
        import time as _t

        def sync_age(label):
            pth = "/staging/manifests/.manifest-%s.json" % label
            return (_t.time() - os.path.getmtime(pth)) / 3600 if os.path.exists(pth) else None

        photos = az_list("nas-backup", "immich-photos/")
        h = age_h(newest(photos))
        sa = sync_age("photos")
        chk("immich photos", sa is not None and sa < 26,
            "last sync %s, newest blob %s" % ("never" if sa is None else "%.1fh ago" % sa,
                                              "none" if h is None else "%.1fh old (%.1f GiB)"
                                              % (h, sum(b[1] for b in photos) / 2**30)))

        docs = az_list("nas-backup", "docs/")
        h = age_h(newest(docs))
        sa = sync_age("docs")
        chk("docs", sa is not None and sa < 26,
            "last sync %s, newest blob %s" % ("never" if sa is None else "%.1fh ago" % sa,
                                              "none" if h is None else "%.1fh old (%.1f GiB)"
                                              % (h, sum(b[1] for b in docs) / 2**30)))

        db = az_list("nas-backup", "immich-db/")
        h = age_h(newest(db))
        chk("immich db", h is not None and h < 26,
            "newest %s (%d cop%s)" % ("none" if h is None else "%.1fh old" % h, len(db),
                                      "y" if len(db) == 1 else "ies"))

        tcfg = az_list("nas-backup", "configs/truenas/")
        h = age_h(newest(tcfg))
        chk("truenas config", h is not None and h < 10 * 24,
            "newest %s (%d blob%s)" % ("none" if h is None else "%.1f days old" % (h / 24), len(tcfg),
                                       "" if len(tcfg) == 1 else "s"))
        chk("truenas config retention", len(tcfg) <= 2,
            "%d blob(s), policy keeps 2" % len(tcfg), warn=True)

        owaz = az_list("nas-backup", "configs/openwrt/")
        hosts_az = {}
        for name, _size, lm in owaz:
            rest = name[len("configs/openwrt/"):]
            h = rest.split("/")[0] if "/" in rest else "(flat)"
            if lm and (h not in hosts_az or lm > hosts_az[h]):
                hosts_az[h] = lm
        if hosts_az:
            ages = sorted((h, age_h(lm)) for h, lm in hosts_az.items())
            chk("openwrt azure", len(ages) >= 4 and all(a is not None and a < 26 for _h, a in ages),
                "%d host(s): %s" % (len(ages), ", ".join("%s %.1fh" % (h, a or 0) for h, a in ages)),
                warn=len(ages) < 4)
        else:
            chk("openwrt azure", False, "no encrypted router configs uploaded yet", warn=True)

        ha = az_list("ha-backups")
        h = age_h(newest(ha))
        chk("home assistant", h is not None and h < 36,
            "newest %s (%d blob%s)" % ("none" if h is None else "%.1fh old" % h, len(ha),
                                       "" if len(ha) == 1 else "s"))
        chk("ha retention", len(ha) <= 2, "%d blob(s), policy keeps 2" % len(ha), warn=True)

        # --- db backups: pg-shared per-database dumps + sqlite app snapshots
        dball = az_list("nas-backup", "db/")
        srcs = {}
        for name, _sz, lm in dball:
            parts = name.split("/")
            if len(parts) >= 4:
                srcs.setdefault("/".join(parts[:3]), []).append((name, _sz, lm))
        expected = ["db/pg/" + d for d in ("tandoor", "hydra", "kratos", "grafana", "openwebui",
                                           "donetick", "seerr")]
        expected += ["db/sqlite/" + h for h in ("ct104", "ct111", "heimdall-lan")]
        expected += ["db/files/openwebui"]
        missing = [s for s in expected if s not in srcs]
        stale = []
        for s in expected:
            h = age_h(newest(srcs.get(s, [])))
            if h is None or h >= 26:
                stale.append("%s=%s" % (s.split("/", 2)[-1], "none" if h is None else "%.1fh" % h))
        chk("db backups", not missing and not stale,
            "missing: %s; stale: %s" % (",".join(m.split("/", 2)[-1] for m in missing) or "-",
                                        ", ".join(stale) or "-"))
        over = [s for s in expected if len(srcs.get(s, [])) > 2]
        chk("db retention", not over,
            "%d source(s) over 2 copies: %s" % (len(over), ", ".join(over) or "-"), warn=True)
        # --- monthly restore drill: state written by the restore-drill CronJob to the same PVC
        sp = "/state/restore-drill.json"
        if os.path.exists(sp):
            st = json.load(open(sp))
            last = st.get("last") or {}
            age = None
            if last.get("at"):
                age = (NOW - datetime.datetime.fromisoformat(last["at"])).total_seconds() / 86400
            chk("restore drill", bool(last.get("ok")) and age is not None and age < 40,
                "last %s, %d pass / %d fail, %s"
                % ("PASS" if last.get("ok") else "FAIL", last.get("passed", 0), last.get("failed", 0),
                   "never" if age is None else "%.1f days ago" % age))
        else:
            chk("restore drill", False, "no drill state on backup-state PVC yet")
        # duplicates should be gone
        for pre in ("k3s_pool/", "zfs/"):
            left = az_list("nas-backup", pre)
            chk("duplicate %s purged" % pre, len(left) == 0, "%d blob(s) left" % len(left), warn=True)
    except Exception as e:
        chk("azure inventory", False, str(e)[:150])

    # --- OpenWrt router configs: routers land these in the NAS staging dir every morning
    import glob, time as _t
    owdir = "/staging/configs/openwrt"
    if not os.path.isdir(owdir):
        chk("openwrt configs", False, "not configured yet — no archives in %s" % owdir, warn=True)
    else:
        ow = {}
        for path in glob.glob(os.path.join(owdir, "*-config-*.tar.gz")):
            host = os.path.basename(path).split("-config-")[0]
            mt = os.path.getmtime(path)
            if host not in ow or mt > ow[host]:
                ow[host] = mt
        ages = sorted((h, (_t.time() - mt) / 3600) for h, mt in ow.items())
        stale = [h for h, a in ages if a >= 26]
        detail = "%d host(s): %s" % (len(ages), ", ".join("%s %.1fh" % (h, a) for h, a in ages) or "none")
        if not ages:
            chk("openwrt configs", False, "no router archive landed in %s yet" % owdir, warn=True)
        elif stale:
            chk("openwrt configs", False, "stale: %s" % detail)
        else:
            chk("openwrt configs", len(ages) >= 4, detail, warn=len(ages) < 4)

    # --- report
    bad = [r for r in results if r[0] == "FAIL"]
    warn = [r for r in results if r[0] == "WARN"]
    lines = ["**Backup audit — %s**" % NOW.strftime("%d %b %Y"),
             "%d pass, %d warn, %d fail" % (len(results) - len(bad) - len(warn), len(warn), len(bad))]
    for st, name, detail in results:
        if st != "PASS" or "--post-all" in sys.argv:
            lines.append("%s %s — %s" % ({"FAIL": "❌", "WARN": "⚠️", "PASS": "✅"}[st], name, detail))
    text = "\n".join(lines)
    print(text)
    if bad or warn or "--post-all" in sys.argv:
        body = json.dumps({"content": text[:1900], "allowed_mentions": {"parse": []}}).encode()
        try:
            urllib.request.urlopen(urllib.request.Request(
                WH, data=body, headers={"Content-Type": "application/json",
                                        "User-Agent": "HermesAudit/2.0"}), timeout=30)
        except Exception as e:
            print("discord post failed:", e)


if __name__ == "__main__":
    main()
