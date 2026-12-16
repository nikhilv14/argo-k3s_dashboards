#!/usr/bin/env python3
"""Offsite copy of the Proxmox *configuration* (not disk data): cluster options, storages,
backup jobs, users/ACLs, per-node network/DNS/time, and every guest's config — everything
needed to rebuild the guests onto a fresh host.

Migrated from the Hermes job that ran on dev-env .118. Credentials now come from the sealed
secret mounted at /secrets instead of files in a home directory, and the storage key no longer
has to be read out of TrueNAS middleware first.
"""
import datetime, json, os, ssl, sys, tarfile, tempfile, urllib.error, urllib.parse, urllib.request
from azure.storage.blob import BlobServiceClient, StandardBlobTier

PVE = "https://192.168.12.130:8006/api2/json"
ACCT = "nasxeon"
CONTAINER = "nas-backup"
WH = open("/secrets/discord-webhook").read().strip()
AZKEY = open("/secrets/azure-account-key").read().strip()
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

        cc = BlobServiceClient(account_url="https://%s.blob.core.windows.net" % ACCT,
                               credential=AZKEY).get_container_client(CONTAINER)
        blob = "config/pve-config-%s.tar.gz" % stamp
        with open(tar_path, "rb") as fh:
            cc.get_blob_client(blob).upload_blob(fh, overwrite=True,
                                                 standard_blob_tier=StandardBlobTier.COLD,
                                                 max_concurrency=1)

        cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=400)
        pruned = 0
        for x in cc.list_blobs(name_starts_with="config/pve-config-"):
            if x.last_modified and x.last_modified < cutoff:
                cc.delete_blob(x.name)
                pruned += 1
        print("uploaded %s (%d bytes), %d guests, %d nodes, pruned %d"
              % (blob, size, guests, len(b["nodes"]), pruned))
        post("**PVE config archived** %s — %d guests, %d nodes, %.1f KiB, pruned %d old"
             % (blob, guests, len(b["nodes"]), size / 1024, pruned))
    return 0


if __name__ == "__main__":
    sys.exit(main())
