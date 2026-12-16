#!/usr/bin/env python3
"""Monthly Azure cost review for the nas-backup account + TrueNAS cloud-sync health.
Prints a Discord-ready report to stdout, and with --post also sends it to #general."""
import json, sys, os, time, ssl, urllib.error, urllib.request, datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from azure_costs import arm, subs

SUB = subs[0]['subscriptionId'] if subs else None
INR = '\u20b9'
WEBHOOK = '/secrets/discord-webhook'

def month_bounds(back):
    t = datetime.date.today().replace(day=1)
    for _ in range(back):
        t = (t - datetime.timedelta(days=1)).replace(day=1)
    nxt = (t.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
    return t.isoformat(), (nxt - datetime.timedelta(days=1)).isoformat()

def q(f, t, groupby=None, tries=6):
    ds = {'granularity': 'None',
          'aggregation': {'totalCost': {'name': 'Cost', 'function': 'Sum'},
                          'totalQty': {'name': 'UsageQuantity', 'function': 'Sum'}}}
    if groupby:
        ds['grouping'] = [{'type': 'Dimension', 'name': groupby}]
    body = {'type': 'ActualCost', 'timeframe': 'Custom',
            'timePeriod': {'from': f + 'T00:00:00Z', 'to': t + 'T23:59:59Z'}, 'dataset': ds}
    url = 'https://management.azure.com/subscriptions/%s/providers/Microsoft.CostManagement/query?api-version=2023-11-01' % SUB
    for a in range(tries):
        try:
            rows = []; u = url
            while u:
                r = arm(u, body); p = r['properties']
                cols = [c['name'] for c in p['columns']]
                rows += [dict(zip(cols, row)) for row in p.get('rows', [])]
                u = p.get('nextLink')
            return rows
        except urllib.error.HTTPError as e:
            if e.code in (429, 503):
                time.sleep(15 * (a + 1)); continue
            raise
    return []

def trueNAS_health():
    key = open('/secrets/truenas-api-key').read().strip()
    ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
    r = urllib.request.Request('https://192.168.12.50/api/v2.0/cloudsync',
        headers={'Authorization': 'Bearer ' + key})
    tasks = json.load(urllib.request.urlopen(r, timeout=60, context=ctx))
    out = []
    for t in tasks:
        j = t.get('job') or {}
        out.append({'id': t.get('id'), 'desc': (t.get('description') or '')[:46],
                    'enabled': t.get('enabled'),
                    'state': j.get('state') or ('never-run' if not j else '?'),
                    'error': (j.get('error') or '')[:120].replace('\n', ' ')})
    return out

def archive_health():
    """ZFS cold archive state: newest manifest per dataset + blob counts by tier."""
    try:
        from azure.storage.blob import BlobServiceClient
        key = open('/secrets/truenas-api-key').read().strip()
        ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
        d = json.load(urllib.request.urlopen(urllib.request.Request(
            'https://192.168.12.50/api/v2.0/cloudsync/id/2',
            headers={'Authorization': 'Bearer ' + key}), timeout=30, context=ctx))
        p = d['credentials']['provider']
        svc = BlobServiceClient(account_url='https://%s.blob.core.windows.net' % p['account'], credential=p['key'])
        cc = svc.get_container_client(d['attributes']['bucket'])
        per = {}
        for b in cc.list_blobs(name_starts_with='zfs/'):
            parts = b.name.split('/')
            if len(parts) < 2: continue
            ds = parts[1]
            e = per.setdefault(ds, {'n': 0, 'bytes': 0, 'arch': 0, 'newest': ''})
            e['n'] += 1; e['bytes'] += b.size
            if str(getattr(b, 'blob_tier', '') or '').lower().startswith('archive'): e['arch'] += 1
            if parts[-1].startswith('manifest-'): e['newest'] = parts[-1]
        out = []
        for ds, e in sorted(per.items()):
            out.append('%s: %d blobs %.1f GiB, %d archived, latest %s' % (
                ds, e['n'], e['bytes'] / 2**30, e['arch'],
                (e['newest'].replace('manifest-', '').replace('.json', '') or 'none')))
        return out
    except Exception as ex:
        return ['archive check failed: %s' % ex]

def build():
    cf, ct = month_bounds(1)
    pf, pt = month_bounds(2)
    cur = q(cf, ct, 'Meter')
    prev = {r.get('Meter'): (r.get('Cost') or 0) for r in q(pf, pt, 'Meter')}
    tot = sum((r.get('Cost') or 0) for r in cur)
    ptot = sum(prev.values())
    cur = sorted(cur, key=lambda r: -(r.get('Cost') or 0))

    lines = []
    pct = ('+%.0f%%' % (100 * (tot - ptot) / ptot)) if ptot else 'n/a'
    lines.append('**Azure monthly review — %s**' % cf[:7])
    lines.append('Total %s%.2f (%s vs %s%.2f in %s)' % (INR, tot, pct, INR, ptot, pf[:7]))

    if cur:
        top = cur[0]; name = (top.get('Meter') or '')[:60]
        share = 100 * (top.get('Cost') or 0) / tot if tot else 0
        qty = top.get('UsageQuantity')
        lines.append('Top meter: %s — %s%.2f (%.0f%%), qty %s' % (
            name, INR, top.get('Cost') or 0, share,
            ('%.0f x10k ops' % qty) if isinstance(qty, (int, float)) else 'n/a'))

    movers = []
    for r in cur[:8]:
        m = r.get('Meter'); c = r.get('Cost') or 0; p = prev.get(m, 0)
        if abs(c - p) > 0.15 * tot or (p and abs(c - p) / p > 0.3 and abs(c - p) > 20):
            movers.append((m, c, p))
    if movers:
        lines.append('**What moved:**')
    for m, c, p in sorted(movers, key=lambda x: -abs(x[1] - x[2]))[:4]:
        d = c - p
        lines.append('  • %s: %s%.2f (%s%s%.2f)' % ((m or '')[:52], INR, c,
                     '+' if d >= 0 else '-', INR, abs(d)))

    store = sum((r.get('Cost') or 0) for r in cur if 'Data Stored' in (r.get('Meter') or ''))
    lines.append('Storage %s%.2f (%.0f%%) / transactions %s%.2f' % (
        INR, store, 100 * store / tot if tot else 0, INR, tot - store))

    if tot and store / tot < 0.15:
        lines.append('Pattern: transaction-bound, not capacity-bound — object count drives this bill. '
                     'Check the Loki path stays excluded and no high-file-count path was added.')

    tasks = trueNAS_health()
    bad = [t for t in tasks if t['enabled'] and t['state'] not in ('SUCCESS', 'RUNNING', 'never-run')]
    lines.append('**Cloud sync:** ' + ('; '.join(
        '%s=%s%s' % (t['desc'], t['state'], '' if t['enabled'] else ' (disabled)') for t in tasks)
        or 'none — TrueNAS cloudsync retired, backup jobs run in the cluster (namespace backup)'))
    if bad:
        lines.append('ACTION NEEDED: failed sync task(s) — ' +
                     '; '.join('%s: %s' % (t['desc'], t['error']) for t in bad))

    # the zfs/ cold archive was retired with the TrueNAS cloudsync job; the new chains
    # (immich-photos, docs, immich-db, ha-backups) are age-checked by the backup-audit CronJob
    return '\n'.join(lines), tot, ptot, bad

def post(text):
    url = open(WEBHOOK).read().strip()
    if len(text) > 1900:
        text = text[:1897] + '...'
    body = json.dumps({'content': text, 'allowed_mentions': {'parse': []}}).encode()
    req = urllib.request.Request(url, data=body,
        headers={'Content-Type': 'application/json', 'User-Agent': 'HermesCostReview/1.0'})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status

def main():
    text, tot, ptot, bad = build()
    print(text)
    if '--post' in sys.argv:
        try:
            print('\n[posted to #general: HTTP %s]' % post(text))
        except Exception as e:
            print('\n[POST FAILED: %s]' % e)

if __name__ == '__main__':
    main()
