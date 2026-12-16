import json, sys, os, datetime, urllib.request, urllib.error
import msal

SP = '/secrets/azure-sp.json'
if not os.path.exists(SP):
    print('MISSING', SP); sys.exit(1)
c = json.load(open(SP))
app = msal.ConfidentialClientApplication(c['appId'], authority='https://login.microsoftonline.com/'+c['tenant'],
        client_credential=c['password'])
tok = app.acquire_token_for_client(scopes=['https://management.azure.com/.default'])
if 'access_token' not in tok:
    print('TOKEN ERR', json.dumps({k:v for k,v in tok.items() if k!='access_token'})[:500]); sys.exit(1)
H = {'Authorization':'Bearer '+tok['access_token'], 'Content-Type':'application/json'}

def arm(url, body=None, method=None):
    d = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=d, headers=H, method=method)
    return json.load(urllib.request.urlopen(r, timeout=120))

subs = arm('https://management.azure.com/subscriptions?api-version=2022-12-01').get('value', [])
print('SUBSCRIPTIONS:', [(s['subscriptionId'], s['displayName']) for s in subs])

today = datetime.date.today()
def window(months_back):
    # full calendar month
    y, m = today.year, today.month
    m -= months_back
    while m <= 0: m += 12; y -= 1
    start = datetime.date(y, m, 1)
    end = (datetime.date(y + (m==12), (m%12)+1, 1)) - datetime.timedelta(days=1)
    return start.isoformat(), end.isoformat()

def query(sub, frm, to, group_by=None, granularity='None'):
    ds = {'granularity': granularity, 'aggregation': {'totalCost': {'name':'Cost','function':'Sum'}}}
    if group_by:
        ds['grouping'] = [{'type':'Dimension','name':g} for g in group_by]
    body = {'type':'ActualCost','timeframe':'Custom','timePeriod':{'from':frm+'T00:00:00Z','to':to+'T23:59:59Z'},'dataset':ds}
    url = 'https://management.azure.com/subscriptions/%s/providers/Microsoft.CostManagement/query?api-version=2023-11-01' % sub
    rows=[]
    # Cost Management paging re-posts the same body with the $skiptoken nextLink
    while url:
        r = arm(url, body)
        props = r.get('properties', {})
        cols = [c['name'] for c in props.get('columns', [])]
        for row in props.get('rows', []):
            rows.append(dict(zip(cols, row)))
        url = props.get('nextLink')
    return rows

if __name__ == '__main__':
    if not subs: sys.exit(0)
    sub = subs[0]['subscriptionId']
    print('\n=== MONTHLY TOTAL (last 4 months)')
    for mb in range(0,4):
        f,t = window(mb)
        rows = query(sub, f, t)
        cost = sum(r.get('Cost', 0) or 0 for r in rows)
        print('%s .. %s  %.2f %s' % (f, t, cost, rows[0].get('Currency','') if rows else ''))
