import re
with open('/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/logs/dashboard_latest.html') as f:
    html = f.read()
idx = html.find('LIVE SIGNAL FEED')
chunk = html[idx:idx+4000]
text = re.sub(r'<[^>]+>', ' ', chunk)
text = re.sub(r'  +', ' ', text).strip()
print(text[:1200])
