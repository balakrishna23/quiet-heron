import re, pathlib

html_path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/logs/dashboard_latest.html'
with open(html_path) as f:
    html = f.read()

# Find signal feed tbody and extract all rows
idx = html.find('sig-feed-tbody')
section = html[idx:idx+6000]

rows = re.findall(r'<tr>(.*?)</tr>', section, re.DOTALL)
print(f'Total rows: {len(rows)}')
for i, row in enumerate(rows):
    cells = re.findall(r'<td[^>]*>(.*?)</td>', row, re.DOTALL)
    clean = [re.sub(r'<[^>]+>', '', c).strip() for c in cells]
    if clean:
        print(f'  [{i}] ' + ' | '.join(clean[:6]))
