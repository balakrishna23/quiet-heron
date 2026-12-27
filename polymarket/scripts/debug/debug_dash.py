path = '/Users/harshaamanaganti/Documents/Claude/Projects/MoneyMachine/agents/dashboard.py'
with open(path, 'r') as f:
    lines = f.readlines()
# Show lines 889-922 with repr
for i, line in enumerate(lines[888:922], start=889):
    print(f'{i}: {repr(line)}')
