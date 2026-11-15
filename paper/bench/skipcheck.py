import json, sys
# A configuration whose first run took more than 150 s is run twice, not three times.
runs, cfg, rep = sys.argv[1], sys.argv[2], int(sys.argv[3])
for l in open(runs):
    d = json.loads(l)
    if d['id'] == cfg + '_1':
        t = d['time'].split()
        if rep >= 3 and len(t) > 1 and float(t[1]) > 150:
            print('skip'); sys.exit()
print('run')
