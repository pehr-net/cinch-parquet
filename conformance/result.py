#!/usr/bin/env python3
"""Write conformance/result.json from a conformance run's report, for the registry's tally
(cinch-ports' README, "The registry"): from steps/conformance.sh, after the checks.

    python3 -I conformance/result.py REPORT_DIR OUT_FILE

Each Python check leaves its count in REPORT_DIR/counts/ (`counted`); each Cinch program ends with a
line `N of M ...`, kept in REPORT_DIR. A check that left no count is an error, so that a run cut
short never passes for a whole one. `port_commit` is the step's $PORT_COMMIT, left out when unset."""
import datetime as dt
import json
import os
import pathlib
import re
import sys

COUNTED = ('read', 'written', 'crafted-refused', 'crafted-read')
SAID = {'suite-refused': 'malformed.txt', 'alp-bits': 'bitcheck.txt'}


def counted(report, section, passed, total):
    """One check's count, for main() to gather."""
    where = pathlib.Path(report) / 'counts'
    where.mkdir(exist_ok=True)
    (where / f'{section}.json').write_text(json.dumps({'cases': total, 'failed': total - passed}) + '\n')


def main():
    report, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
    sections = {s: json.loads((report / 'counts' / f'{s}.json').read_text()) for s in COUNTED}
    for section, name in SAID.items():
        said = re.findall(r'^(\d+) of (\d+) ', (report / name).read_text(), re.MULTILINE)
        if len(said) != 1:
            sys.exit(f'{name}: {len(said)} lines that say N of M, where one is expected')
        passed, total = map(int, said[0])
        sections[section] = {'cases': total, 'failed': total - passed}
    total = sum(s['cases'] for s in sections.values())
    result = {'suite': 'parquet', 'passed': total - sum(s['failed'] for s in sections.values()), 'total': total,
              'date': dt.datetime.now(dt.UTC).strftime('%Y-%m-%d'), 'sections': sections}
    if os.environ.get('PORT_COMMIT'):
        result['port_commit'] = os.environ['PORT_COMMIT']
    out.write_text(json.dumps(result, indent=1) + '\n')
    print(f'{result["passed"]} of {total} cases pass')


if __name__ == '__main__':
    main()
