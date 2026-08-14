#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Prints the most recent trace as a tree, so the point of the tracing overlay can be
# seen without opening a browser.
#
#   ./test/show-trace.sh                 # the newest trace
#   ./test/show-trace.sh --longest       # the one with the most spans, usually a retry
#   SERVICE=accounting ./test/show-trace.sh
#
# Needs compose.tracing.yaml to be up.

set -eu

SERVICE=${SERVICE:-producer}
JAEGER=${JAEGER:-http://localhost:16686}
PICK=newest
[ "${1:-}" = "--longest" ] && PICK=longest

curl -fsS "$JAEGER/api/traces?service=$SERVICE&limit=20&lookback=1h" 2>/dev/null | python3 -c "
import json, sys

traces = json.load(sys.stdin).get('data', [])
if not traces:
    print('no traces yet; place an order first')
    raise SystemExit

pick = '$PICK'
trace = max(traces, key=lambda t: len(t['spans'])) if pick == 'longest' \
    else max(traces, key=lambda t: min(s['startTime'] for s in t['spans']))

names = {k: v['serviceName'] for k, v in trace['processes'].items()}
spans = {s['spanID']: s for s in trace['spans']}
start = min(s['startTime'] for s in trace['spans'])

children = {}
roots = []
for span in trace['spans']:
    parents = [r['spanID'] for r in span.get('references', []) if r['refType'] == 'CHILD_OF']
    if parents and parents[0] in spans:
        children.setdefault(parents[0], []).append(span)
    else:
        roots.append(span)

def show(span, depth=0):
    at = (span['startTime'] - start) / 1000.0
    took = span['duration'] / 1000.0
    # The offset is what makes the retry ladder legible: the gap before a redelivery
    # is the TTL of the retry queue, and it is time nothing was happening.
    print(f\"  {'  ' * depth}{names[span['processID']]:<12} {span['operationName']:<34} +{at:8.0f}ms  {took:7.1f}ms\")
    for child in sorted(children.get(span['spanID'], []), key=lambda s: s['startTime']):
        show(child, depth + 1)

print(f\"trace {trace['traceID']}  {len(trace['spans'])} spans\")
print(f\"  {'service':<12} {'span':<34} {'at':>9}  {'took':>9}\")
for root in sorted(roots, key=lambda s: s['startTime']):
    show(root)
"
