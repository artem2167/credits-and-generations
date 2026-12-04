"""Business scenario against a running API, step by step, with expected results.

    docker compose up --build -d
    python scripts/demo.py                  # default http://localhost:8000
    python scripts/demo.py http://api:8000  # from inside the compose network

Standard library only. Every run uses a new user, so it can be repeated.
Exit code 0 if every step matched, 1 otherwise.
"""
import json
import re
import sys
from urllib import error, request
from uuid import uuid4

BASE = (sys.argv[1] if len(sys.argv) > 1 else 'http://localhost:8000').rstrip('/')
failures = 0


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = request.Request(BASE + path, data=data, method=method, headers={'Content-Type': 'application/json'})
    try:
        with request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read() or b'null')
    except error.HTTPError as e:
        return e.code, json.loads(e.read() or b'null')


def check(title, got, expected):
    global failures
    ok = got == expected
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'}  {title:<58} {got}" + ('' if ok else f'  (expected {expected})'))


def step(title, method, path, body, expected_status):
    status, data = call(method, path, body)
    shown = re.sub(r'[0-9a-f]{8}-[0-9a-f-]{27}', '{id}', path.split('?')[0])
    check(f'{title} [{method} {shown}]', status, expected_status)
    return data


def balance(user):
    return call('GET', f'/balance?user_id={user}')[1]


def main():
    try:
        call('GET', '/openapi.json')
    except OSError as e:
        sys.exit(f'API is not reachable at {BASE}: {e}. Start it: docker compose up --build -d')

    user = 'demo-' + uuid4().hex[:8]
    print(f'API {BASE}, user {user}\n')

    print('1. Top-up')
    topup = {'user_id': user, 'payment_id': f'{user}-pay-1', 'amount': 20}
    step('top up 20', 'POST', '/topup', topup, 200)
    step('same payment_id again: no second credit', 'POST', '/topup', topup, 200)
    check('balance', balance(user)['balance'], 20)
    step('amount 0 is rejected', 'POST', '/topup', {**topup, 'payment_id': f'{user}-pay-0', 'amount': 0}, 422)

    print('\n2. Generations: 10 credits each')
    a = step('generation A', 'POST', '/generations', {'user_id': user}, 201)
    b = step('generation B', 'POST', '/generations', {'user_id': user}, 201)
    check('status of A', a.get('status'), 'pending')
    check('balance', balance(user)['balance'], 0)
    step('generation C: not enough credits', 'POST', '/generations', {'user_id': user}, 402)

    print('\n3. Provider results')
    done = step('A: ok=true', 'POST', f"/generations/{a['id']}/complete", {'ok': True}, 200)
    check('status of A', done.get('status'), 'done')
    failed = step('B: ok=false -> refund', 'POST', f"/generations/{b['id']}/complete", {'ok': False}, 200)
    check('status of B', failed.get('status'), 'failed')
    check('balance after refund', balance(user)['balance'], 10)
    step('B: ok=false again changes nothing', 'POST', f"/generations/{b['id']}/complete", {'ok': False}, 200)
    check('balance (no second refund)', balance(user)['balance'], 10)
    step('B: ok=true after failed -> conflict', 'POST', f"/generations/{b['id']}/complete", {'ok': True}, 409)
    step('unknown generation', 'POST', f'/generations/{uuid4()}/complete', {'ok': True}, 404)
    step('id that is not a UUID', 'POST', '/generations/123/complete', {'ok': True}, 404)

    print('\n4. Balance and history')
    final = balance(user)
    check('final balance', final['balance'], 10)
    check('history (kind, amount)', [(o['kind'], o['amount']) for o in final['operations']],
          [('topup', 20), ('debit', -10), ('debit', -10), ('refund', 10)])

    print(f'\n{"ALL STEPS PASSED" if not failures else f"{failures} STEP(S) FAILED"}')
    sys.exit(1 if failures else 0)


if __name__ == '__main__':
    main()
