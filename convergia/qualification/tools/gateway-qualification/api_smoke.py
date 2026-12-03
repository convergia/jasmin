"""HTTP API smoke inside the private Docker lab. No live targets. Fork-only addition.

Sends through Jasmin's HTTP API (/send on 127.0.0.1:1401) in the request shapes a
platform client uses: a form POST with hex content and a POST delivery receipt
callback, and a JSON POST carrying SAR TLVs for each part of a long message. A
local receiver plays the receipt endpoint and answers ACK/Jasmin. The private
SMSC fixture from case.py accepts the MT and returns DELIVRD receipts.
"""
import collections
import http.server
import importlib.util
import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

spec = importlib.util.spec_from_file_location('case', '/suite/qualification/case.py')
case = importlib.util.module_from_spec(spec)
spec.loader.exec_module(case)

RECEIPT_PORT = 14701
SUCCESS = re.compile(r'Success "([a-fA-F0-9-]{32,36})"\s*')
CHECKS = ('single-gsm', 'single-ucs2', 'multipart-sar-json', 'wrong-password-refused')


class Receipts(http.server.BaseHTTPRequestHandler):
    calls = []
    lock = threading.Lock()

    def log_message(self, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get('Content-Length', '0'))
        form = urllib.parse.parse_qs(self.rfile.read(length).decode('ascii'), max_num_fields=32)
        with self.lock:
            self.calls.append({'path': self.path, 'type': self.headers.get('Content-Type', ''),
                               'form': {k: v[0] for k, v in form.items()}})
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'ACK/Jasmin')


def receipts_for(job):
    with Receipts.lock:
        return [c for c in Receipts.calls if c['path'].split('/')[2:3] == [job]]


def post(body, content_type):
    request = urllib.request.Request('http://127.0.0.1:1401/send', data=body,
                                     headers={'Content-Type': content_type}, method='POST')
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, response.read(512).decode('ascii')
    except urllib.error.HTTPError as error:
        return error.code, error.read(512).decode('ascii', 'replace')


def base_form(lab, job, coding, data):
    return {'username': 'qualification', 'password': lab.env['SMPP_PASSWORD'],
            'from': '15559990001', 'to': '15551230100', 'coding': str(coding), 'hex-content': data.hex(),
            'dlr': 'yes', 'dlr-level': '3', 'dlr-method': 'POST',
            'dlr-url': 'http://127.0.0.1:%d/dlr/%s/sig-%s' % (RECEIPT_PORT, job, job)}


def accepted(status, answer):
    match = SUCCESS.fullmatch(answer)
    assert status == 200 and match, 'Send not acknowledged: HTTP %s' % status
    return match[1]


def check_receipts(jobs_to_ids):
    """Level 1 (gateway ack) and level 2 DELIVRD for each job, form-encoded, IDs matching."""
    for job, msgid in jobs_to_ids.items():
        calls = case.wait(lambda: [c for c in receipts_for(job) if c['form'].get('level') == '2'] and receipts_for(job),
                          'final receipt for ' + job)
        levels = collections.Counter(c['form'].get('level') for c in calls)
        assert levels['1'] >= 1 and levels['2'] == 1, 'Receipt levels incorrect for ' + job
        for c in calls:
            assert c['type'].startswith('application/x-www-form-urlencoded'), 'Receipt not form-encoded'
            assert c['form'].get('id') == msgid, 'Receipt ID does not match send ID'
        final = [c for c in calls if c['form'].get('level') == '2'][0]['form']
        assert final.get('message_status') == 'DELIVRD', 'Final receipt status not DELIVRD'


def run(lab, name):
    start = len(lab.events('mt'))
    if name in ('single-gsm', 'single-ucs2'):
        coding = 0 if name == 'single-gsm' else 8
        data = b'API smoke GSM 0123' if coding == 0 else 'API smoke é漢'.encode('utf-16-be')
        job = name
        msgid = accepted(*post(urllib.parse.urlencode(base_form(lab, job, coding, data)).encode('ascii'),
                               'application/x-www-form-urlencoded'))
        case.wait(lambda: len(lab.events('mt')) > start, 'MT reaches SMSC')
        mt = lab.events('mt')[start:]
        assert len(mt) == 1 and mt[0]['hex'] == data.hex() and mt[0]['coding'] == coding, 'MT content or coding changed'
        case.wait(lambda: receipts_for(job), 'level 1 receipt')
        time.sleep(.5)
        lab.rpc('receipts')
        check_receipts({job: msgid})
        lab.evidence[name] = {'parts': 1, 'coding': coding, 'receipt_calls': len(receipts_for(job))}
    elif name == 'multipart-sar-json':
        parts = [b'API smoke part one ', b'API smoke part two ', b'API smoke part three']
        ref, ids = 0x2b1d, {}
        for index, data in enumerate(parts, 1):
            job = 'sar-%d' % index
            form = base_form(lab, job, 0, data)
            form['custom_tlvs'] = [[0x020c, 2, 'Int2', ref], [0x020e, 1, 'Int1', len(parts)], [0x020f, 1, 'Int1', index]]
            ids[job] = accepted(*post(json.dumps(form).encode(), 'application/json'))
        case.wait(lambda: len(lab.events('mt')) >= start + len(parts), 'all parts reach SMSC')
        time.sleep(1)
        mt = lab.events('mt')[start:]
        assert len(mt) == len(parts), 'Part count changed'
        for event, (index, data) in zip(sorted(mt, key=lambda e: e['sar_seq'] or 0), enumerate(parts, 1)):
            assert event['hex'] == data.hex(), 'Part content changed'
            assert (event['sar_ref'], event['sar_total'], event['sar_seq']) == (ref, len(parts), index), 'SAR TLVs changed'
        case.wait(lambda: all(receipts_for(j) for j in ids), 'level 1 receipts for all parts')
        time.sleep(.5)
        lab.rpc('receipts')
        check_receipts(ids)
        lab.evidence[name] = {'parts': len(parts), 'sar_tlvs_exact': True}
    elif name == 'wrong-password-refused':
        form = base_form(lab, 'refused', 0, b'must not send')
        form['password'] = 'wrong-' + lab.env['SMPP_PASSWORD']
        status, answer = post(urllib.parse.urlencode(form).encode('ascii'), 'application/x-www-form-urlencoded')
        assert status != 200 and not answer.startswith('Success'), 'Wrong password was accepted'
        time.sleep(1)
        assert len(lab.events('mt')) == start, 'Refused send reached the SMSC'
        lab.evidence[name] = {'http_status': status}


def main():
    server = http.server.ThreadingHTTPServer(('127.0.0.1', RECEIPT_PORT), Receipts)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    results, lab = [], None
    try:
        case.amqp_connection().close()  # broker health can pass before AMQP accepts connections
        lab = case.Lab('api-smoke')
        for name in CHECKS:
            started = time.monotonic()
            try:
                run(lab, name)
                results.append({'check': name, 'status': 'PASS'})
            except AssertionError as error:
                results.append({'check': name, 'status': 'FAIL', 'reason': str(error)})
            results[-1]['seconds'] = round(time.monotonic() - started, 2)
        with open('/tmp/qualification-gateway.log', 'rb') as log:
            text = log.read().decode('utf-8', 'replace')
        lines = text.splitlines()
        exceptions = []
        for i, line in enumerate(lines):
            if 'Traceback' in line:
                # The exception line is the first line after the indented stack.
                tail = next((l for l in lines[i + 1:i + 80] if l and not l.startswith((' ', '\t'))
                             and 'File "' not in l), '')
                exceptions.append(tail.strip()[-160:].encode('ascii', 'replace').decode())
        lab.evidence['gateway_log'] = {'tracebacks': text.count('Traceback'), 'exceptions': exceptions,
                                       'deprecation_warnings': text.count('DeprecationWarning')}
    except Exception as error:
        results.append({'check': 'setup', 'status': 'BLOCKED', 'reason': type(error).__name__ + ': ' + str(error)})
    finally:
        evidence = lab.evidence if lab else {}
        if lab:
            lab.close()
        server.shutdown()
    print(json.dumps({'result': {'results': results, 'evidence': evidence}}), flush=True)


if __name__ == '__main__':
    main()
