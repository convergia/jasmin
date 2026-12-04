"""HTTP API smoke in a new private Docker project. Fork-only addition. No live targets.

Builds the lab on convergia-jasmin-candidate:local, as qualify-gateway.py does, and
runs tools/gateway-qualification/api_smoke.py inside it. Same isolation checks:
local Docker engine only, internal network, no ports, volumes or host access.
Exit 0: all checks pass; 1: a check failed; 2: infrastructure blocked.
"""
import argparse
import datetime
import importlib.util
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('qualify_gateway', HERE / 'qualify-gateway.py')
qualify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qualify)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=qualify.ROOT / 'archive/api-smoke/latest.json')
    args = parser.parse_args()
    try:
        args.output = qualify.validate_output(args.output)
    except ValueError as error:
        parser.error(str(error))
    lab = qualify.DockerLab()
    report = {'started_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'project': lab.project, 'results': [], 'cleanup': 'pending'}
    started, code = False, 2
    try:
        lab.preflight()
        qualify.validate_stack(json.loads(lab.run('config', '--format', 'json').stdout))
        started = True
        print('Building and starting private API smoke stack ' + lab.project, flush=True)
        lab.run('up', '--build', '-d', '--wait', '--wait-timeout', '120', timeout=900, capture=False)
        report['build'] = json.loads(lab.run('exec', '-T', 'lab', 'cat', '/suite/build.json').stdout)
        out = lab.run('exec', '-T', 'lab', 'python', '-u', '/suite/qualification/api_smoke.py', timeout=300).stdout
        result = json.loads([line for line in out.splitlines() if line.startswith('{"result"')][-1])['result']
        report['results'], report['evidence'] = result['results'], result['evidence']
        for item in report['results']:
            print(item['status'] + ' ' + item['check'] + ': ' + item.get('reason', 'assertions satisfied'), flush=True)
        code = qualify.exit_status([{'status': r['status']} for r in report['results']])
        if len(report['results']) != 4:
            code = 2
    except (OSError, ValueError, IndexError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        report['infrastructure_error'] = type(error).__name__
        print('BLOCKED: isolated API smoke setup or run failed (' + type(error).__name__ + ')', flush=True)
    finally:
        if started:
            try:
                lab.run('down', '--volumes', '--remove-orphans')
                report['cleanup'] = 'PASS'
            except (OSError, subprocess.SubprocessError):
                report['cleanup'] = 'BLOCKED'
                code = 2
        else:
            report['cleanup'] = 'not started'
        report['exit_code'] = code
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + '\n', encoding='ascii')
        print('Report: ' + str(args.output), flush=True)
    return code


if __name__ == '__main__':
    sys.exit(main())
