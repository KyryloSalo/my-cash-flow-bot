#!/usr/bin/env python
"""Named local/CI runner: python -I -B ops/asset_price_scale_acceptance.py.

Local: owned disposable PostgreSQL/Redis, Chromium.
CI: OPS_SYNTHETIC_TESTS=1, existing loopback mcf_ci PostgreSQL/Redis, Chromium.
No credentials or protected HTTP responses are read/replaced by this wrapper.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit
from uuid import uuid4

LABEL = 'miniapp.acceptance_asset_scale.AssetScaleAcceptance.test_all_asset_periods'
BASE = 'a2e7c8d438a38a707718fceaeea0433538b0b7a3'


def main():
    root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    for key in ('PYTHONPATH','PYTHONHOME'):
        env.pop(key,None)
    ci = env.get('OPS_SYNTHETIC_TESTS')=='1'
    engine = env.get('ASSET_BROWSER_ENGINE','chromium')
    if engine not in ('chromium','webkit') or (ci and engine!='chromium'):
        print('ASSET BLOCKED unsupported local/CI browser engine')
        return 2
    env['ASSET_BROWSER_ENGINE'] = engine
    scratch = Path.home()/'AppData/Local/hermes/cache/scratch' if os.name=='nt' else Path(env.get('TMPDIR','/tmp'))
    evidence = root/'artifacts/investment-asset-price-scale' if ci else scratch/('asset-price-scale-'+uuid4().hex[:12])
    evidence.mkdir(parents=True,exist_ok=False)
    env.update(ASSET_CAPTURES=str(evidence),TMPDIR=str(scratch),PYTHONDONTWRITEBYTECODE='1',
               PYTHONIOENCODING='utf-8',PYTHONUNBUFFERED='1')
    baseline = subprocess.run(['git','show',BASE+':admin_service/miniapp/static/miniapp/vydno-mobile.js'],
                              cwd=root,capture_output=True)
    if baseline.returncode:
        print('ASSET BLOCKED pinned baseline unavailable')
        return 2
    (evidence/'vydno-mobile-baseline.js').write_bytes(baseline.stdout)
    if ci:
        db,redis = urlsplit(env.get('DATABASE_URL','')),urlsplit(env.get('REDIS_URL',''))
        if db.hostname not in ('localhost','127.0.0.1') or db.path!='/mcf_ci' or redis.hostname not in ('localhost','127.0.0.1'):
            print('ASSET BLOCKED CI requires synthetic loopback mcf_ci PostgreSQL/Redis')
            return 2
        code = 'import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_path("manage.py",run_name="__main__")'
        cmd = [sys.executable,'-I','-B','-c',code,str(root/'admin_service'),'test',LABEL,'--noinput','--verbosity','2']
        cwd = root/'admin_service'
    else:
        cmd = [sys.executable,'-I','-B',str(root/'ops/investments_postgres_acceptance.py'),'--labels',LABEL]
        cwd = root
    result = subprocess.run(cmd,cwd=cwd,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                            text=True,encoding='utf-8',errors='replace')
    lines = ['ASSET '+line.split('ASSET ',1)[1] for line in result.stdout.splitlines() if 'ASSET ' in line]
    for line in lines:
        print(line,flush=True)
    cleanup = True
    if not ci:
        ids = re.findall(r'(?m)^([0-9a-f]{64})\s*$',result.stdout)
        cleanup = len(ids)==1
        for identifier in ids:
            check = subprocess.run(['docker','inspect',identifier],capture_output=True,text=True)
            cleanup = cleanup and check.returncode!=0 and any(t in check.stderr.lower() for t in ('no such object','no such container'))
        receipts = [json.loads(line.removeprefix('ISOLATED_REDIS_CLEANUP ')) for line in result.stdout.splitlines() if line.startswith('ISOLATED_REDIS_CLEANUP ')]
        cleanup = cleanup and len(receipts)==1 and all(r.get('owned_container_absence_verified') and r.get('worker_stopped') for r in receipts)
    expected = {(engine,w,p,b) for w in (390,320) for p in ('30','90','all') for b in (True,False)}
    measurements = evidence/'measurements.json'
    rows = json.loads(measurements.read_text(encoding='utf-8')) if measurements.exists() else []
    actual = {(r['engine'],r['width'],r['period'],r['baseline']) for r in rows}
    captures = {f'{engine}-{w}-{p}-{state}.png' for w in (390,320) for p in ('30','90','all') for state in ('before','after')}
    present = {p.name for p in evidence.glob('*.png')}
    complete = actual==expected and len(rows)==len(expected) and captures==present and 'ASSET financial-full-rows unchanged outsider403=true' in lines
    status = 0 if result.returncode==0 and cleanup and complete else result.returncode or 1
    report = {'exit_code':status,'child_exit_code':result.returncode,'matrix_complete':complete,
              'engine':engine,'owned_cleanup_verified':cleanup if not ci else None,'screenshots':sorted(present),
              'synthetic':True,'physical_phone':False,'production':False,'lines':lines}
    (evidence/'result.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print('ASSET evidence='+str(evidence))
    print(f'ASSET child-exit={result.returncode} matrix-complete={complete} cleanup={cleanup} exit={status}')
    if result.returncode:
        # Only safe exception classes and assertion diagnostics, never arbitrary URLs/cookies/logs.
        for line in result.stdout.splitlines():
            if line.lstrip().startswith(('File ', 'self.', 'expect(', 'playwright.')) and not any(t in line.lower() for t in ('http','token','password','cookie')):
                print('ASSET stage='+line[:300])
            if line.startswith(('AssertionError:','TypeError:','AttributeError:','NameError:')) and not any(t in line.lower() for t in ('http','postgres','redis','token','password','cookie')):
                print('ASSET diagnostic='+line[:400])
        for category in ('ModuleNotFoundError','ImportError','OperationalError',"Executable doesn't exist",'SystemCheckError','FAILED','ERROR'):
            if category in result.stdout:
                print('ASSET blocker-category='+category)
    return status


if __name__=='__main__':
    raise SystemExit(main())
