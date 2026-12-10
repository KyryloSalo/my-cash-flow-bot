#!/usr/bin/env python
"""A25 real disposable PostgreSQL dump/drop/restore acceptance."""
from __future__ import annotations
import hashlib, io, json, os, subprocess, sys, tempfile, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZipFile

USER, PASSWORD, DB = "mcf_restore", "mcf_restore_smoke", "mcf_restore"
def run(cmd, **kw): return subprocess.run(cmd, check=False, **kw)

def replay_restore_checks(before, after):
    """An empty/unused fixture is not evidence for restored FIFO, FX or pricing."""
    def accounting(data):
        rows = data.get('replay', {}).get('events', {})
        fifo = {key: row.get('allocations', []) for key, row in rows.items()
                if row.get('kind') == 'sell'}
        used_fx = {key: [snap for snap in row.get('rate_snapshots', [])
                         if snap.get('currency') != 'UAH' and snap.get('value') is not None]
                   for key, row in rows.items()}
        used_fx = {key: value for key, value in used_fx.items() if value}
        quoted = [row for row in data.get('valuations', [])
                  if row.get('market_value') is not None]
        return fifo, used_fx, quoted
    first_fifo, first_fx, first_quotes = accounting(before)
    last_fifo, last_fx, last_quotes = accounting(after)
    return {
        'state_equal': before == after,
        'allocations_present': bool(first_fifo) and bool(last_fifo)
            and all(first_fifo.values()) and all(last_fifo.values()),
        'allocations_equal': first_fifo == last_fifo,
        'used_rates_present': bool(first_fx) and bool(last_fx),
        'used_rates_equal': first_fx == last_fx,
        'rates_equal': before.get('rates') == after.get('rates'),
        'quote_present': bool(first_quotes) and bool(last_quotes),
    }

def main() -> int:
    root=Path(__file__).resolve().parents[1]; app=root/'admin_service'; delivery=root/'.hermes'/'delivery'/'20261026_110722_7d2d9e'; delivery.mkdir(parents=True,exist_ok=True)
    name=f'mcf-restore-{uuid.uuid4().hex[:10]}'; dump=Path(tempfile.gettempdir())/f'{name}.dump'; evidence={'status':'blocked','container':name,'checks':{}}
    try:
        c=run(['docker','run','-d','--rm','--name',name,'-e',f'POSTGRES_USER={USER}','-e',f'POSTGRES_PASSWORD={PASSWORD}','-e',f'POSTGRES_DB={DB}','-p','127.0.0.1::5432','postgres:16-alpine'],capture_output=True,text=True)
        if c.returncode:return c.returncode
        port=subprocess.check_output(['docker','port',name,'5432/tcp'],text=True).strip().rsplit(':',1)[-1]
        for _ in range(90):
            if run(['docker','exec',name,'pg_isready','-U',USER,'-d',DB],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0:break
            time.sleep(.5)
        else:return 2
        env=os.environ.copy(); env.update(DATABASE_URL=f'postgresql://{USER}:{PASSWORD}@127.0.0.1:{port}/{DB}',DJANGO_DEBUG='true',DJANGO_SECRET_KEY='restore-acceptance',DJANGO_ALLOWED_HOSTS='127.0.0.1',SECURE_SSL_REDIRECT='false',SESSION_COOKIE_SECURE='false',CSRF_COOKIE_SECURE='false',DJANGO_SETTINGS_MODULE='config.settings')
        m=run([sys.executable,'manage.py','migrate','--noinput'],cwd=app,env=env)
        if m.returncode:return m.returncode
        sys.path.insert(0,str(app)); os.environ.update(env); import django; django.setup()
        from users.models import TelegramUser
        from investments.models import InvestmentArtifact, InvestmentScope
        from investments.services import commit, prepare, state
        from investments.reports import generate_package
        from investments.policies import get_policy
        from investments.tax import annual_tax
        from investments.money import wire
        from investments.tests.finance_fixtures import ensure_finance_schema
        ensure_finance_schema()
        actor=TelegramUser.objects.create(tg_user_id=987654321,username='restore-fixture',base_currency='UAH'); uid=actor.tg_user_id
        def add(cmd,key): return commit(uid,prepare(uid,cmd),idempotency_key=key)
        def fx(day, value):
            return [{'id':'synthetic-usd-'+day,'currency':'USD','value':value,
                     'requested_date':day,'effective_date':day,'source':'synthetic fixture'}]
        add({'action':'account','data':{'name':'Synthetic Broker','broker':'fixture','cash_mode':'complete','opening_cash':[{'currency':'USD','amount':'10000','date':'2026-01-01'}]}},'account'); aid=state(uid)['accounts'][0]['id']
        add({'action':'instrument','data':{'name':'Synthetic Share','asset_type':'stock','tax_classification':'stock','isin':'SYN0001','listings':['NYSE'],'domicile':'US'}},'instrument'); iid=state(uid)['instruments'][0]['id']
        add({'action':'event','data':{'account_id':aid,'kind':'deposit','trade_date':'2026-01-01','sequence':0,'amount':'10000','currency':'USD'}},'deposit')
        add({'action':'event','data':{'account_id':aid,'instrument_id':iid,'kind':'buy','trade_date':'2026-01-02','sequence':1,'quantity':'10','price':'100','currency':'USD','rate_snapshots':fx('2026-01-02','40')}},'buy')
        add({'action':'event','data':{'account_id':aid,'instrument_id':iid,'kind':'buy','trade_date':'2026-01-03','sequence':2,'quantity':'5','price':'120','currency':'USD','rate_snapshots':fx('2026-01-03','41')}},'buy-2')
        add({'action':'event','data':{'account_id':aid,'instrument_id':iid,'kind':'sell','trade_date':'2026-01-04','sequence':3,'quantity':'12','price':'130','currency':'USD','rate_snapshots':fx('2026-01-04','42')}},'sale')
        add({'action':'price','data':{'instrument_id':iid,'currency':'USD','price':'135','date':'2026-01-04','source':'fixture'}},'price')
        scope=InvestmentScope.objects.get(owner_user_id=uid,family_id=None); before=state(uid)
        policy=get_policy(2026)
        projection=annual_tax(before['replay'],year=2026,instruments=before['instruments'],policy=policy)
        report=generate_package({**before['replay'],**projection},year=2026,profile={'residency':'UA','fullness':'complete','full_name':'Synthetic Restore'},instruments=before['instruments'],metadata={'acceptance':'A25','synthetic':True}); report_hash=hashlib.sha256(report).hexdigest()
        snapshot=wire({'sha256':report_hash,'bytes':len(report),'source_state':before,'tax_projection':projection,'policy':policy})
        artifact=InvestmentArtifact.objects.create(owner_tg_user_id=uid,portfolio=scope,filename='investment-report.zip',content_type='application/zip',content=report,expires_at=datetime(2099,1,1,tzinfo=timezone.utc),snapshot=snapshot,policy_version=policy['id'],private=True)
        with dump.open('wb') as f:p=subprocess.run(['docker','exec',name,'pg_dump','-U',USER,'-d',DB,'-Fc'],stdout=f,stderr=subprocess.PIPE)
        if p.returncode:return p.returncode
        maint=['docker','exec',name,'psql','-U',USER,'-d','postgres','-v','ON_ERROR_STOP=1','-c']
        for sql in (f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{DB}' AND pid <> pg_backend_pid();",f'DROP DATABASE "{DB}";',f'CREATE DATABASE "{DB}";'):
            r=run(maint+[sql],capture_output=True,text=True)
            if r.returncode:return r.returncode
        with dump.open('rb') as f:p=subprocess.run(['docker','exec','-i',name,'pg_restore','-U',USER,'-d',DB,'--no-owner','--exit-on-error'],stdin=f,stderr=subprocess.PIPE)
        if p.returncode:return p.returncode
        from django.db import connection; connection.close(); after=state(uid); restored=InvestmentArtifact.objects.get(pk=artifact.pk)
        members=ZipFile(io.BytesIO(bytes(restored.content)))
        required={'main.pdf','f1.pdf','calculations.pdf','metadata.json','snapshot.json'}
        evidence['report_members']=members.namelist()
        manifest=json.loads(members.read('metadata.json'))
        checks={**replay_restore_checks(before,after),
                'report_hash_equal':hashlib.sha256(bytes(restored.content)).hexdigest()==report_hash,
                'report_bytes_equal':bytes(restored.content)==report,
                'report_snapshot_equal':restored.snapshot==snapshot,
                'report_member_hashes_valid':bool(manifest['files']) and all(hashlib.sha256(members.read(name)).hexdigest()==entry['sha256']
                                               for name,entry in manifest['files'].items()),
                'report_zip_valid':required.issubset(members.namelist())}
        evidence['checks']=checks
        assert all(checks.values()),checks
        add({'action':'price','data':{'instrument_id':iid,'currency':'USD','price':'999','date':'2026-01-05','source':'mutation'}},'post-restore-price')
        mutated=InvestmentArtifact.objects.get(pk=artifact.pk)
        checks['live_valuation_changed']=state(uid)['valuations']!=after['valuations']
        checks['report_immutable_after_later_change']=bytes(mutated.content)==report and mutated.snapshot==snapshot
        assert all(checks.values()),checks
        evidence.update(status='passed',checks=checks,events=len(after['events']),report_sha256=report_hash,report_bytes=len(report),synthetic=True,production=False)
        return 0
    finally:
        run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        probe=run(['docker','container','ls','-a','--filter',f'name=^{name}$','--format','{{.ID}}'],capture_output=True,text=True)
        evidence['cleanup_probe_exit_code']=probe.returncode
        evidence['container_exists_after_cleanup']=bool(probe.stdout.strip()) if probe.returncode==0 else None
        try:dump.unlink()
        except FileNotFoundError:pass
        evidence['dump_exists_after_cleanup']=dump.exists()
        evidence['cleanup_verified']=probe.returncode==0 and not probe.stdout.strip() and not dump.exists()
        if not evidence['cleanup_verified']:evidence['status']='cleanup_failed'
        (delivery/'a25_restore.json').write_text(json.dumps(evidence,indent=2,sort_keys=True),encoding='utf-8')
        print(json.dumps(evidence,sort_keys=True))
        if not evidence['cleanup_verified']:raise RuntimeError('Disposable fixture cleanup could not be verified.')
if __name__=='__main__':raise SystemExit(main())