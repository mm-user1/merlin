import json
import subprocess
import sys
from ._moex_collect_helpers import request,Transport,Clock
from data_provider import moex_collect as collect,moex_update as managed
from data_provider.pack_lock import pack_guard


def cli(args,mode='normal'):
    code='''
import sys
from tests.pattern_lab._moex_collect_helpers import Transport,Clock
from data_provider import moex_iss as iss
from tools.pattern_lab.__main__ import main
transport=Transport()
if sys.argv[1]=='missingDaily':transport.daily=False
if sys.argv[1]=='interrupt':
    def transport(*args):raise KeyboardInterrupt()
iss.http_transport=transport;iss.time=Clock()
def deny_resolver(*args,**kwargs):raise AssertionError('synthetic CLI must never launch DNS')
iss.resolve_addresses=deny_resolver
sys.exit(main(sys.argv[2:]))
'''
    p=subprocess.run([sys.executable,'-B','-X','utf8','-c',code,mode,'moex-data',*map(str,args)],capture_output=True,timeout=60)
    return p.returncode,json.loads(p.stdout),p.stderr.decode()


def test_actual_collect_update_verify_incomplete_noop_and_reference_fill(tmp_path):
    req=request(tmp_path/'input',daily=True);root=tmp_path/'pack'
    code,status,err=cli(['collect','--request',req,'--data-root',root],'missingDaily')
    assert code==1 and status['integrity']=='verified' and status['references']=='incomplete' and 'ISS attempt' in err
    code,status,err=cli(['update','--request',req,'--data-root',root],'missingDaily')
    assert code==1 and status['noOp'] and status['references']=='incomplete'
    code,status,err=cli(['update','--request',req,'--data-root',root])
    assert code==0 and not status['noOp'] and status['references']=='complete'
    code,status,err=cli(['verify','--data-root',root]);assert code==0 and not err
    for action in ('recover','abort'):
        code,status,err=cli([action,'--data-root',root]);assert code==0 and status['noOp']


def test_actual_busy_pending_error_and_interrupt(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    with pack_guard(root):
        code,status,err=cli(['verify','--data-root',root]);assert code==3 and err and status['errorCode']=='pack_busy'
    (root/managed.TEMP).write_bytes(b'partial')
    code,status,err=cli(['verify','--data-root',root]);assert code==4 and err
    code,status,err=cli(['collect','--request',req,'--data-root',root]);assert code==2 and err
    code,status,err=cli(['collect','--request',req,'--data-root',tmp_path/'interrupted'],'interrupt')
    assert code==130 and status['integrity']=='unverified' and err
    code,status,err=cli(['abort','--data-root',tmp_path/'interrupted'])
    assert code==0 and status['action']=='aborted' and status['integrity']=='unpublished'


def test_actual_catalogue_discrepancy_is_not_transport_failure(tmp_path):
    req=request(tmp_path/'input');value=json.loads(req.read_bytes())
    value=dict(schema='moex.catalogue-request.v1',transport=value['transport'],limits=value['limits'],
        candidates=[{k:v for k,v in value['instruments'][0].items() if k in ('family','secId','listing','maturity')}])
    value['candidates'][0]['maturity']='2020-03-20';req.write_text(json.dumps(value),encoding='utf-8')
    code,status,err=cli(['catalogue','--request',req,'--output-root',tmp_path/'catalogue'])
    assert code==1 and status['candidates'][0]['status']=='conflict' and 'ISS attempt' in err
