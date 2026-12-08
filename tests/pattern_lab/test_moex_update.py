import json
import os
from pathlib import Path
import subprocess
import sys
import shutil

import pytest
from ._moex_collect_helpers import request, Transport, Clock, T, H
from data_provider import moex_collect as collect, moex_update as managed, moex_data as data
from data_provider.errors import DataError, PendingError


def files(root):
    return {p.relative_to(root).as_posix():p.read_bytes() for p in root.rglob('*') if p.is_file()}


def interrupt(req, root, point, action='collect'):
    code='''
import os,sys
from tests.pattern_lab._moex_collect_helpers import Transport,Clock
from data_provider import moex_collect as collect,moex_update as managed
def stop(name):
    if name==sys.argv[3] or (sys.argv[3]=='firstInstall' and name.startswith('installed:')):os._exit(23)
if sys.argv[4] in ('collect','update'):
    getattr(collect,sys.argv[4])(sys.argv[1],sys.argv[2],transport=Transport(),clock=Clock(),_failpoint=stop)
else:getattr(managed,sys.argv[4])(sys.argv[2],_failpoint=stop)
'''
    p=subprocess.run([sys.executable,'-B','-X','utf8','-c',code,str(req),str(root),point,action],capture_output=True,timeout=60)
    assert p.returncode==23,p.stderr.decode(errors='replace')


@pytest.mark.parametrize('point',['beforeJournal','firstJournalPartial','firstJournalComplete','journalBeforeChild','stageCreated','seriesStaged','targetValidated','phaseTemporary',
    'applying','preflightComplete','firstInstall','installed:collection.json','beforeManifest','afterManifest','successReceipt','cleanupEntry','stageRemoved'])
def test_real_process_interruption(tmp_path,point):
    req=request(tmp_path/'input');root=tmp_path/'pack'
    interrupt(req,root,point)
    identities=managed.identities(root)
    unrelated=root/'unrelated.txt';unrelated.write_bytes(b'owner file')
    if point in ('beforeJournal','firstJournalPartial'):
        before=files(root)
        for operation in (managed.abort,managed.recover):
            with pytest.raises(DataError):operation(root)
        assert files(root)==before
    elif point in ('firstJournalComplete','journalBeforeChild','stageCreated','seriesStaged','targetValidated','phaseTemporary'):
        with pytest.raises(PendingError):data.inspect_pack(root)
        with pytest.raises(PendingError):managed.recover(root)
        result=managed.abort(root);assert result['action']=='aborted'
        assert not (root/managed.JOURNAL).exists() and not (root/managed.TEMP).exists()
        with pytest.raises(DataError,match='unowned'):managed.abort(root)
    else:
        with pytest.raises(PendingError):data.inspect_pack(root,verify=True)
        with pytest.raises(PendingError,match='cannot be aborted') as error:managed.abort(root)
        assert error.value.error_code=='pending_update'
        result=managed.recover(root);assert result['integrity']=='verified'
        before=files(root);assert managed.recover(root)['noOp'] and managed.abort(root)['noOp']
        assert before==files(root)
    assert identities==managed.identities(root) and unrelated.read_bytes()==b'owner file'


@pytest.mark.parametrize('member',['collection.json','collection-evidence.jsonl.gz','manifest.json','prices'])
def test_late_foreign_destination_preflight_before_any_install(tmp_path,member):
    req=request(tmp_path/'input');root=tmp_path/'pack';interrupt(req,root,'applying')
    doc=json.loads((root/managed.JOURNAL).read_bytes())
    if member=='prices':member=next(n for n in doc['targetFiles'] if n.startswith('prices/'))
    path=root/member;path.parent.mkdir(exist_ok=True);path.write_bytes(b'foreign collision')
    before=files(root)
    with pytest.raises(DataError):managed.recover(root)
    assert before==files(root)


@pytest.mark.parametrize('marker',[managed.JOURNAL,managed.TEMP,'.moex-stage-foreign','.collection.json.tmp','.manifest.json.tmp'])
def test_pending_barrier_shallow_full_and_managed(tmp_path,marker):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    (root/marker).write_bytes(b'invalid but blocks')
    for operation in (lambda:data.inspect_pack(root),lambda:data.inspect_pack(root,verify=True),lambda:managed.verify(root)):
        with pytest.raises(PendingError):operation()


@pytest.mark.parametrize('name',['foreign.txt','prices/'+'a'*64+'.parquet','pins/'+'b'*64])
def test_foreign_stage_entry_is_not_removed(tmp_path,name):
    req=request(tmp_path/'input');root=tmp_path/'pack';interrupt(req,root,'stageCreated')
    stage=next(root.glob('.moex-stage-*'));path=stage/name;path.parent.mkdir(exist_ok=True);path.write_bytes(b'preserve')
    before=files(root)
    with pytest.raises(DataError,match='foreign'):managed.abort(root)
    assert before==files(root)


def test_interrupted_abort_cleanup_and_base_identity(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    baseline=files(root);identity=managed.identities(root)
    interrupt(req,root,'seriesStaged','update');interrupt(req,root,'cleanupEntry','abort')
    assert managed.abort(root)['action']=='aborted'
    assert baseline==files(root) and identity==managed.identities(root)


def test_missing_unchanged_target_stops_update_recovery_before_any_install(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    req=request(tmp_path/'input',end=T+2*H);interrupt(req,root,'applying','update')
    doc=json.loads((root/managed.JOURNAL).read_bytes())
    unchanged=next(n for n,v in doc['targetFiles'].items() if n.startswith('prices/') and v==doc['baseFiles'][n])
    (root/unchanged).unlink();before=files(root)
    with pytest.raises(DataError,match='foreign/missing live target'):managed.recover(root)
    assert before==files(root)


def test_idle_relocation_valid_pending_relocation_refused(tmp_path):
    req=request(tmp_path/'input');root=tmp_path/'pack';collect.collect(req,root,transport=Transport(),clock=Clock())
    idle=tmp_path/'idle';shutil.copytree(root,idle)
    assert managed.verify(root)['generationId']==managed.verify(idle)['generationId']
    interrupt(req,root,'seriesStaged','update');pending=tmp_path/'pending';shutil.copytree(root,pending)
    before=files(pending)
    with pytest.raises(DataError,match='root/lock identity'):managed.recover(pending)
    assert before==files(pending)
