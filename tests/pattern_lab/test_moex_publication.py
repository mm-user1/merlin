import os
from pathlib import Path
import subprocess
import sys

import pytest
from data_provider import moex_data as data
from data_provider.errors import DataError, PendingError, BusyError
from data_provider.moex_publication import publish_pack
from ._moex_helpers import T,H,source,published


@pytest.mark.parametrize('point',['beforeData','betweenMembers','beforeManifest','afterManifest'])
def test_real_process_interruption(tmp_path,point):
    root=tmp_path/'interrupted'
    code='''
import os,sys
from tests.pattern_lab._moex_helpers import source
from data_provider.moex_publication import publish_pack
def crash(name):
    if name==sys.argv[2]:os._exit(23)
publish_pack(sys.argv[1],[source()],provenance=['fixture'],_failpoint=crash)
'''
    result=subprocess.run([sys.executable,'-B','-X','utf8','-c',code,str(root),point],capture_output=True,timeout=60)
    assert result.returncode==23,result.stderr
    if point=='afterManifest':assert data.inspect_pack(root,verify=True)['verified']
    else:
        assert not (root/'manifest.json').exists()
        with pytest.raises(PendingError):data.inspect_pack(root)
    with pytest.raises(DataError,match='already exists'):publish_pack(root,[source()],provenance=['fixture'])


@pytest.mark.parametrize('state',['empty','lock','foreign','published'])
def test_every_existing_root_refused(tmp_path,state):
    root=tmp_path/'existing'
    if state=='published':published(root)
    else:
        root.mkdir()
        if state!='empty':(root/('.pack-lock' if state=='lock' else 'foreign.txt')).write_text('owned by someone else')
    before={p.name:p.read_bytes() for p in root.iterdir() if p.is_file()}
    with pytest.raises(DataError):publish_pack(root,[source()],provenance=['fixture'])
    assert before=={p.name:p.read_bytes() for p in root.iterdir() if p.is_file()}


def test_real_child_lock_conflict_and_released_session(tmp_path):
    root,ident=published(tmp_path/'pack')
    code='''
import sys
from tools import pattern_lab
from data_provider.moex_data import inspect_pack
from data_provider.errors import BusyError
try:inspect_pack(sys.argv[1])
except BusyError:sys.exit(17)
sys.exit(3)
'''
    with data.read_session(root) as session:
        child=subprocess.run([sys.executable,'-B','-X','utf8','-c',code,str(root)],capture_output=True,timeout=60)
        assert child.returncode==17,child.stderr
    with pytest.raises(DataError,match='session has ended'):session.load_slice(ident,start=T,end=T+H)
    assert data.inspect_pack(root,verify=True)['verified']


def test_real_directory_junction_or_symlink_refusal(tmp_path):
    real=tmp_path/'real';real.mkdir();alias=tmp_path/'alias'
    if os.name=='nt':
        result=subprocess.run(['cmd','/c','mklink','/J',str(alias),str(real)],capture_output=True,timeout=20)
        assert result.returncode==0,result.stderr
    else:alias.symlink_to(real,target_is_directory=True)
    try:
        with pytest.raises(DataError,match='linked|reparse'):
            publish_pack(alias/'new',[source()],provenance=['fixture'])
        assert not (real/'new').exists()
    finally:
        if os.name=='nt':os.rmdir(alias)
        else:alias.unlink()


def test_metadata_duplicate_keys_and_unsafe_members(tmp_path):
    root,_=published(tmp_path/'pack')
    path=root/'manifest.json';raw=path.read_text();path.write_text(raw[:-1]+',"schema":"duplicate"}')
    with pytest.raises(DataError,match='duplicate JSON'):data.inspect_pack(root)
    from data_provider.moex_manifest import safe_path
    for member in ('../outside','C:/outside','prices/../outside','prices\\outside'):
        with pytest.raises(DataError):safe_path(root,member)


def test_actual_non_ascii_serialized_manifest_limit(tmp_path):
    from data_provider import moex_manifest as meta
    provenance=['中'*3100]*920
    assert len(provenance)<1024 and all(len(r)<4096 for r in provenance)
    assert len(meta.canonical(provenance))>meta.MAX_JSON
    root=tmp_path/'oversized'
    with pytest.raises(DataError,match='manifest size limit'):
        publish_pack(root,[source(count=1)],provenance=provenance)
    assert (root/'.moex-incomplete.json').exists() and not (root/'manifest.json').exists()
    with pytest.raises(PendingError):data.inspect_pack(root)
