"""Owned termination preflight and native failure semantics for Windows gates."""
import os
import subprocess
import sys
import pytest
from ._owned_process import OwnedProcesses,OwnershipError


def test_owned_generation_termination():
    if os.name!='nt':return
    registry=OwnedProcesses();process=subprocess.Popen([sys.executable,'-B','-X','utf8','-c','import time; time.sleep(20)'])
    try:
        registry.capture(process.pid,handle=process._handle);registry.refresh()
        assert registry.alive(process.pid)
        assert registry.records[0]['creationTime']>0
        registry.cleanup();process.wait(timeout=10)
        assert all(not registry.alive(pid) for pid in registry.handles)
        with pytest.raises(OwnershipError,match='no retained'):registry.alive(-1)
    finally:
        try:registry.cleanup()
        finally:
            try:
                if process.poll() is None:process.terminate()
                process.wait(timeout=10)
            finally:registry.close()


def test_cleanup_attempts_all_owned_generations():
    registry=object.__new__(OwnedProcesses);registry.handles={1:1,2:2};seen=[]
    def denied(pid,timeout):
        seen.append(pid);raise OwnershipError('denied')
    registry.terminate=denied;registry.alive=lambda pid:True
    with pytest.raises(OwnershipError,match='survivors'):registry.cleanup()
    assert seen==[2,1]


@pytest.mark.parametrize('case',[
    'live','parentExited','replacementParent','parentBornLater','equalBirth',
    'equalDeath','childExited','missingSnapshot','deniedSnapshot','deniedTimes','unknownWait',
])
def test_opened_child_requires_generation_bound_parent(case):
    import ctypes
    from types import SimpleNamespace
    registry=object.__new__(OwnedProcesses);registry.handles={11:22};registry.records=[]
    closed=[];terminated=[]
    def snapshot():
        if case=='deniedSnapshot':raise OwnershipError('denied snapshot')
        return {} if case=='missingSnapshot' else {12:99 if case=='replacementParent' else 11}
    registry.snapshot=snapshot
    def times(handle,birth,death,*unused):
        if case=='deniedTimes':return False
        birth._obj.dwLowDateTime=(110 if case=='parentBornLater' else 100 if case=='equalBirth' else 10) if handle==22 else 100
        death._obj.dwLowDateTime=100 if case=='equalDeath' else 110
        return True
    def wait(handle,timeout):
        if handle==33:return 0 if case=='childExited' else 0xffffffff if case=='unknownWait' else 258
        return 0 if case in ('parentExited','equalDeath') else 258
    registry.api=SimpleNamespace(OpenProcess=lambda *a:33,CloseHandle=lambda h:closed.append(h) or True,
        GetProcessTimes=times,WaitForSingleObject=wait,TerminateProcess=lambda *a:terminated.append(a))
    if case in ('live','parentExited'):
        assert registry.capture(12,parent=11)
        assert registry.handles[12]==33 and closed==[]
    else:
        with pytest.raises(OwnershipError):registry.capture(12,parent=11)
        assert closed==[33] and 12 not in registry.handles
    assert terminated==[]


@pytest.mark.parametrize('status',[0,258,0xffffffff])
def test_native_query_does_not_infer_absence(status):
    from types import SimpleNamespace
    registry=object.__new__(OwnedProcesses);registry.handles={11:22}
    registry.api=SimpleNamespace(WaitForSingleObject=lambda *args:status)
    if status==0xffffffff:
        with pytest.raises(OwnershipError,match='unknown'):registry.alive(11)
    else:assert registry.alive(11)==(status==258)


@pytest.mark.parametrize('signaled',[False,True])
def test_native_denial_requires_signaled_generation(signaled):
    if os.name!='nt':return
    from types import SimpleNamespace
    registry=object.__new__(OwnedProcesses);registry.handles={11:22};registry.alive=lambda pid:True
    registry.api=SimpleNamespace(TerminateProcess=lambda *args:False,WaitForSingleObject=lambda *args:0 if signaled else 258)
    if signaled:registry.terminate(11,timeout=.01)
    else:
        with pytest.raises(OwnershipError,match='not signaled'):registry.terminate(11,timeout=.01)


@pytest.mark.parametrize('error,present',[(87,False),(87,True),(5,False)])
def test_discovery_race_requires_confirmed_native_absence(error,present):
    if os.name!='nt':return
    import ctypes
    from types import SimpleNamespace
    registry=object.__new__(OwnedProcesses);registry.handles={11:22};registry.records=[]
    snapshots=iter([{12:11},{12:11} if present else {}]);registry.snapshot=lambda:next(snapshots)
    def failed(*args):ctypes.set_last_error(error);return None
    registry.api=SimpleNamespace(OpenProcess=failed)
    if error==87 and not present:
        assert registry.capture(12) is False and registry.records[-1]['state']=='absentBeforeCapture'
    else:
        with pytest.raises(OwnershipError):registry.capture(12)
