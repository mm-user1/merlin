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
    def denied(pid,deadline):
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
        with pytest.raises(OwnershipError) as refusal:registry.capture(12,parent=11)
        assert closed==[33] and 12 not in registry.handles
        if case in ('parentBornLater','equalBirth','equalDeath'):
            message=str(refusal.value)
            assert ('childBirth < parentDeath' if case=='equalDeath' else 'parentBirth < childBirth') in message
            assert all(key in message for key in ('parentPid=11','childPid=12','parentBirth=','childBirth=100','parentDeath=','parentWait='))
            assert 'WinError' not in message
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


@pytest.mark.parametrize('old_ok,new_ok,same',[(True,True,False),(False,True,False),(False,False,False),(True,False,True)])
def test_transfer_cleanup_retains_failed_closes(old_ok,new_ok,same):
    from types import SimpleNamespace
    reg=object.__new__(OwnedProcesses);reg.handles={10:100,20:200};reg.records=[dict(pid=20,creationTime=5 if same else 1)]
    calls=[];retry=[False]
    def times(handle,birth,death,*unused):
        birth._obj.dwLowDateTime={100:2,300:5}[handle];return True
    def close(handle):
        calls.append(handle);return retry[0] or {100:True,200:old_ok,300:new_ok}[handle]
    reg.snapshot=lambda:{20:10}
    reg.api=SimpleNamespace(WaitForSingleObject=lambda h,ms:0 if h==200 else 258,
        OpenProcess=lambda *a:300,GetProcessTimes=times,CloseHandle=close)
    if old_ok and new_ok:
        assert reg.capture(20,parent=10) and reg.handles[20]==300
    else:
        with pytest.raises(OwnershipError):reg.capture(20,parent=10)
        assert reg.handles[20]==200
        assert 300 in calls
        assert (300 in reg.cleanup_only)==(not new_ok)
        # A rejected handle never permits termination, even if close failed.
        assert 300 not in reg.handles.values()
    if not old_ok or not new_ok:
        with pytest.raises(OwnershipError):reg.close()
        assert 10 not in reg.handles  # successes removed individually
    else:reg.close()
    retry[0]=True;before=len(calls);reg.close()
    assert not reg.handles and not getattr(reg,'cleanup_only',{})
    if not old_ok:assert 200 in calls[before:]
    if not new_ok:assert 300 in calls[before:]


@pytest.mark.parametrize('fault',['proof','metadata','record','registry','duplicate','none'])
def test_acquired_handle_guard_covers_every_transfer(fault):
    from types import SimpleNamespace
    class Records(list):
        def append(self,value):
            super().append(value)
            if fault=='record':raise ValueError('record transfer')
    class Handles(dict):
        def __setitem__(self,key,value):
            super().__setitem__(key,value)
            if fault=='registry':raise ValueError('registry transfer')
    reg=object.__new__(OwnedProcesses);reg.handles=Handles({20:200})
    reg.records=Records([] if fault=='metadata' else [dict(pid=20,creationTime=5 if fault=='duplicate' else 1)])
    calls=[]
    def duplicate(current,handle,destination,out,*unused):out._obj.value=300;return True
    def times(handle,birth,*unused):birth._obj.dwLowDateTime=5;return fault!='proof'
    reg.api=SimpleNamespace(WaitForSingleObject=lambda *a:0,GetCurrentProcess=lambda:-1,DuplicateHandle=duplicate,
        GetProcessTimes=times,CloseHandle=lambda h:calls.append(h) or True)
    if fault in ('duplicate','none'):assert reg.capture(20,handle=900,parent=10)==(fault=='none')
    else:
        with pytest.raises((OwnershipError,ValueError,StopIteration)):reg.capture(20,handle=900,parent=10)
    if fault=='none':assert reg.handles=={20:300} and calls==[200]
    elif fault in ('record','registry'):assert reg.handles=={} and calls==[200,300] and len(reg.records)==1
    else:assert reg.handles=={20:200} and calls==[300]
    reg.close();assert not reg.handles


@pytest.mark.parametrize('allowed,delay,stage',[(True,2,'terminate'),(False,2,'terminate'),(True,2,'observe'),(False,2,'observe'),(True,1,'terminate'),(False,1,'terminate'),(True,.25,'terminate')])
def test_owned_wait_uses_absolute_remaining_deadline(monkeypatch,allowed,delay,stage):
    import ctypes
    from types import SimpleNamespace
    from . import _owned_process as owned
    now=[0.0];waits=[];terminated=[]
    registry=object.__new__(OwnedProcesses);registry.handles={11:22,33:44}
    def wait(handle,millis):
        waits.append((handle,now[0],millis))
        if stage=='observe' and not terminated:now[0]=delay
        return 0 if handle in terminated else 258
    def terminate(handle,status):
        terminated.append(handle)
        if stage=='terminate':now[0]=delay
        ctypes.set_last_error(5)
        return allowed
    registry.api=SimpleNamespace(WaitForSingleObject=wait,TerminateProcess=terminate)
    monkeypatch.setattr(owned,'time',SimpleNamespace(monotonic=lambda:now[0]))
    registry.cleanup(deadline=1)
    assert sorted(terminated)==[22,44]
    assert all(ms==0 for _,clock,ms in waits if clock>=1)
    if delay<1:assert (44,.25,750) in waits and (22,.25,750) in waits
