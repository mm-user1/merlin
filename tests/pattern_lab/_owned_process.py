"""Test-only Windows generation handles; no PID-only liveness or termination."""
import ctypes
from ctypes import wintypes as w
import os
import time


class OwnershipError(AssertionError):
    pass


def _check(ok,operation):
    if not ok:raise OwnershipError(f'{operation}: WinError {ctypes.get_last_error()} (unknown, not absent)')


class Entry(ctypes.Structure):
    _fields_=[('size',w.DWORD),('usage',w.DWORD),('pid',w.DWORD),('heap',ctypes.c_size_t),
              ('module',w.DWORD),('threads',w.DWORD),('parent',w.DWORD),('priority',w.LONG),
              ('flags',w.DWORD),('name',w.WCHAR*260)]


class Memory(ctypes.Structure):
    _fields_=[('size',w.DWORD),('faults',w.DWORD)]+[(k,ctypes.c_size_t) for k in
        ('peakWorking','working','peakPaged','paged','peakNonpaged','nonpaged','pagefile','peakPagefile')]


class OwnedProcesses:
    def __init__(self):
        if os.name!='nt':raise OwnershipError('Windows handle helper only')
        self.api=ctypes.WinDLL('kernel32',use_last_error=True)
        signatures={
            'OpenProcess':([w.DWORD,w.BOOL,w.DWORD],w.HANDLE),
            'CloseHandle':([w.HANDLE],w.BOOL),
            'GetCurrentProcess':([],w.HANDLE),
            'DuplicateHandle':([w.HANDLE,w.HANDLE,w.HANDLE,ctypes.POINTER(w.HANDLE),w.DWORD,w.BOOL,w.DWORD],w.BOOL),
            'GetProcessTimes':([w.HANDLE,*([ctypes.POINTER(w.FILETIME)]*4)],w.BOOL),
            'WaitForSingleObject':([w.HANDLE,w.DWORD],w.DWORD),
            'TerminateProcess':([w.HANDLE,w.UINT],w.BOOL),
            'CreateToolhelp32Snapshot':([w.DWORD,w.DWORD],w.HANDLE),
            'Process32FirstW':([w.HANDLE,ctypes.POINTER(Entry)],w.BOOL),
            'Process32NextW':([w.HANDLE,ctypes.POINTER(Entry)],w.BOOL),
            'K32GetProcessMemoryInfo':([w.HANDLE,ctypes.POINTER(Memory),w.DWORD],w.BOOL),
        }
        for name,(args,result) in signatures.items():
            fn=getattr(self.api,name);fn.argtypes=args;fn.restype=result
        self.handles={};self.records=[];self.cleanup_only={}

    def _release(self,handle,operation):
        """Closing authority only: rejected handles never become process authority."""
        if not hasattr(self,'cleanup_only'):self.cleanup_only={}
        try:_check(self.api.CloseHandle(handle),operation)
        except BaseException as exc:
            self.cleanup_only[handle]=repr(exc)
            raise
        else:self.cleanup_only.pop(handle,None)

    def snapshot(self):
        handle=self.api.CreateToolhelp32Snapshot(2,0)
        _check(handle not in (None,ctypes.c_void_p(-1).value),'process snapshot')
        try:
            entry=Entry();entry.size=ctypes.sizeof(entry);result={}
            ok=self.api.Process32FirstW(handle,ctypes.byref(entry))
            while ok:
                result[int(entry.pid)]=int(entry.parent)
                ok=self.api.Process32NextW(handle,ctypes.byref(entry))
            _check(ctypes.get_last_error()==18,'process snapshot completion')
            return result
        finally:self._release(handle,'close snapshot')

    def capture(self,pid,*,handle=None,parent=None):
        """Roots use a retained creation handle; descendants require live ancestry."""
        if pid in self.handles and self.alive(pid):return False
        if parent is None:parent=self.snapshot().get(pid)
        if handle is None:
            _check(parent in self.handles,'retained parent generation required')
            captured=self.api.OpenProcess(0x100000|0x1000|0x10|1,False,pid)
            if not captured and ctypes.get_last_error()==87 and pid not in self.snapshot():
                # A successful second native snapshot confirms this transient
                # discovery disappeared before a handle could be acquired. A
                # denied query (5), or a still-present PID, is never absence.
                self.records.append(dict(pid=pid,parent=parent,state='absentBeforeCapture',confirmedBy='nativeSnapshotAfterInvalidParameter'))
                return False
            _check(captured,'open owned generation')
        else:
            captured=w.HANDLE();current=self.api.GetCurrentProcess()
            _check(self.api.DuplicateHandle(current,int(handle),current,ctypes.byref(captured),0,False,2),'duplicate creation handle')
            captured=captured.value
        transferred=False;primary=None;operation='close rejected generation'
        try:
            stamps=[w.FILETIME() for _ in range(4)]
            _check(self.api.GetProcessTimes(captured,*[ctypes.byref(x) for x in stamps]),'owned creation time')
            created=(stamps[0].dwHighDateTime<<32)|stamps[0].dwLowDateTime
            if handle is None:
                parent_times=[w.FILETIME() for _ in range(4)]
                # The discovery map predates OpenProcess and can name a different
                # generation. Bracket a fresh map inside this handle's lifetime.
                confirmed=self.snapshot()
                status=self.api.WaitForSingleObject(captured,0)
                if status==0:
                    self.records.append(dict(pid=pid,parent=parent,state='exitedBeforeConfirmation',ancestry='unresolved'))
                    raise OwnershipError('opened generation exited before ancestry confirmation')
                _check(status==258,'unknown child wait during ancestry confirmation')
                _check(confirmed.get(pid)==parent,'fresh parent differs from discovery hint')
                parent_status=self.api.WaitForSingleObject(self.handles[parent],0)
                _check(parent_status in (0,258),'unknown parent wait during ancestry confirmation')
                _check(self.api.GetProcessTimes(self.handles[parent],*[ctypes.byref(x) for x in parent_times]),'parent generation times')
                birth=(parent_times[0].dwHighDateTime<<32)|parent_times[0].dwLowDateTime
                death=(parent_times[1].dwHighDateTime<<32)|parent_times[1].dwLowDateTime
                facts=f'parentPid={parent} childPid={pid} parentBirth={birth} childBirth={created} parentDeath={death} parentWait={parent_status}'
                if not birth<created:raise OwnershipError('parentBirth < childBirth failed: '+facts)
                if parent_status==0 and not created<death:raise OwnershipError('childBirth < parentDeath failed: '+facts)
            if pid in self.handles:
                previous=next(r for r in reversed(self.records) if r['pid']==pid and 'creationTime' in r)
                if previous['creationTime']==created:
                    operation='close duplicate generation';return False
                _check(self.api.CloseHandle(self.handles[pid]),'close signaled prior generation')
                del self.handles[pid]
            before=len(self.records)
            try:
                self.records.append(dict(pid=pid,parent=parent,creationTime=created,retainedCreationHandle=handle is not None))
                self.handles[pid]=captured
            except BaseException:
                if self.handles.get(pid)==captured:del self.handles[pid]
                del self.records[before:]
                raise
            transferred=True
            return True
        except BaseException as exc:
            primary=exc;raise
        finally:
            if not transferred:
                try:self._release(captured,operation)
                except BaseException as exc:
                    if primary is not None:raise OwnershipError(f'{primary}; {exc}') from primary
                    raise

    def refresh(self):
        parents=self.snapshot()
        progress=True
        while progress:
            progress=False
            for pid,parent in parents.items():
                if (pid not in self.handles or not self.alive(pid)) and parent in self.handles:
                    progress=self.capture(pid,parent=parent) or progress

    def alive(self,pid):
        if pid not in self.handles:raise OwnershipError(f'PID {pid}: no retained owned generation')
        status=self.api.WaitForSingleObject(self.handles[pid],0)
        if status==0:return False
        if status==258:return True
        raise OwnershipError(f'PID {pid}: unknown wait status {status}')

    def terminate(self,pid,timeout=10,*,deadline=None):
        if deadline is None:deadline=time.monotonic()+timeout
        if not self.alive(pid):return
        handle=self.handles[pid]
        remaining=lambda:max(0,int((deadline-time.monotonic())*1000))
        if not self.api.TerminateProcess(handle,97):
            error=ctypes.get_last_error()
            # Termination of a launcher can race its already terminating child.
            if self.api.WaitForSingleObject(handle,remaining())!=0:
                raise OwnershipError(f'PID {pid}: termination denied {error}; generation not signaled')
        else:_check(self.api.WaitForSingleObject(handle,remaining())==0,'owned termination timeout')

    def memory(self):
        total=0
        for pid,handle in self.handles.items():
            if self.alive(pid):
                counters=Memory();counters.size=ctypes.sizeof(counters)
                ok=self.api.K32GetProcessMemoryInfo(handle,ctypes.byref(counters),counters.size)
                if not ok and not self.alive(pid):continue
                _check(ok,'owned memory query');total+=counters.working
        return total

    def cleanup(self,timeout=10,*,deadline=None):
        if deadline is None:deadline=time.monotonic()+timeout
        errors=[]
        for pid in reversed(self.handles):
            try:self.terminate(pid,deadline=deadline)
            except OwnershipError as exc:errors.append(str(exc))
        survivors=[]
        for pid in self.handles:
            try:
                if self.alive(pid):survivors.append(pid)
            except OwnershipError as exc:errors.append(str(exc))
        if errors or survivors:raise OwnershipError(f'cleanup errors={errors}; survivors={survivors}')

    def close(self):
        errors=[]
        for pid,handle in list(self.handles.items()):
            try:_check(self.api.CloseHandle(handle),'close retained generation')
            except BaseException as exc:errors.append((pid,handle,repr(exc)))
            else:del self.handles[pid]
        for handle in list(getattr(self,'cleanup_only',{})):
            try:self._release(handle,'retry cleanup-only handle')
            except BaseException as exc:errors.append((None,handle,repr(exc)))
        if errors:raise OwnershipError(f'handle close failures: {errors}')
