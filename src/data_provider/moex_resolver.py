"""Fixed isolated stdlib entry point for one public ISS address lookup."""
import json
import os
import socket
import sys


def main():
    port=int(sys.argv[1])
    if port not in (80,443):raise ValueError('unsupported port')
    result={'pid':os.getpid(),'addresses':[],'error':None}
    try:
        seen=set()
        for family,kind,protocol,_,address in socket.getaddrinfo('iss.moex.com',port,type=socket.SOCK_STREAM):
            if family not in (socket.AF_INET,socket.AF_INET6):continue
            item=(int(family),tuple(address))
            if item in seen:continue
            seen.add(item);result['addresses'].append([int(family),list(address)])
            if len(result['addresses'])==32:break
    except Exception as exc:
        result['error']=type(exc).__name__+': '+str(exc)[:512]
    raw=json.dumps(result,separators=(',',':'),ensure_ascii=True).encode()+b'\n'
    if len(raw)>65536:raise ValueError('resolver output cap')
    sys.stdout.buffer.write(raw);sys.stdout.buffer.flush()


if __name__=='__main__':main()
