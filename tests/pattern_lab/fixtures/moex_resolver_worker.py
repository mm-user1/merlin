"""Fixed offline child for the isolated MOEX resolver boundary tests."""
import json
import os
import socket
import sys
import time

def deny(event,args):
    if event.startswith('socket.'):raise AssertionError('offline resolver fixture denies sockets/DNS')
sys.addaudithook(deny)
port=int(sys.argv[1]);mode=sys.argv[2]
if mode=='sleep':time.sleep(10)
elif mode=='oversize':sys.stdout.buffer.write(b'x'*70000);sys.stdout.buffer.flush()
elif mode=='malformed':print('not JSON')
else:
    addresses=[[int(socket.AF_INET),['127.0.0.1',port]]]
    if mode=='two':addresses.append([int(socket.AF_INET6),['::1',port,0,0]])
    if mode=='empty':addresses=[]
    if mode=='family':addresses[0][0]=999
    if mode=='port':addresses[0][1][1]=1
    if mode=='dnsname':addresses[0][1][0]='iss.moex.com'
    if mode=='ipv6':addresses=[[int(socket.AF_INET6),['::1',port,False,0]]]
    value=dict(pid=os.getpid()+(1 if mode=='pid' else 0),addresses=addresses,error='offline fixture error' if mode=='error' else None)
    print(json.dumps(value),flush=True)
