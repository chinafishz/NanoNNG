"""Loopback-only MQTT 5 receive backpressure test. No live broker or device."""
import argparse,json,socket,subprocess,struct,time,tempfile
def pkt(t,b):
 n=len(b);o=bytearray()
 while True:
  d=n%128;n//=128;o.append(d|(128 if n else 0))
  if not n:break
 return bytes([t])+o+b
def read_exact(s,n):
 out=bytearray()
 while len(out)<n:
  r=s.recv(n-len(out))
  if not r:raise EOFError()
  out+=r
 return bytes(out)
def read(s):
 h=read_exact(s,1)[0];n=0
 for i in range(4):
  v=read_exact(s,1)[0];n+=(v&127)*128**i
  if not v&128:break
 return h,read_exact(s,n)
def run(exe,hold,count,window,qos):
 with tempfile.TemporaryFile(mode="w+b") as log, socket.socket() as server:
  server.bind(('127.0.0.1',0));server.listen();server.settimeout(10)
  port=server.getsockname()[1]
  proc=subprocess.Popen([exe,f'mqtt-tcp://127.0.0.1:{port}',str(hold),str(count)],stdout=log,stderr=subprocess.STDOUT)
  try:
   with server.accept()[0] as s:
    s.settimeout(12);s.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
    h,b=read(s);assert h==0x10
    assert b'\x21\x00\x10' in b, "receive maximum is not 16"
    s.sendall(pkt(0x20,b'\x00\x00\x03\x21\xff\xff'))
    acked=[];start=time.monotonic()
    for offset in range(1,count+1,window):
     batch=list(range(offset,min(count+1,offset+window)))
     for i in batch:
      p=struct.pack('!H',i);s.sendall(pkt(0x30|(qos<<1),b'\x00\x05probe'+p+b'\x00'+str(i).encode()))
     for i in batch:
      h,b=read(s);assert h==(0x50 if qos==2 else 0x40) and b[:2]==struct.pack('!H',i),(h,b,i)
     if qos==2:
      for i in batch:s.sendall(pkt(0x62,struct.pack('!H',i)))
      for i in batch:
       h,b=read(s);assert h==0x70 and b[:2]==struct.pack('!H',i),(h,b,i)
     acked.extend(batch)
    elapsed=time.monotonic()-start
    try:proc.wait(timeout=max(5,hold/1000+2))
    except subprocess.TimeoutExpired:proc.kill();proc.wait()
    log.seek(0);out=log.read().decode(errors='replace')
    events=[int(l.split()[1]) for l in out.splitlines() if l.startswith("EVENT ")]
    return dict(qos=qos,window=window,sent=count,upstream_ack=len(acked),seconds=round(elapsed,4),delivered=len(events),unique=len(set(events)),duplicates=len(events)-len(set(events)),missing=sorted(set(range(1,count+1))-set(events)),queue_full_logs=out.count("msg queue full"))
  finally:
   if proc.poll() is None:proc.kill();proc.wait()
def main():
 p=argparse.ArgumentParser();p.add_argument("exe");p.add_argument("--hold-ms",type=int,default=3000);p.add_argument("--count",type=int,default=100);p.add_argument("--window",type=int,choices=(1,16),default=1);p.add_argument("--qos",type=int,choices=(1,2),default=2);p.add_argument("--expect-gap",action="store_true");a=p.parse_args()
 assert 1<=a.count<=10000 and 0<=a.hold_ms<=10000
 r=run(a.exe,a.hold_ms,a.count,a.window,a.qos);print(json.dumps(r))
 if a.expect_gap:assert r["upstream_ack"]==a.count and r["missing"] and not r["duplicates"]
 else:assert r["upstream_ack"]==a.count and r["unique"]==a.count and not r["missing"] and not r["duplicates"]
if __name__=='__main__':main()
