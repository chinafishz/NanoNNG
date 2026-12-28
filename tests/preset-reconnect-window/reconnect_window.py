"""Real NanoMQ loopback regression with simulated upstream MQTT5 server.
Requires paho-mqtt>=2 and, for TLS, openssl. No Docker, actual broker, or devices.
"""
import argparse,json,os,socket,sqlite3,struct,subprocess,tempfile,threading,time,secrets
from pathlib import Path
from paho.mqtt import client as mqtt
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes

TOPIC="fixture/bridge/up/event"; UP="fixture/bridge/up/#"
def packet(kind,body):
    size=len(body);encoded=bytearray()
    while True:
        b=size%128;size//=128;encoded.append(b|(128 if size else 0))
        if not size:break
    return bytes([kind])+encoded+body
def exact(sock,n):
    data=bytearray()
    while len(data)<n:
        buf=sock.recv(n-len(data))
        if not buf:raise EOFError("MQTT connection closed")
        data+=buf
    return bytes(data)
def read(sock):
    kind=exact(sock,1)[0];length=0
    for i in range(4):
        b=exact(sock,1)[0];length+=(b&127)*128**i
        if not b&128:return kind,exact(sock,length)
    raise ValueError("bad remaining length")
def connect_remote(server):
    sock=server.accept()[0];sock.settimeout(20);sock.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
    kind,body=read(sock)
    assert kind==0x10 and b"\x21\x00\x10" in body
    sock.sendall(packet(0x20,b"\x00\x00\x03\x21\xff\xff"))
    kind,body=read(sock);assert kind==0x82
    sock.sendall(packet(0x90,body[:2]+b"\x00\x02"));return sock
def emit(sock,count):
    for start in range(1,count+1,16):
        batch=range(start,min(count+1,start+16))
        for i in batch:sock.sendall(packet(0x34,struct.pack("!H",len(TOPIC))+TOPIC.encode()+struct.pack("!H",i)+b"\x00"+str(i).encode()))
        for i in batch:
            kind,body=read(sock);assert kind==0x50 and body[:2]==struct.pack("!H",i)
        for i in batch:sock.sendall(packet(0x62,struct.pack("!H",i)))
        for i in batch:
            kind,body=read(sock);assert kind==0x70 and body[:2]==struct.pack("!H",i)
def stop(proc):
    proc.terminate()
    try:proc.wait(timeout=5)
    except subprocess.TimeoutExpired:proc.kill();proc.wait()
def count_rows(path):
    with sqlite3.connect(path/"nano_qos_db.db") as db:return db.execute("SELECT count(*) FROM t_main").fetchone()[0]
def wait_count(events,count,timeout=15):
    end=time.monotonic()+timeout
    while len(set(events))<count and time.monotonic()<end:time.sleep(.02)
def run(a):
    with tempfile.TemporaryDirectory(prefix="preset-reconnect-") as tmp,socket.socket() as server:
        base=Path(tmp);data=base/"data";data.mkdir()
        server.bind(("127.0.0.1",0));server.listen();server.settimeout(15)
        with socket.socket() as free:free.bind(("127.0.0.1",0));port=free.getsockname()[1]
        client_id="fixture-reader-"+secrets.token_hex(6);bridge_id="fixture-bridge-"+secrets.token_hex(6)
        pw=secrets.token_hex(16)
        (base/"pwd.conf").write_text(f'"reader": "{pw}"\n')
        (base/"acl.conf").write_text("rules = "+json.dumps([{"permit":"allow","and":[{"username":"bridge"},{"clientid":bridge_id}],"action":"publish","topics":[UP]},{"permit":"allow","username":"reader","action":"subscribe","topics":[UP]},{"permit":"deny"}]))
        listener=f'listeners.tcp {{ bind = "127.0.0.1:{port}" }}'
        cert=base/"cert.pem"
        if a.transport=="ws":listener=f'listeners.ws {{ bind = "127.0.0.1:{port}/mqtt" }}'
        if a.transport=="tls":
            key=base/"key.pem"
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=localhost","-keyout",str(key),"-out",str(cert)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            listener=f'listeners.ssl {{ bind = "127.0.0.1:{port}"\n keyfile = "{key}"\n certfile = "{cert}"\n verify_peer = false\n fail_if_no_peer_cert = false }}'
        preset="" if a.no_preset else f'preset.session.1 {{ clientid = "{client_id}"\n topic = [{{qos=2, remote_topic="{TOPIC}"}}] }}'
        cfg=f'''system {{ enable_ipc_internal = false }}
mqtt {{ max_packet_size = 1MB\n max_mqueue_len = 65535\n retry_interval = 10s\n batch_resend = true }}
{listener}
auth {{ allow_anonymous = false\n no_match = deny\n deny_action = disconnect\n password = {{include "{base}/pwd.conf"}}\n acl = {{include "{base}/acl.conf"}} }}
sqlite {{ disk_cache_size = 1500000\n mounted_file_path = "{data}/"\n flush_mem_threshold = 1 }}
bridges.mqtt.reconnect_fixture {{
 server = "mqtt-tcp://127.0.0.1:{server.getsockname()[1]}"
 proto_ver = 5
 clientid = "{bridge_id}"
 username = "bridge"
 password = "{pw}"
 keepalive = 30s
 clean_start = false
 conn_properties {{ session_expiry_interval = 1209600\n receive_maximum = 16 }}
 subscription = [{{remote_topic = "{UP}", local_topic = "", qos = 2}}]
 forwards = []
 max_parallel_processes = 8
 max_recv_queue_len = 2048
 max_send_queue_len = 2048
 cache {{ disk_cache_size = 1500000\n mounted_file_path = "{data}/"\n flush_mem_threshold = 1 }}
}}
{preset}
log {{ to = [console], level = warn }}
'''
        (base/"nano.conf").write_text(cfg)
        records=[]
        def connect_reader(events,clean):
            connected=threading.Event();subscribed=threading.Event();unsubscribed=threading.Event()
            cl=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=client_id,protocol=mqtt.MQTTv5,transport="websockets" if a.transport=="ws" else "tcp")
            cl.username_pw_set("reader",pw)
            if a.transport=="tls":cl.tls_set(ca_certs=str(cert));cl.tls_insecure_set(True)
            cl.on_connect=lambda c,u,f,rc,p:connected.set() if rc==0 else None
            cl.on_subscribe=lambda c,u,m,reasons,p:subscribed.set() if reasons[0].value==2 else None
            cl.on_unsubscribe=lambda c,u,m,reasons,p:unsubscribed.set()
            cl.on_message=lambda c,u,m:events.append(int(m.payload))
            prop=Properties(PacketTypes.CONNECT);prop.SessionExpiryInterval=3600;prop.ReceiveMaximum=16
            cl.connect("127.0.0.1",port,30,clean_start=clean,properties=prop);cl.loop_start()
            assert connected.wait(10)
            return cl,subscribed,unsubscribed
        for phase in (["warm","verify"] if a.restart else ["verify"]):
            events=[];cl=None;remote=None
            with (base/(phase+".log")).open("w+b") as log:
                proc=subprocess.Popen([a.binary,"start","--conf",str(base/"nano.conf")],stdout=log,stderr=subprocess.STDOUT,cwd=base)
                try:
                    remote=connect_remote(server)
                    cl,sub,unsub=connect_reader(events,a.clean if phase=="verify" else False)
                    if phase=="warm":
                        cl.subscribe(TOPIC,2);assert sub.wait(10);emit(remote,1);wait_count(events,1);assert events==[1]
                        records.append({"phase":"warm","delivered":1})
                    else:
                        if a.unsubscribe:
                            cl.subscribe(TOPIC,2);assert sub.wait(10);cl.unsubscribe(TOPIC);assert unsub.wait(10);sub.clear()
                        emit(remote,a.count);time.sleep(.5)
                        rows=count_rows(data)
                        assert not events,"must not deliver before an authorized subscribe"
                        cl.subscribe(TOPIC,2);assert sub.wait(10)
                        expect=0 if a.clean or a.no_preset or a.unsubscribe or a.expect_gap else a.count
                        wait_count(events,expect,15);time.sleep(.3)
                        result={"transport":a.transport,"recreated":a.restart,"clean":a.clean,"no_preset":a.no_preset,"unsubscribe":a.unsubscribe,"upstream_complete":a.count,"rows_before_subscription":rows,"delivered":len(events),"unique":len(set(events)),"duplicates":len(events)-len(set(events))}
                        records.append(result);print(json.dumps(records),flush=True)
                        assert rows==expect and len(events)==expect and len(set(events))==expect
                        if expect:assert set(events)==set(range(1,expect+1))
                finally:
                    if cl:cl.disconnect();cl.loop_stop()
                    stop(proc)
                    if remote:remote.close()
                    if proc.returncode not in (0,-15):
                        log.seek(0);print(log.read().decode(errors="replace")[-1500:])
def main():
    p=argparse.ArgumentParser();p.add_argument("binary");p.add_argument("--transport",choices=("tcp","tls","ws"),default="tcp");p.add_argument("--count",type=int,default=100)
    p.add_argument("--restart",action="store_true");p.add_argument("--clean",action="store_true");p.add_argument("--no-preset",action="store_true");p.add_argument("--unsubscribe",action="store_true");p.add_argument("--expect-gap",action="store_true")
    a=p.parse_args();a.binary=str(Path(a.binary).resolve());assert 1<=a.count<=10000
    run(a)
if __name__=="__main__":main()
