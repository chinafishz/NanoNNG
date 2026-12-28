# MQTT client receive queue backpressure regression
The TCP/TLS client protocol reads another frame after accepting the current
frame only when the fixed receive message queue has room. A consumer dequeue
resumes the one pending transport receive under the socket mutex. Keepalive
does not classify an intentionally paused receive as peer timeout.

This guards the observed overflow path (PUBCOMP sent, then completed QoS2
publication discarded from a full queue). It does not add persistent inbound
client delivery state across process crashes and is not full bridge durability.

Build the broker-enabled static NNG library with MQTT client and optional
SQLite/TLS as in the existing broker build. Compile recv.c against its include
and static library and normal link dependencies. Run the loopback regression:
```
python3 run.py ./recv --expect-gap # old library only
python3 run.py ./recv
python3 run.py ./recv --count 1000 --window 16
python3 run.py ./recv --count 1000 --window 16 --qos 1
python3 run.py ./recv --count 1000 --window 16 --hold-ms 0
```
The fixture advertises Receive Maximum 16 and never exceeds it. The old
library acknowledged 100/100, but delivered 63 (CONNACK occupies one slot),
37 queue-full drops. Patched library delivered 100/100 and 1000/1000
on the listed held and unheld cases, with zero duplicates. A real local
NanoMQ bridge with the patched library, simulated upstream TCP server and
Paho QoS2 downstream received 1000/1000 distinct messages. These findings
are not a substitute for EMQX/NanoMQ restart acceptance.
