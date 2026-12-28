#include <nng/nng.h>
#include <nng/mqtt/mqtt_client.h>
#include <nng/supplemental/nanolib/log.h>
#include <nng/supplemental/util/platform.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static void ck(int code){if(code){fprintf(stderr,"err %s\n",nng_strerror(code));exit(2);}}
int main(int argc,char **argv){
 if(argc!=4)return 2;
 nng_socket s; nng_dialer d; nng_msg *m; int count=0, limit=atoi(argv[3]); if(limit<1||limit>10000)return 2; int *seen=calloc((size_t)limit+1,sizeof(int)); if(!seen)return 2;
 log_set_level(NNG_LOG_WARN);log_add_console(NNG_LOG_WARN,NULL);
 ck(nng_mqttv5_client_open(&s)); ck(nng_dialer_create(&d,s,argv[1]));
 ck(nng_mqtt_msg_alloc(&m,0)); nng_mqtt_msg_set_packet_type(m,NNG_MQTT_CONNECT);
 nng_mqtt_msg_set_connect_proto_version(m,5); nng_mqtt_msg_set_connect_client_id(m,"bridge-probe");
 nng_mqtt_msg_set_connect_keep_alive(m,60); nng_mqtt_msg_set_connect_clean_session(m,false);
 property *p=mqtt_property_alloc(); mqtt_property_append(p,mqtt_property_set_value_u16(RECEIVE_MAXIMUM,16));
 mqtt_property_append(p,mqtt_property_set_value_u32(SESSION_EXPIRY_INTERVAL,3600)); nng_mqtt_msg_set_connect_property(m,p);
 ck(nng_dialer_set_ptr(d,NNG_OPT_MQTT_CONNMSG,m)); ck(nng_socket_set_ptr(s,NNG_OPT_MQTT_CONNMSG,m));
 ck(nng_socket_set_ms(s,NNG_OPT_RECVTIMEO,2000)); ck(nng_dialer_start(d,0));
 // CONNACK is delivered to upper layer with broker mode. Don't drain publications
 // until the explicitly bounded stall has completed.
 nng_msleep(atoi(argv[2]));
 for(;;){nng_msg *x=NULL;int rv=nng_recvmsg(s,&x,0);if(rv==NNG_ETIMEDOUT)break;ck(rv);
 if(nng_mqtt_msg_get_packet_type(x)==NNG_MQTT_PUBLISH){uint32_t n; const uint8_t *v=nng_mqtt_msg_get_publish_payload(x,&n);char buf[32]={0};
 if(n>31)return 3;memcpy(buf,v,n);int seq=atoi(buf);if(seq<1||seq>limit)return 4;seen[seq]++;count++;printf("EVENT %d\n",seq);fflush(stdout);}
 nng_msg_free(x);if(count==limit)break;}
 printf("received=%d missing=",count);for(int i=1;i<=limit;i++)if(!seen[i])printf("%d,",i);printf("\n");fflush(stdout);
 nng_close(s);free(seen);return 0;
}
