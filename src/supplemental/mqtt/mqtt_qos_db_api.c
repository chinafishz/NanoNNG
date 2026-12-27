#include "mqtt_qos_db_api.h"
#ifdef NNG_HAVE_MQTT_BROKER
#include "nng/protocol/mqtt/mqtt_parser.h"
#endif

void
nni_qos_db_set(bool is_sqlite, void *db, uint32_t pipe_id, uint16_t packet_id,
    nng_msg *msg)
{
	if (db == NULL)
		return;
	if (is_sqlite) {
#if defined(NNG_SUPP_SQLITE) && defined(NNG_HAVE_MQTT_BROKER)
		nni_mqtt_qos_db_set((sqlite3 *) (db), pipe_id, packet_id, msg);
		nni_msg_free(msg);
#else
		NNI_ARG_UNUSED(pipe_id);
		NNI_ARG_UNUSED(packet_id);
		NNI_ARG_UNUSED(msg);
#endif
	} else {
		if (db == NULL)
			nni_msg_free(msg);
		if (nni_id_set((nni_id_map *) (db), packet_id, msg) != 0) {
			log_warn("insert QoS msg into hashmap failed! msg lost");
			nni_msg_free(msg);
		}
	}
}

nng_msg *
nni_qos_db_get(bool is_sqlite, void *db, uint32_t pipe_id, uint16_t packet_id)
{
	if (db == NULL)
		return NULL;
	nng_msg *msg = NULL;
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		msg =
		    nni_mqtt_qos_db_get((sqlite3 *) (db), pipe_id, packet_id);
#endif
	} else {
		NNI_ARG_UNUSED(pipe_id);
		msg = nni_id_get((nni_id_map *) (db), packet_id);
	}
	return msg;
}

nng_msg *
nni_qos_db_get_one(
    bool is_sqlite, void *db, uint32_t pipe_id, uint16_t *packet_id)
{
	nng_msg *msg = NULL;
	if (db == NULL)
		return msg;
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		msg = nni_mqtt_qos_db_get_one(
		    (sqlite3 *) (db), pipe_id, (uint16_t *) packet_id);
#endif
	} else {
		NNI_ARG_UNUSED(pipe_id);
		msg = nni_id_get_min((nni_id_map *) (db), packet_id);
	}
	return msg;
}

void
nni_qos_db_remove(
    bool is_sqlite, void *db, uint32_t pipe_id, uint16_t packet_id)
{
	if (db == NULL)
		return;
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove((sqlite3 *) (db), pipe_id, packet_id);
#endif
	} else {
		NNI_ARG_UNUSED(pipe_id);
		nni_id_remove((nni_id_map *) (db), packet_id);
	}
}

void
nni_qos_db_remove_oldest(bool is_sqlite, void *db, uint64_t limit)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_oldest_and_unused((sqlite3 *) (db), limit);
#endif
	} else if (db != NULL) {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(limit);
	}
}

void
nni_qos_db_remove_by_pipe(bool is_sqlite, void *db, uint32_t pipe_id)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_by_pipe((sqlite3 *) (db), pipe_id);
#endif
	} else if (db != NULL) {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(pipe_id);
	}
}

void
nni_qos_db_remove_msg(bool is_sqlite, void *db, nng_msg *msg)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
        // SQLite owns the shared serialized body. This API releases only
        // the decoded in-memory copy; deleting/replacing the exact mapping
        // performs reference-aware GC via a trigger in the same transaction.
        nni_msg_free(MQTT_DB_GET_MSG_POINTER(msg));
#endif
	} else if (db != NULL) {
		NNI_ARG_UNUSED(db);
		nni_msg_free(msg);
	}
}

void
nni_qos_db_remove_unused_msg(bool is_sqlite, void *db)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_unused_msg((sqlite3 *) (db));
#endif
	} else if (db != NULL) {
		NNI_ARG_UNUSED(db);
	}
}

void
nni_qos_db_remove_all_msg(bool is_sqlite, void *db, nni_idhash_cb cb)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_all_msg((sqlite3 *) (db));
#endif
	} else if (db != NULL) {
		nni_id_map_foreach((nni_id_map *) (db), cb);
	}
}

void
nni_qos_db_reset_pipe(bool is_sqlite, void *db)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_update_all_pipe((sqlite3 *) (db), 0);
#endif
	} else if (db != NULL) {
		NNI_ARG_UNUSED(db);
	}
}

void
nni_qos_db_set_pipe(
    bool is_sqlite, void *db, uint32_t pipe_id, const char *client_id)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_set_pipe((sqlite3 *) db, pipe_id, client_id);
#endif
	} else {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(pipe_id);
		NNI_ARG_UNUSED(client_id);
	}
}

void
nni_qos_db_remove_pipe(bool is_sqlite, void *db, uint32_t pipe_id)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_pipe((sqlite3 *) db, pipe_id);
#endif
	} else {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(pipe_id);
	}
}

int
nni_qos_db_set_client_msg(bool is_sqlite, void *db, uint32_t pipe_id,
    uint16_t packet_id, nng_msg *msg, int info_id,
    uint8_t proto_ver)
{
	int rv = 0;
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		rv = nni_mqtt_qos_db_set_client_msg((sqlite3 *) db, pipe_id,
		    packet_id, msg, info_id, proto_ver);
#endif
	} else if (db != NULL) {
		rv = nni_id_set((nni_id_map *) db, packet_id, msg);
		NNI_ARG_UNUSED(pipe_id);
		NNI_ARG_UNUSED(info_id);
	}
	NNI_ARG_UNUSED(proto_ver);
	return rv;
}

nng_msg *
nni_qos_db_get_client_msg(bool is_sqlite, void *db, uint32_t pipe_id,
    uint16_t packet_id, const char *config_name)
{
	nng_msg *msg = NULL;
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		msg = nni_mqtt_qos_db_get_client_msg(
		    (sqlite3 *) db, pipe_id, packet_id, config_name);
#endif
	} else if (db != NULL) {
		msg = nni_id_get((nni_id_map *) db, packet_id);
		NNI_ARG_UNUSED(pipe_id);
		NNI_ARG_UNUSED(config_name);
	}
	return msg;
}

void
nni_qos_db_remove_client_msg(
    bool is_sqlite, void *db, uint32_t pipe_id, uint16_t packet_id, const char *config_name)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_client_msg(
		    (sqlite3 *) db, pipe_id, packet_id, config_name);
#endif
	} else if (db != NULL) {
		nni_id_remove((nni_id_map *) db, packet_id);
		NNI_ARG_UNUSED(pipe_id);
		NNI_ARG_UNUSED(config_name);
	}
}

void
nni_qos_db_remove_oldest_client_msg(
    bool is_sqlite, void *db, uint64_t limit, int info_id)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_oldest_client_msg(
		    (sqlite3 *) (db), limit, info_id);
#endif
	} else {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(limit);
		NNI_ARG_UNUSED(info_id);
	}
}

void
nni_qos_db_remove_client_msg_by_id(bool is_sqlite, void *db, uint64_t row_id)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_remove_client_msg_by_id(
		    (sqlite3 *) db, row_id);
#endif
	} else {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(row_id);
	}
}

nng_msg *
nni_qos_db_get_one_client_msg(bool is_sqlite, void *db, uint64_t *row_id,
    uint16_t *packet_id, const char *config_name)
{
	nng_msg *msg = NULL;
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		msg = nni_mqtt_qos_db_get_one_client_msg(
		    (sqlite3 *) db, row_id, packet_id, config_name);
#endif
	} else if (db != NULL) {
		NNI_ARG_UNUSED(row_id);
		NNI_ARG_UNUSED(config_name);
		msg = nni_id_get_min((nni_id_map *) db, packet_id);
	}
	return msg;
}

void
nni_qos_db_reset_client_msg_pipe_id(
    bool is_sqlite, void *db, const char *config_name)
{
	if (is_sqlite) {
#ifdef NNG_SUPP_SQLITE
		nni_mqtt_qos_db_reset_client_msg_pipe_id(
		    (sqlite3 *) db, config_name);
#endif
	} else {
		NNI_ARG_UNUSED(db);
		NNI_ARG_UNUSED(config_name);
	}
}


int
nni_qos_db_queue_wire(void *db,uint32_t pipe_id,nni_msg *msg,uint16_t claimed,
    uint8_t qos,nni_iov *iov,int n,uint64_t limit)
{
#if defined(NNG_SUPP_SQLITE) && defined(NNG_HAVE_MQTT_BROKER)
    nni_msg *wire=NULL;
    if(nni_msg_alloc(&wire,0)!=0)return NNG_ENOMEM;
    for(int i=0;i<n;i++) {
        if(nni_msg_append(wire,iov[i].iov_buf,iov[i].iov_len)!=0){
            nni_msg_free(wire);return NNG_ENOMEM;
        }
    }
    int rc=claimed ? nni_mqtt_qos_db_encode_claim(db,pipe_id,claimed,qos,nni_msg_body(wire),nni_msg_len(wire)):
        nni_mqtt_qos_db_enqueue_limited(db,pipe_id,msg,qos,nni_msg_body(wire),nni_msg_len(wire),limit);
    nni_msg_free(wire);
    return rc==0?0:NNG_ESTATE;
#else
    return NNG_ENOTSUP;
#endif
}

int
nni_qos_db_queue_original(void *db,uint32_t pipe_id,nni_msg *msg,uint8_t qos,uint64_t limit)
{
#if defined(NNG_SUPP_SQLITE) && defined(NNG_HAVE_MQTT_BROKER)
    return nni_mqtt_qos_db_enqueue_limited(db,pipe_id,msg,qos,NULL,0,limit)==0?0:NNG_ESTATE;
#else
    return NNG_ENOTSUP;
#endif
}

int
nni_qos_db_claim_wire(void *db,uint32_t pipe_id,bool subscribed,nmq_req *req)
{
#if defined(NNG_SUPP_SQLITE) && defined(NNG_HAVE_MQTT_BROKER)
    bool raw;
    int rc=nni_mqtt_qos_db_claim(db,pipe_id,subscribed,&req->packet_id,&req->msg,&raw);
    req->preserve_header=true;
    if(rc!=0 && rc!=SQLITE_NOTFOUND && rc!=SQLITE_FULL)log_error("Durable MQTT5 queue claim failed: %d",rc);
    return rc==0?0:(rc==SQLITE_NOTFOUND||rc==SQLITE_FULL?NNG_ENOENT:NNG_ESTATE);
#else
    return NNG_ENOTSUP;
#endif
}

int
nni_qos_db_ack_wire(void *db,uint32_t pipe_id,uint16_t pid,uint8_t type,uint8_t reason)
{
#if defined(NNG_SUPP_SQLITE) && defined(NNG_HAVE_MQTT_BROKER)
    return nni_mqtt_qos_db_delivery_ack(db,pipe_id,pid,type,reason);
#else
    return -1;
#endif
}
