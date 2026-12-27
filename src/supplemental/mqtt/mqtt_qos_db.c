#include "nng/nng.h"
#include "mqtt_qos_db.h"
#include "nng/supplemental/nanolib/log.h"
#include "core/nng_impl.h"
#include "nng/protocol/mqtt/mqtt_parser.h"
#include "nng/supplemental/sqlite/sqlite3.h"
#include "nng/supplemental/nanolib/cvector.h"
#include "supplemental/mqtt/mqtt_msg.h"
#include <string.h>
#include <stdlib.h>
#include <time.h>

#define table_main "t_main"
#define table_msg "t_msg"
#define table_pipe_client "t_pipe_client"
#define table_client_msg "t_client_msg"
#define table_client_offline_msg "t_client_offline_msg"
#define table_client_info "t_client_info"
#define table_retain "t_retain"

static uint8_t *nni_msg_serialize(nni_msg *msg, size_t *out_len);
static nni_msg *nni_msg_deserialize(uint8_t *bytes, size_t len);
static uint8_t *nni_mqtt_msg_serialize(
    nni_msg *msg, size_t *out_len, uint8_t proto_ver);
static nni_msg *nni_mqtt_msg_deserialize(
    uint8_t *bytes, size_t len, bool aio_available, uint8_t proto_ver);
static int      create_msg_table(sqlite3 *db);
static int      create_pipe_client_table(sqlite3 *db);
static int      create_main_table(sqlite3 *db);
static int      create_client_msg_table(sqlite3 *db);
static int      create_client_offline_msg_table(sqlite3 *db);
static int      create_client_info_table(sqlite3 *db);
static int      create_retain_msg_table(sqlite3 *db);
static char *   get_db_path(
       char *dest_path, const char *user_path, const char *db_name);
static void    set_db_pragma(sqlite3 *db);
static void    remove_oldest_client_msg(sqlite3 *db, const char *table_name,
       uint64_t limit, int info_id);
static int64_t get_id_by_client_id(sqlite3 *db, const char *client_id);
static int set_main(sqlite3 *db, uint32_t pipe_id, uint16_t packet_id,
    uint8_t qos, nni_msg *msg, bool append, uint8_t wire_qos, const void *wire, size_t wire_len, uint64_t limit);

static int
create_client_msg_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_client_msg ""
	             " (id INTEGER PRIMARY KEY AUTOINCREMENT, "
	             "  packet_id INTEGER NOT NULL, "
	             "  pipe_id INTEGER NOT NULL, "
	             "  data BLOB, "
	             "  info_id INTEGER NOT NULL,"
				 "  proto_ver TINYINT DEFAULT 4,"
	             "  ts DATETIME DEFAULT CURRENT_TIMESTAMP );"
	             "CREATE INDEX IF NOT EXISTS idx_client_msg_lookup ON " table_client_msg " (info_id, pipe_id, packet_id);"
	             "CREATE INDEX IF NOT EXISTS idx_client_msg_evict ON " table_client_msg " (info_id, id DESC);";

	return sqlite3_exec(db, sql, 0, 0, 0);
}

static int
create_client_offline_msg_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_client_offline_msg ""
	             " (id INTEGER PRIMARY KEY AUTOINCREMENT, "
	             "  data BLOB, "
	             "  info_id INTEGER NOT NULL, "
				 "  proto_ver TINYINT DEFAULT 4, "
	             "  ts DATETIME DEFAULT CURRENT_TIMESTAMP );"
	             "CREATE INDEX IF NOT EXISTS idx_offline_msg_evict ON " table_client_offline_msg " (info_id, id DESC);";

	return sqlite3_exec(db, sql, 0, 0, 0);
}

static int
create_client_info_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_client_info ""
	             " (id INTEGER PRIMARY KEY AUTOINCREMENT, "
	             "  config_name TEXT NOT NULL UNIQUE, "
	             "  client_id TEXT , "
	             "  proto_name TEXT , "
	             "  proto_ver TINY INT , "
	             "  ts DATETIME DEFAULT CURRENT_TIMESTAMP )";

	return sqlite3_exec(db, sql, 0, 0, 0);
}

static int
create_msg_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_msg ""
	             " (id INTEGER PRIMARY KEY AUTOINCREMENT, "
	             "  data BLOB)";

	return sqlite3_exec(db, sql, 0, 0, 0);
}

static int
create_pipe_client_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_pipe_client ""
	             "(id INTEGER PRIMARY KEY  AUTOINCREMENT, "
	             " pipe_id    INTEGER NOT NULL, "
	             " client_id  TEXT NOT NULL)";
	return sqlite3_exec(db, sql, 0, 0, 0);
}

static int
create_main_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_main ""
	             "(id INTEGER PRIMARY KEY  AUTOINCREMENT,"
	             " p_id INTEGER NOT NULL, "
	             " packet_id INTEGER NOT NULL, "
	             " qos  TINYINT NOT NULL , "
	             " m_id INTEGER NOT NULL , "
	             " ts DATETIME DEFAULT CURRENT_TIMESTAMP, "
                     " stage INTEGER NOT NULL DEFAULT 0, active INTEGER NOT NULL DEFAULT 0, "
                     " wire_qos INTEGER NOT NULL DEFAULT 0, wire BLOB, expires_at INTEGER "
	             " );"
                     "CREATE INDEX IF NOT EXISTS idx_qos_main_mid ON " table_main " (m_id);"
                     "CREATE INDEX IF NOT EXISTS idx_qos_main_packet ON " table_main " (p_id, packet_id);"
                     // The message blob belongs to all referencing sessions. Retire
                     // it only when the last mapping is deleted or replaced.
                     "CREATE TRIGGER IF NOT EXISTS qos_main_retire_delete AFTER DELETE ON " table_main
                     " WHEN OLD.m_id > 0 BEGIN DELETE FROM " table_msg
                     " WHERE id = OLD.m_id AND NOT EXISTS (SELECT 1 FROM " table_main
                     " WHERE m_id = OLD.m_id); END;"
                     "CREATE TRIGGER IF NOT EXISTS qos_main_retire_update AFTER UPDATE OF m_id ON " table_main
                     " WHEN OLD.m_id > 0 AND OLD.m_id <> NEW.m_id BEGIN DELETE FROM " table_msg
                     " WHERE id = OLD.m_id AND NOT EXISTS (SELECT 1 FROM " table_main
                     " WHERE m_id = OLD.m_id); END;"
                     // Retain the invariant even if a session is deleted
                     // without going through the normal expiry cleanup.
                     "CREATE TRIGGER IF NOT EXISTS qos_pipe_retire_delete AFTER DELETE ON " table_pipe_client
                     " BEGIN DELETE FROM " table_main " WHERE p_id = OLD.id; END;"
                     "CREATE TRIGGER IF NOT EXISTS qos_msg_keep_referenced BEFORE DELETE ON " table_msg
                     " WHEN EXISTS (SELECT 1 FROM " table_main " WHERE m_id = OLD.id)"
                     " BEGIN SELECT RAISE(ABORT, 'QoS body still referenced'); END;";

	return sqlite3_exec(db, sql, 0, 0, 0);
}

static int
ensure_delivery_schema(sqlite3 *db)
{
    sqlite3_stmt *st = NULL;
    bool stage = false;
    int rc = sqlite3_prepare_v2(db, "PRAGMA table_info(t_main)", -1, &st, NULL);
    if (rc != SQLITE_OK) return rc;
    while ((rc = sqlite3_step(st)) == SQLITE_ROW)
        if (strcmp((const char *)sqlite3_column_text(st,1), "stage") == 0) stage = true;
    sqlite3_finalize(st); st = NULL;
    if (rc != SQLITE_DONE) return rc;
    if (!stage) {
        rc = sqlite3_prepare_v2(db, "SELECT 1 FROM t_main WHERE m_id>0 LIMIT 1", -1, &st, NULL);
        if (rc == SQLITE_OK) rc = sqlite3_step(st);
        sqlite3_finalize(st);
        if (rc == SQLITE_ROW) {
            log_error("Legacy nonempty QoS queue has no delivery phase; drain it with the old broker before upgrade");
            return SQLITE_MISMATCH;
        }
        if (rc != SQLITE_DONE) return rc;
        rc = sqlite3_exec(db, "BEGIN IMMEDIATE;"
            "ALTER TABLE t_main ADD COLUMN stage INTEGER NOT NULL DEFAULT 0;"
            "ALTER TABLE t_main ADD COLUMN active INTEGER NOT NULL DEFAULT 0;"
            "ALTER TABLE t_main ADD COLUMN wire_qos INTEGER NOT NULL DEFAULT 0;"
            "ALTER TABLE t_main ADD COLUMN wire BLOB;"
            "ALTER TABLE t_main ADD COLUMN expires_at INTEGER;COMMIT;", NULL,NULL,NULL);
        if (rc != SQLITE_OK) { sqlite3_exec(db,"ROLLBACK;",NULL,NULL,NULL); return rc; }
    }
    return sqlite3_exec(db,"CREATE INDEX IF NOT EXISTS idx_qos_pending ON t_main(p_id,active,id);",NULL,NULL,NULL);
}

static int
create_retain_msg_table(sqlite3 *db)
{
	char sql[] = "CREATE TABLE IF NOT EXISTS " table_retain ""
	             "(topic TEXT PRIMARY KEY NOT NULL, "
				 "proto_ver TINYINT NOT NULL, "
	             "msg BLOB)";

	return sqlite3_exec(db, sql, 0, 0, 0);
}

static void
set_db_pragma(sqlite3 *db)
{
	sqlite3_exec(db, "PRAGMA journal_mode=WAL", NULL, 0, 0);
	sqlite3_exec(db, "PRAGMA synchronous=NORMAL", NULL, 0, 0);
	sqlite3_exec(db, "PRAGMA wal_autocheckpoint", NULL, 0, 0);
}

static char *
get_db_path(char *dest_path, const char *user_path, const char *db_name)
{
	if (user_path == NULL) {
		char pwd[512] = { 0 };
		if (nni_plat_getcwd(pwd, sizeof(pwd)) != NULL) {
			sprintf(dest_path, "%s/%s", pwd, db_name);
		} else {
			return NULL;
		}
	} else {
		if (user_path[strlen(user_path) - 1] == '/') {
			sprintf(dest_path, "%s%s", user_path, db_name);
		} else {
			sprintf(dest_path, "%s/%s", user_path, db_name);
		}
	}

	return dest_path;
}

void
nni_mqtt_qos_db_init(sqlite3 **db, const char *user_path, const char *db_name, bool is_broker)
{
	char db_path[1024] = { 0 };

	int rv = 0;

	if (NULL != get_db_path(db_path, user_path, db_name) &&
	    ((rv = sqlite3_open_v2(db_path, db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, NULL)) != 0)) {
		nni_panic("Can't open database %s: %s\n", db_path,
		    sqlite3_errmsg(*db));
		return;
	}
	set_db_pragma(*db);
	if (is_broker) {
        if (sqlite3_exec(*db,"PRAGMA synchronous=FULL;",NULL,NULL,NULL)!=SQLITE_OK) {
            nni_panic("Cannot enable broker durable commit sync");
            return;
        }
		if (create_msg_table(*db) != 0) {
			return;
		}
		if (create_pipe_client_table(*db) != 0) {
			return;
		}
		if (create_main_table(*db) != 0 || ensure_delivery_schema(*db) != SQLITE_OK) {
			nni_panic("Cannot initialize broker QoS reference cleanup: %s", sqlite3_errmsg(*db));
			return;
		}
		if (create_retain_msg_table(*db) != 0) {
			return;
		}
	} else {
		if (create_client_msg_table(*db) != 0) {
			return;
		}
		if (create_client_offline_msg_table(*db) != 0) {
			return;
		}
		if (create_client_info_table(*db) != 0) {
			return;
		}
	}
}

void
nni_mqtt_qos_db_close(sqlite3 *db)
{
	sqlite3_close(db);
}

static int64_t
get_id_by_client_id(sqlite3 *db, const char *client_id)
{
	int64_t       id = 0;
	sqlite3_stmt *stmt;
	char          sql[] =
	    "SELECT id FROM " table_pipe_client " WHERE client_id = ?";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_text(
	    stmt, 1, client_id, strlen(client_id), SQLITE_TRANSIENT);
	if (SQLITE_ROW == sqlite3_step(stmt)) {
		id = sqlite3_column_int64(stmt, 0);
	}

	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
	return id;
}


void
nni_mqtt_qos_db_remove_oldest(sqlite3 *db, uint64_t limit)
{
	nni_mqtt_qos_db_remove_oldest_and_unused(db, limit);
}

void
nni_mqtt_qos_db_insert_pipe(
    sqlite3 *db, uint32_t pipe_id, const char *client_id)
{
	sqlite3_stmt *stmt;
	char *        sql = "INSERT INTO " table_pipe_client ""
	            " (pipe_id, client_id) VALUES (?, ?)";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_bind_text(
	    stmt, 2, client_id, strlen(client_id), SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_remove_pipe(sqlite3 *db, uint32_t pipe_id)
{
	sqlite3_stmt *stmt;
	char *        sql = "DELETE FROM " table_pipe_client ""
	            " where pipe_id = ?";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_update_pipe_by_clientid(
    sqlite3 *db, uint32_t pipe_id, const char *client_id)
{
	sqlite3_stmt *stmt;
	char *        sql = "UPDATE " table_pipe_client " SET pipe_id = ?"
	            " where client_id = ?";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_bind_text(
	    stmt, 2, client_id, strlen(client_id), SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

static int
delivery_exec_client(sqlite3 *db,const char *sql,const char *client_id)
{
    sqlite3_stmt *st=NULL; int rc;
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    rc=sqlite3_prepare_v2(db,sql,-1,&st,NULL);
    if(rc==SQLITE_OK) rc=sqlite3_bind_text(st,1,client_id,-1,SQLITE_TRANSIENT);
    if(rc==SQLITE_OK) rc=sqlite3_step(st);
    sqlite3_finalize(st);
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    return rc;
}

bool
nni_mqtt_qos_db_has_inflight(sqlite3 *db,const char *client_id)
{
    return delivery_exec_client(db,"SELECT 1 FROM t_main WHERE stage>0 AND p_id IN (SELECT id FROM t_pipe_client WHERE client_id=?) LIMIT 1",client_id)==SQLITE_ROW;
}

void
nni_mqtt_qos_db_clean_client(sqlite3 *db,const char *client_id)
{
    if (delivery_exec_client(db,"DELETE FROM t_main WHERE p_id IN (SELECT id FROM t_pipe_client WHERE client_id=?)",client_id)!=SQLITE_DONE)
        log_error("Cannot clear previous MQTT session");
}

void
nni_mqtt_qos_db_set_pipe(sqlite3 *db, uint32_t pipe_id, const char *client_id)
{
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
	int64_t id = get_id_by_client_id(db, client_id);
	if (id == 0) {
		nni_mqtt_qos_db_insert_pipe(db, pipe_id, client_id);
	} else {
		// TODO: now clientid always match with pipe_id
		nni_mqtt_qos_db_update_pipe_by_clientid(
		    db, pipe_id, client_id);
	}
    if (delivery_exec_client(db,"UPDATE t_main SET active=0 WHERE p_id IN (SELECT id FROM t_pipe_client WHERE client_id=?)",client_id)!=SQLITE_DONE)
        log_error("Cannot reset MQTT live delivery markers");
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_update_all_pipe(sqlite3 *db, uint32_t pipe_id)
{
	sqlite3_stmt *stmt;
	char *        sql = "UPDATE " table_pipe_client " SET pipe_id = ?"
	            " where id > 0";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_remove_msg(sqlite3 *db, nni_msg *msg)
{
	sqlite3_stmt *stmt;
	char *        sql = "DELETE FROM " table_msg " WHERE data = ? AND NOT EXISTS (SELECT 1 FROM " table_main " WHERE m_id = " table_msg ".id)";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	size_t   len  = 0;
	uint8_t *blob = nni_msg_serialize(msg, &len);
	sqlite3_bind_blob64(stmt, 1, blob, len, SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	nng_free(blob, len);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_remove_all_msg(sqlite3 *db)
{
	char *sql = "UPDATE " table_main " SET m_id = 0 WHERE m_id > 0;"
	            "DELETE FROM " table_msg " WHERE id > 0;";
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_exec(db, sql, 0, 0, NULL);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_check_remove_msg(sqlite3 *db, nni_msg *msg)
{
    nni_mqtt_qos_db_remove_msg(db, msg);
}

void
nni_mqtt_qos_db_remove_unused_msg(sqlite3 *db)
{
	sqlite3_stmt *stmt;
	// remove the msg if it was not referenced by table `t_main`
	char sql[] = { "DELETE FROM " table_msg
		       " WHERE NOT EXISTS (SELECT 1 FROM " table_main
		       " WHERE m_id = " table_msg ".id AND m_id > 0)" };

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_remove_oldest_and_unused(sqlite3 *db, uint64_t limit)
{
	char sql[512] = { 0 };
	int  rc;

	snprintf(sql, 512,
	    "DELETE FROM " table_main
	    " WHERE wire_qos=0 AND stage=0 AND id NOT IN ( SELECT id FROM " table_main " WHERE wire_qos=0 AND stage=0 ORDER BY"
	    " ts DESC LIMIT %llu);"
	    "DELETE FROM " table_msg
	    " WHERE NOT EXISTS (SELECT 1 FROM " table_main
	    " WHERE m_id = " table_msg ".id AND m_id > 0);",
	    (unsigned long long) limit);

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);

	rc = sqlite3_exec(db, sql, 0, 0, 0);

	if (rc != SQLITE_OK) {
		log_error("Failed execute sql to remove oldest and unused: %s",
		    sqlite3_errmsg(db));
		sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
		sqlite3_mutex_leave(sqlite3_db_mutex(db));
		return;
	}

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_set(
    sqlite3 *db, uint32_t pipe_id, uint16_t packet_id, nni_msg *msg)
{
	uint8_t  qos = MQTT_DB_GET_QOS_BITS(msg);
	nni_msg *m   = MQTT_DB_GET_MSG_POINTER(msg);
	(void) set_main(db, pipe_id, packet_id, qos, m, false, 0, NULL, 0, UINT64_MAX);
}


/* Locate the four-byte Message Expiry value in a bounded PUBLISH body.
 * Only legal MQTT5 PUBLISH properties are accepted. Return SIZE_MAX if
 * absent or malformed. Header and packet ID are handled by the caller. */
static bool
delivery_vint(const uint8_t *buf,size_t len,size_t *off,uint32_t *val)
{
    *val=0;
    for(unsigned i=0;i<4;i++){
        if(*off>=len)return false;
        uint8_t b=buf[(*off)++];
        *val|=(uint32_t)(b&127)<<(7*i);
        if(!(b&128))return true;
    }
    return false;
}
static size_t
delivery_expiry_pos(const uint8_t *body,size_t len,uint8_t qos)
{
    if(len<2)return SIZE_MAX;
    size_t off=2+((size_t)body[0]<<8)+body[1]+(qos?2:0);
    uint32_t props;
    if(off>len || !delivery_vint(body,len,&off,&props) || props>len-off)return SIZE_MAX;
    size_t end=off+props;
    while(off<end){
        uint8_t type=body[off++];
        size_t n=0;
        switch(type){
        case 0x01: n=1;break;
        case 0x02: return end-off>=4?off:SIZE_MAX;
        case 0x23: n=2;break;
        case 0x03:case 0x08:case 0x09:case 0x26:
            for(unsigned i=0;i<(type==0x26?2u:1u);i++){
                if(end-off<2)return SIZE_MAX;
                n=2+((size_t)body[off]<<8)+body[off+1];
                if(n>end-off)return SIZE_MAX;
                off+=n;
            }
            continue;
        case 0x0b: {uint32_t unused;if(!delivery_vint(body,end,&off,&unused))return SIZE_MAX;continue;}
        default:return SIZE_MAX;
        }
        if(n>end-off)return SIZE_MAX;
        off+=n;
    }
    return SIZE_MAX;
}
static size_t
delivery_wire_body(const uint8_t *wire,size_t len)
{
    if(len<2 || (wire[0]&0xf0)!=CMD_PUBLISH)return SIZE_MAX;
    size_t off=1;uint32_t rem;
    if(!delivery_vint(wire,len,&off,&rem) || rem!=len-off)return SIZE_MAX;
    return off;
}
static int64_t
delivery_expiration(nni_msg *msg,const void *wire,size_t len)
{
    const uint8_t *body;size_t n,off=0;uint8_t qos;
    if(wire){
        const uint8_t *b=wire;off=delivery_wire_body(b,len);
        if(off==SIZE_MAX)return -1;
        body=b+off;n=len-off;qos=(b[0]&6)>>1;
    }else{
        if(nni_msg_cmd_type(msg)!=CMD_PUBLISH_V5)return -1;
        body=nni_msg_body(msg);n=nni_msg_len(msg);qos=nni_msg_get_pub_qos(msg);
    }
    size_t pos=delivery_expiry_pos(body,n,qos);
    if(pos==SIZE_MAX)return -1;
    uint32_t ttl;NNI_GET32(body+pos,ttl);
    return (int64_t)time(NULL)+ttl;
}
static void
delivery_reduce_expiry(uint8_t *body,size_t len,uint8_t qos,int64_t expires)
{
    if(expires<0)return;
    size_t pos=delivery_expiry_pos(body,len,qos);
    if(pos==SIZE_MAX)return;
    int64_t remain=expires-(int64_t)time(NULL);
    uint32_t ttl=remain>0?(remain>UINT32_MAX?UINT32_MAX:(uint32_t)remain):0;
    uint32_t old;NNI_GET32(body+pos,old);
    if(ttl>old)ttl=old; // do not extend expiry on clock correction
    NNI_PUT32(body+pos,ttl);
}

// Serialize a complete mapping write with the connection mutex. The same
// connection is shared by the broker pipes; SQLite's per-call mutex alone
// does not protect a multi-statement transaction.
static int
set_main(sqlite3 *db, uint32_t pipe_id, uint16_t packet_id, uint8_t qos,
    nni_msg *msg, bool append, uint8_t wire_qos, const void *wire, size_t wire_len, uint64_t limit)
{
    size_t len = 0;
    uint8_t *blob = nni_msg_serialize(msg, &len);
    sqlite3_stmt *stmt = NULL;
    int64_t p_id = 0, msg_id = 0;
    int rc = SQLITE_ERROR;
    bool in_tx = false;
    if (blob == NULL) {
        log_error("Cannot serialize QoS message for durable queue");
        return SQLITE_NOMEM;
    }

    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    if ((rc = sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL)) != SQLITE_OK)
        goto done;
    in_tx = true;

#define QOS_SQL(call) do { if ((rc = (call)) != SQLITE_OK) goto done; } while (0)
#define QOS_FINALIZE() do { rc = sqlite3_finalize(stmt); stmt = NULL; if (rc != SQLITE_OK) goto done; } while (0)
#define QOS_WRITE() do { if ((rc = sqlite3_step(stmt)) != SQLITE_DONE) goto done; QOS_FINALIZE(); } while (0)
    QOS_SQL(sqlite3_prepare_v2(db, "SELECT id FROM " table_pipe_client
        " WHERE pipe_id = ? LIMIT 1", -1, &stmt, NULL));
    QOS_SQL(sqlite3_bind_int64(stmt, 1, pipe_id));
    rc = sqlite3_step(stmt);
    if (rc != SQLITE_ROW) goto done;
    p_id = sqlite3_column_int64(stmt, 0);
    QOS_FINALIZE();

    if (append && limit < INT64_MAX) {
        QOS_SQL(sqlite3_prepare_v2(db, "SELECT count(*) FROM t_main WHERE m_id>0", -1, &stmt, NULL));
        rc=sqlite3_step(stmt);
        if(rc!=SQLITE_ROW)goto done;
        uint64_t used=sqlite3_column_int64(stmt,0);
        QOS_FINALIZE();
        if(used>=limit){rc=SQLITE_FULL;goto done;}
    }
    QOS_SQL(sqlite3_prepare_v2(db, "SELECT id FROM " table_msg
        " WHERE data = ? LIMIT 1", -1, &stmt, NULL));
    QOS_SQL(sqlite3_bind_blob64(stmt, 1, blob, len, SQLITE_STATIC));
    rc = sqlite3_step(stmt);
    if (rc == SQLITE_ROW) msg_id = sqlite3_column_int64(stmt, 0);
    else if (rc != SQLITE_DONE) goto done;
    QOS_FINALIZE();
    if (msg_id == 0) {
        QOS_SQL(sqlite3_prepare_v2(db, "INSERT INTO " table_msg
            " (data) VALUES (?)", -1, &stmt, NULL));
        QOS_SQL(sqlite3_bind_blob64(stmt, 1, blob, len, SQLITE_STATIC));
        QOS_WRITE();
        msg_id = sqlite3_last_insert_rowid(db);
    }

    // UPDATE fires the reference-safe GC trigger only for a replaced body.
    // If no mapping exists, insert one while still holding the transaction.
    if (!append) {
        QOS_SQL(sqlite3_prepare_v2(db, "UPDATE " table_main
            " SET qos = ?, m_id = ? WHERE p_id = ? AND packet_id = ?",
            -1, &stmt, NULL));
        QOS_SQL(sqlite3_bind_int(stmt, 1, qos));
        QOS_SQL(sqlite3_bind_int64(stmt, 2, msg_id));
        QOS_SQL(sqlite3_bind_int64(stmt, 3, p_id));
        QOS_SQL(sqlite3_bind_int(stmt, 4, packet_id));
        QOS_WRITE();
    }
    if (append || sqlite3_changes(db) == 0) {
        QOS_SQL(sqlite3_prepare_v2(db, "INSERT INTO " table_main
            " (p_id, packet_id, qos, m_id, wire_qos, wire, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            -1, &stmt, NULL));
        QOS_SQL(sqlite3_bind_int64(stmt, 1, p_id));
        QOS_SQL(sqlite3_bind_int(stmt, 2, packet_id));
        QOS_SQL(sqlite3_bind_int(stmt, 3, qos));
        QOS_SQL(sqlite3_bind_int64(stmt, 4, msg_id));
        QOS_SQL(sqlite3_bind_int(stmt, 5, wire_qos));
        if (wire != NULL) QOS_SQL(sqlite3_bind_blob64(stmt, 6, wire, wire_len, SQLITE_STATIC));
        else QOS_SQL(sqlite3_bind_null(stmt, 6));
        int64_t expires=append?delivery_expiration(msg,wire,wire_len):-1;
        if(expires>=0)QOS_SQL(sqlite3_bind_int64(stmt,7,expires));else QOS_SQL(sqlite3_bind_null(stmt,7));
        QOS_WRITE();
    }
    if ((rc = sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL)) == SQLITE_OK)
        in_tx = false;

done:
    sqlite3_finalize(stmt);
    if (in_tx) {
        log_error("Cannot persist QoS mapping for pipe %u packet %u (SQLite %d): %s",
            pipe_id, packet_id, rc, sqlite3_errmsg(db));
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
    } else if (rc != SQLITE_OK) {
        log_error("Cannot begin QoS mapping transaction (SQLite %d)", rc);
    }
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    nng_free(blob, len);
#undef QOS_SQL
#undef QOS_FINALIZE
#undef QOS_WRITE
    return rc == SQLITE_OK ? 0 : rc;
}

int
nni_mqtt_qos_db_enqueue(sqlite3 *db,uint32_t pipe_id,nni_msg *msg,
    uint8_t wire_qos,const void *wire,size_t wire_len)
{
    if (db==NULL || wire_qos<1 || wire_qos>2) return SQLITE_MISUSE;
    return set_main(db,pipe_id,0,0,msg,true,wire_qos,wire,wire_len,UINT64_MAX);
}

int
nni_mqtt_qos_db_enqueue_limited(sqlite3 *db,uint32_t pipe_id,nni_msg *msg,
    uint8_t qos,const void *wire,size_t len,uint64_t limit)
{
    if(!db || qos<1 || qos>2)return SQLITE_MISUSE;
    return set_main(db,pipe_id,0,0,msg,true,qos,wire,len,limit);
}

/* An offline original is encoded by the transport after claiming its ID.
 * Persist the exact outgoing packet before handing bytes to the socket. */
int
nni_mqtt_qos_db_encode_claim(sqlite3 *db,uint32_t pipe_id,uint16_t pid,
    uint8_t qos,const void *wire,size_t len)
{
    sqlite3_stmt *st=NULL;
    int rc;
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    rc=sqlite3_prepare_v2(db,"UPDATE t_main SET stage=1,wire_qos=?,wire=? WHERE p_id IN "
        "(SELECT id FROM t_pipe_client WHERE pipe_id=?) AND packet_id=? AND active=1 AND stage=0",-1,&st,NULL);
    if(rc==SQLITE_OK) rc=sqlite3_bind_int(st,1,qos);
    if(rc==SQLITE_OK) rc=sqlite3_bind_blob64(st,2,wire,len,SQLITE_TRANSIENT);
    if(rc==SQLITE_OK) rc=sqlite3_bind_int64(st,3,pipe_id);
    if(rc==SQLITE_OK) rc=sqlite3_bind_int(st,4,pid);
    if(rc==SQLITE_OK) rc=sqlite3_step(st);
    bool ok=rc==SQLITE_DONE && sqlite3_changes(db)==1;
    sqlite3_finalize(st);
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    return ok?0:SQLITE_ERROR;
}

static uint16_t
delivery_free_pid(sqlite3 *db,int64_t sid,uint16_t start)
{
    sqlite3_stmt *st=NULL;
    uint16_t result=0;
    if (sqlite3_prepare_v2(db,"SELECT 1 FROM t_main WHERE p_id=? AND packet_id=? LIMIT 1",-1,&st,NULL)!=SQLITE_OK) return 0;
    uint16_t id=start?start:1;
    for(unsigned n=0;n<65535;n++) {
        sqlite3_reset(st);
        if(sqlite3_bind_int64(st,1,sid)!=SQLITE_OK || sqlite3_bind_int(st,2,id)!=SQLITE_OK) break;
        int rc=sqlite3_step(st);
        if(rc==SQLITE_DONE){result=id;break;}
        if(rc!=SQLITE_ROW)break;
        id=id==65535?1:id+1;
    }
    sqlite3_finalize(st);
    return result;
}

/* Returns a raw wire packet for live queued or resumed deliveries. If an
 * offline original has not yet been encoded, returns the original message
 * with a reserved ID; encode_claim completes the stage transaction. */
int
nni_mqtt_qos_db_claim(sqlite3 *db,uint32_t pipe_id,bool subscribed,
    uint16_t *packet_id,nni_msg **out,bool *raw)
{
    sqlite3_stmt *st=NULL; int rc=SQLITE_ERROR;
    int64_t row=0,sid=0;
    int phase=0, next_phase=0;
    uint16_t id=0;
    nni_msg *msg=NULL; bool tx=false, raw_packet=false;
    *out=NULL;*raw=false;
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    if(sqlite3_exec(db,"BEGIN IMMEDIATE;",NULL,NULL,NULL)!=SQLITE_OK) goto end;
    tx=true;
    if(sqlite3_prepare_v2(db,"DELETE FROM t_main WHERE p_id IN (SELECT id FROM t_pipe_client WHERE pipe_id=?) AND stage=0 AND active=0 AND expires_at IS NOT NULL AND expires_at<=?",-1,&st,NULL)!=SQLITE_OK)goto end;
    if(sqlite3_bind_int64(st,1,pipe_id)!=SQLITE_OK || sqlite3_bind_int64(st,2,(int64_t)time(NULL))!=SQLITE_OK || sqlite3_step(st)!=SQLITE_DONE){rc=SQLITE_ERROR;goto end;}
    sqlite3_finalize(st);st=NULL;
    if(sqlite3_prepare_v2(db,"SELECT m.id,m.p_id,m.packet_id,m.stage,m.wire,b.data,m.expires_at FROM t_main m "
        "JOIN t_pipe_client p ON p.id=m.p_id JOIN t_msg b ON b.id=m.m_id "
        "WHERE p.pipe_id=? AND m.active=0 AND (m.wire IS NOT NULL OR m.stage=2 OR ?) "
        "ORDER BY CASE WHEN m.stage>0 THEN 0 ELSE 1 END,m.id LIMIT 1",-1,&st,NULL)!=SQLITE_OK) goto end;
    if(sqlite3_bind_int64(st,1,pipe_id)!=SQLITE_OK || sqlite3_bind_int(st,2,subscribed)!=SQLITE_OK)goto end;
    rc=sqlite3_step(st);
    if(rc==SQLITE_DONE){
        sqlite3_finalize(st);st=NULL;
        rc=sqlite3_exec(db,"COMMIT;",NULL,NULL,NULL);
        if(rc==SQLITE_OK){tx=false;rc=SQLITE_NOTFOUND;}
        goto end;
    }
    if(rc!=SQLITE_ROW)goto end;
    row=sqlite3_column_int64(st,0);sid=sqlite3_column_int64(st,1);
    id=sqlite3_column_int(st,2);phase=sqlite3_column_int(st,3);
    int64_t expires=sqlite3_column_type(st,6)==SQLITE_NULL?-1:sqlite3_column_int64(st,6);
    if(id==0)id=delivery_free_pid(db,sid,*packet_id);
    if(id==0){rc=SQLITE_FULL;goto end;}
    next_phase=phase;
    if(phase==2){
        uint8_t buf[]={0x62,0x02,(uint8_t)(id>>8),(uint8_t)id};
        if(nni_msg_alloc(&msg,0)!=0 || nni_msg_append(msg,buf,sizeof(buf))!=0){rc=SQLITE_NOMEM;goto end;}
        raw_packet=true;
    } else if(sqlite3_column_type(st,4)!=SQLITE_NULL){
        size_t len=sqlite3_column_bytes(st,4);
        const uint8_t *src=sqlite3_column_blob(st,4);
        if(nni_msg_alloc(&msg,0)!=0 || nni_msg_append(msg,src,len)!=0){rc=SQLITE_NOMEM;goto end;}
        uint8_t *b=nni_msg_body(msg);
        size_t body_offset=delivery_wire_body(b,len),off=body_offset;
        if(off==SIZE_MAX || off+2>len || ((b[0]&6)>>1)==0 || ((b[0]&6)>>1)>2){rc=SQLITE_CORRUPT;goto end;}
        delivery_reduce_expiry(b+body_offset,len-body_offset,(b[0]&6)>>1,expires);
        size_t topic=((size_t)b[off]<<8)|b[off+1];
        off+=2+topic;
        if(off+2>len){rc=SQLITE_CORRUPT;goto end;}
        b[off]=id>>8;b[off+1]=id&255;
        if(phase==1)b[0]|=0x08;else b[0]&=~0x08;
        raw_packet=true;next_phase=1;
    } else {
        if(phase!=0){rc=SQLITE_CORRUPT;goto end;}
        const uint8_t *data=sqlite3_column_blob(st,5);
        size_t len=sqlite3_column_bytes(st,5);
        msg=nni_msg_deserialize((uint8_t*)data,len);
        if(!msg){rc=SQLITE_NOMEM;goto end;}
        if(nni_msg_header_len(msg)>0)((uint8_t*)nni_msg_header(msg))[0]&=~0x08;
        if(nni_msg_cmd_type(msg)==CMD_PUBLISH_V5)
            delivery_reduce_expiry(nni_msg_body(msg),nni_msg_len(msg),nni_msg_get_pub_qos(msg),expires);
    }
    sqlite3_finalize(st);st=NULL;
    if(sqlite3_prepare_v2(db,"UPDATE t_main SET packet_id=?,stage=?,active=1 WHERE id=? AND active=0",-1,&st,NULL)!=SQLITE_OK){rc=SQLITE_ERROR;goto end;}
    if(sqlite3_bind_int(st,1,id)!=SQLITE_OK || sqlite3_bind_int(st,2,next_phase)!=SQLITE_OK ||
        sqlite3_bind_int64(st,3,row)!=SQLITE_OK || sqlite3_step(st)!=SQLITE_DONE || sqlite3_changes(db)!=1){rc=SQLITE_ERROR;goto end;}
    sqlite3_finalize(st);st=NULL;
    rc=sqlite3_exec(db,"COMMIT;",NULL,NULL,NULL);
    if(rc==SQLITE_OK){tx=false;*out=msg;*raw=raw_packet;*packet_id=id;msg=NULL;}
end:
    sqlite3_finalize(st);
    if(tx)sqlite3_exec(db,"ROLLBACK;",NULL,NULL,NULL);
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    if(msg)nni_msg_free(msg);
    return rc;
}

/* ACK state transition and ownership release are atomic and exact. 1:
 * matching PUBREC (send PUBREL), 2: final ACK (release one credit), 0:
 * no matching stage/ID, -1: SQL failure (do not acknowledge). */
int
nni_mqtt_qos_db_delivery_ack(sqlite3 *db,uint32_t pipe_id,uint16_t pid,
    uint8_t type,uint8_t reason)
{
    sqlite3_stmt *st=NULL;int rc, result=0;
    const char *sql;
    if(type==CMD_PUBREC && reason<0x80)
        sql="UPDATE t_main SET stage=2 WHERE p_id IN (SELECT id FROM t_pipe_client WHERE pipe_id=?) AND packet_id=? AND active=1 AND stage IN (1,2) AND wire_qos=2";
    else if(type==CMD_PUBCOMP)
        sql="DELETE FROM t_main WHERE p_id IN (SELECT id FROM t_pipe_client WHERE pipe_id=?) AND packet_id=? AND active=1 AND stage=2 AND wire_qos=2";
    else if(type==CMD_PUBACK)
        sql="DELETE FROM t_main WHERE p_id IN (SELECT id FROM t_pipe_client WHERE pipe_id=?) AND packet_id=? AND active=1 AND stage=1 AND wire_qos=1";
    else if(type==CMD_PUBREC)
        sql="DELETE FROM t_main WHERE p_id IN (SELECT id FROM t_pipe_client WHERE pipe_id=?) AND packet_id=? AND active=1 AND stage=1 AND wire_qos=2";
    else return 0;
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    rc=sqlite3_prepare_v2(db,sql,-1,&st,NULL);
    if(rc==SQLITE_OK)rc=sqlite3_bind_int64(st,1,pipe_id);
    if(rc==SQLITE_OK)rc=sqlite3_bind_int(st,2,pid);
    if(rc==SQLITE_OK)rc=sqlite3_step(st);
    if(rc!=SQLITE_DONE)result=-1;
    else if(sqlite3_changes(db)==1)result=(type==CMD_PUBREC && reason<0x80)?1:2;
    sqlite3_finalize(st);sqlite3_mutex_leave(sqlite3_db_mutex(db));return result;
}

nni_msg *
nni_mqtt_qos_db_get(sqlite3 *db, uint32_t pipe_id, uint16_t packet_id)
{
	nni_msg *     msg = NULL;
	uint8_t       qos = 0;
	sqlite3_stmt *stmt;

	char sql[] =
	    "SELECT main.qos, msg.data FROM " table_pipe_client ""
	    " AS pipe JOIN "
	    "" table_main " AS main ON  main.p_id = pipe.id JOIN " table_msg ""
	    " AS msg ON  main.m_id = msg.id "
	    "WHERE pipe.pipe_id = ? AND main.packet_id = ?";

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_bind_int64(stmt, 2, packet_id);
	if (SQLITE_ROW == sqlite3_step(stmt)) {
		qos            = sqlite3_column_int(stmt, 0);
		size_t   nbyte = (size_t) sqlite3_column_bytes16(stmt, 1);
		uint8_t *bytes = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 1), nbyte);

		// deserialize blob data to nni_msg
		msg = nni_msg_deserialize(bytes, nbyte);
		msg = MQTT_DB_PACKED_MSG_QOS(msg, qos);
		sqlite3_free(bytes);
	}
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));

	return msg;
}

nni_msg *
nni_mqtt_qos_db_get_one(sqlite3 *db, uint32_t pipe_id, uint16_t *packet_id)
{
	nni_msg *     msg = NULL;
	uint8_t       qos = 0;
	sqlite3_stmt *stmt;
    int64_t row=0,sid=0;

	char sql[] =
	    "SELECT main.packet_id, main.qos, msg.data, main.id, main.p_id FROM " table_pipe_client
	    " AS pipe JOIN "
	    "" table_main " AS main ON  main.p_id = pipe.id JOIN " table_msg ""
	    " AS msg ON "
	    " main.m_id = msg.id WHERE pipe.pipe_id = ? AND main.m_id > 0 AND main.stage=0 "
	    "ORDER BY main.id LIMIT 1";

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	// pipe ids exceed INT32_MAX; a 32-bit bind turns them negative and
	// misses the row written by the 64-bit binds in set_pipe
	sqlite3_bind_int64(stmt, 1, pipe_id);

	if (SQLITE_ROW == sqlite3_step(stmt)) {
		*packet_id     = sqlite3_column_int64(stmt, 0);
        if(*packet_id==0){row=sqlite3_column_int64(stmt,3);sid=sqlite3_column_int64(stmt,4);}
		qos            = sqlite3_column_int(stmt, 1);
		size_t   nbyte = (size_t) sqlite3_column_bytes16(stmt, 2);
		uint8_t *bytes = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 2), nbyte);
		// deserialize blob data to nni_msg
		msg = nni_msg_deserialize(bytes, nbyte);
		msg = MQTT_DB_PACKED_MSG_QOS(msg, qos);
		sqlite3_free(bytes);
	}
	sqlite3_finalize(stmt);
    if(row && msg){
        uint16_t id=delivery_free_pid(db,sid,1);
        int ok=SQLITE_ERROR;
        if(id && sqlite3_prepare_v2(db,"UPDATE t_main SET packet_id=? WHERE id=? AND packet_id=0",-1,&stmt,NULL)==SQLITE_OK){
            sqlite3_bind_int(stmt,1,id);sqlite3_bind_int64(stmt,2,row);ok=sqlite3_step(stmt);sqlite3_finalize(stmt);
        }
        if(ok==SQLITE_DONE)*packet_id=id;
        else{nni_msg_free(MQTT_DB_GET_MSG_POINTER(msg));msg=NULL;}
    }
    sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));

	return msg;
}

// SQLite executes the mapping DELETE and GC triggers as one atomic
// statement. An error leaves the mapping intact (replay may duplicate
// but it cannot silently destroy a different session's message).
static void
remove_mapping(sqlite3 *db, const char *sql, uint32_t pipe_id,
    uint16_t packet_id, bool single_packet)
{
    sqlite3_stmt *stmt = NULL;
    int rc;
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    if ((rc = sqlite3_prepare_v2(db, sql, -1, &stmt, NULL)) == SQLITE_OK &&
        (rc = sqlite3_bind_int64(stmt, 1, pipe_id)) == SQLITE_OK &&
        (!single_packet || (rc = sqlite3_bind_int(stmt, 2, packet_id)) == SQLITE_OK)) {
        rc = sqlite3_step(stmt);
    }
    if (rc != SQLITE_DONE)
        log_error("QoS mapping cleanup failed for pipe %u packet %u: %s",
            pipe_id, packet_id, sqlite3_errmsg(db));
    sqlite3_finalize(stmt);
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

void
nni_mqtt_qos_db_remove(sqlite3 *db, uint32_t pipe_id, uint16_t packet_id)
{
    remove_mapping(db, "DELETE FROM " table_main " WHERE p_id IN "
        "(SELECT id FROM " table_pipe_client " WHERE pipe_id = ?) AND packet_id = ?",
        pipe_id, packet_id, true);
}

void
nni_mqtt_qos_db_remove_by_pipe(sqlite3 *db, uint32_t pipe_id)
{
    remove_mapping(db, "DELETE FROM " table_main " WHERE p_id IN "
        "(SELECT id FROM " table_pipe_client " WHERE pipe_id = ?)",
        pipe_id, 0, false);
}

void
nni_mqtt_qos_db_foreach(sqlite3 *db, nni_idhash_cb cb)
{
	sqlite3_stmt *stmt;
	char          sql[] =
	    "SELECT pipe.pipe_id, msg.data FROM " table_main " AS main JOIN "
	    " " table_msg
	    " AS msg ON main.m_id = msg.id JOIN " table_pipe_client " "
	    " AS pipe ON main.p_id = pipe.id";

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	while (SQLITE_ROW == sqlite3_step(stmt)) {
		uint32_t pipe_id = sqlite3_column_int64(stmt, 0);
		size_t   nbyte   = (size_t) sqlite3_column_bytes16(stmt, 1);
		uint8_t *bytes   = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 1), nbyte);
		// deserialize blob data to nni_msg
		nni_msg *msg = nni_msg_deserialize(bytes, nbyte);
		cb(&pipe_id, msg);
		if (msg) {
			nni_msg_free(msg);
		}
		sqlite3_free(bytes);
	}

	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
}

int
nni_mqtt_qos_db_set_retain(
    sqlite3 *db, const char *topic, nni_msg *msg, uint8_t proto_ver)
{
	char sql[] = "INSERT or REPLACE INTO " table_retain
	             " ( topic, msg, proto_ver ) VALUES (?, ?, ?)";
	size_t   len  = 0;
	uint8_t *blob = nni_msg_serialize(msg, &len);
	if (!blob) {
		printf("nni_mqtt_msg_serialize failed\n");
		return -1;
	}
	sqlite3_stmt *stmt;
	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_text(stmt, 1, topic, strlen(topic), SQLITE_TRANSIENT);
	sqlite3_bind_blob64(stmt, 2, blob, len, SQLITE_TRANSIENT);
	sqlite3_bind_int(stmt, 3, proto_ver);
	sqlite3_step(stmt);

	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
	nng_free(blob, len);

	return 0;
}

nni_msg *
nni_mqtt_qos_db_get_retain(sqlite3 *db, const char *topic)
{
	nni_msg *msg = NULL;
	char     sql[] =
	    "SELECT msg, proto_ver FROM " table_retain " WHERE topic = ? LIMIT 1";

	sqlite3_stmt *stmt;

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_text(stmt, 1, topic, strlen(topic), SQLITE_TRANSIENT);

	if (SQLITE_ROW == sqlite3_step(stmt)) {
		size_t   nbyte = (size_t) sqlite3_column_bytes16(stmt, 0);
		uint8_t *bytes = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 0), nbyte);
		msg = nni_msg_deserialize(bytes, nbyte);
		sqlite3_free(bytes);
		uint8_t proto_ver = sqlite3_column_int(stmt, 1);
		nni_mqtt_msg_proto_data_alloc(msg);
		// TODO: decode multiple times. performance tunning
		if (proto_ver == MQTT_PROTOCOL_VERSION_v5) {
			nni_mqttv5_msg_decode(msg);
		} else {
			nni_mqtt_msg_decode(msg);
		}
		nni_mqtt_msg_set_publish_proto_version(msg, proto_ver);
	}

	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));

	return msg;
}

nni_msg **
nni_mqtt_qos_db_find_retain(sqlite3 *db, const char *topic_pattern)
{
	nni_msg * msg     = NULL;
	nni_msg **msg_vec = NULL;
	char **   expired_topics = NULL;

	char *topic_str = nng_strdup(topic_pattern);

	for (size_t i = 0; i < strlen(topic_pattern); i++) {
		if (topic_pattern[i] == '+' || topic_pattern[i] == '#') {
			topic_str[i] = '*';
		}
	}

	char sql[] = "SELECT msg, proto_ver FROM " table_retain " WHERE topic GLOB ?";

	sqlite3_stmt *stmt;

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);

	int rc = sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	if (rc != SQLITE_OK) {
		sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
		sqlite3_mutex_leave(sqlite3_db_mutex(db));
		nng_strfree(topic_str);
		return NULL;
	}

	rc = sqlite3_bind_text(stmt, 1, topic_str, strlen(topic_str), SQLITE_TRANSIENT);
	if (rc != SQLITE_OK) {
		sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
		sqlite3_finalize(stmt);
		sqlite3_mutex_leave(sqlite3_db_mutex(db));
		nng_strfree(topic_str);
		return NULL;
	}
	while (SQLITE_ROW == sqlite3_step(stmt)) {
		size_t      nbyte = (size_t) sqlite3_column_bytes16(stmt, 0);
		const void *blob  = sqlite3_column_blob(stmt, 0);
		if (nbyte > 0 && blob == NULL) {
			continue;
		}
		// uint8_t *bytes = sqlite3_malloc(nbyte);
		// if (bytes == NULL) {
		// 	continue;
		// }
		// memcpy(bytes, blob, nbyte);
		// msg = nni_msg_deserialize(bytes, nbyte);
		// sqlite3_free(bytes);
		msg = nni_msg_deserialize((uint8_t *) blob, nbyte);
        if (msg == NULL) {
            continue;
        }

		uint8_t proto_ver = sqlite3_column_int(stmt, 1);
		nni_mqtt_msg_proto_data_alloc(msg);
		if (proto_ver == MQTT_PROTOCOL_VERSION_v5) {
			nni_mqttv5_msg_decode(msg);
		} else {
			nni_mqtt_msg_decode(msg);
		}
		if (is_msg_expired(msg)) {
			uint16_t tlen = 0;
            const char *real_topic = nni_msg_get_pub_topic(msg, &tlen);
            if (real_topic != NULL && tlen > 0) {
                cvector_push_back(expired_topics, nng_strndup(real_topic, tlen));
            }
            nni_msg_free(msg);
        } else {
            nni_mqtt_msg_set_publish_proto_version(msg, proto_ver);
            cvector_push_back(msg_vec, msg);
        }

	}

	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
	for (size_t i = 0; i < cvector_size(expired_topics); i++) {
        nni_mqtt_qos_db_remove_retain(db, expired_topics[i]);
        nng_strfree(expired_topics[i]);
    }
    cvector_free(expired_topics);
	
	nng_strfree(topic_str);

	return msg_vec;
}

int
nni_mqtt_qos_db_remove_retain(sqlite3 *db, const char *topic)
{
	char sql[] = "DELETE FROM " table_retain "  WHERE topic = ?";

	sqlite3_stmt *stmt;

	sqlite3_mutex_enter(sqlite3_db_mutex(db));
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_text(stmt, 1, topic, strlen(topic), SQLITE_TRANSIENT);
	sqlite3_step(stmt);

	sqlite3_finalize(stmt);
	int commit_rc = sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	sqlite3_mutex_leave(sqlite3_db_mutex(db));
	return commit_rc;
}

int
nni_mqtt_qos_db_set_client_msg(sqlite3 *db, uint32_t pipe_id,
    uint16_t packet_id, nni_msg *msg, int info_id, uint8_t proto_ver)
{
	char sql[] =
	    "INSERT INTO " table_client_msg
	    " ( pipe_id, packet_id, data, proto_ver, info_id ) "
	    " VALUES (?, ?, ?, ?, ?)";
	size_t   len  = 0;
	uint8_t *blob = nni_mqtt_msg_serialize(msg, &len, proto_ver);
	if (!blob) {
		printf("nni_mqtt_msg_serialize failed\n");
		return -1;
	}
	sqlite3_stmt *stmt;
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_bind_int64(stmt, 2, packet_id);
	sqlite3_bind_blob64(stmt, 3, blob, len, SQLITE_TRANSIENT);
	sqlite3_bind_int(stmt, 4, proto_ver);
	sqlite3_bind_int(stmt, 5, info_id);

	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	nng_free(blob, len);
	int rv = sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	nni_msg_free(msg);
	return rv;
}

nni_msg *
nni_mqtt_qos_db_get_client_msg(
    sqlite3 *db, uint32_t pipe_id, uint16_t packet_id, const char *config_name)
{
	nni_msg *     msg = NULL;
	sqlite3_stmt *stmt;

	char sql[] =
	    "SELECT proto_ver, data FROM " table_client_msg ""
	    " WHERE pipe_id = ? AND packet_id = ? AND info_id = (SELECT id "
	    "FROM " table_client_info " WHERE config_name = ? LIMIT 1) ";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_bind_int64(stmt, 2, packet_id);
	sqlite3_bind_text(
	    stmt, 3, config_name, strlen(config_name), SQLITE_TRANSIENT);

	if (SQLITE_ROW == sqlite3_step(stmt)) {
		uint8_t  proto_ver = sqlite3_column_int(stmt, 0);
		size_t   nbyte     = (size_t) sqlite3_column_bytes16(stmt, 1);
		uint8_t *bytes     = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 1), nbyte);
		// deserialize blob data to nni_msg
		msg = nni_mqtt_msg_deserialize(
		    bytes, nbyte, pipe_id > 0 ? true : false, proto_ver);
		sqlite3_free(bytes);
	}
	sqlite3_finalize(stmt);

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);

	return msg;
}

void
nni_mqtt_qos_db_remove_client_msg(
    sqlite3 *db, uint32_t pipe_id, uint16_t packet_id, const char *config_name)
{
	sqlite3_stmt *stmt;

	char sql[] =
	    "DELETE FROM " table_client_msg
	    " WHERE pipe_id = ? AND packet_id = ? AND info_id = (SELECT id "
	    "FROM "table_client_info" WHERE config_name = ? LIMIT 1)";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, pipe_id);
	sqlite3_bind_int64(stmt, 2, packet_id);
	sqlite3_bind_text(
	    stmt, 3, config_name, strlen(config_name), SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
}

void
nni_mqtt_qos_db_remove_client_msg_by_id(sqlite3 *db, uint64_t id)
{
	sqlite3_stmt *stmt;

	char sql[] = "DELETE FROM " table_client_msg " WHERE id = ?";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int64(stmt, 1, id);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
}

void
nni_mqtt_qos_db_reset_client_msg_pipe_id(sqlite3 *db, const char *config_name)
{
	sqlite3_stmt *stmt;

	char sql[] =
	    "UPDATE " table_client_msg " SET pipe_id = 0 WHERE info_id = "
	    "(SELECT id FROM " table_client_info
	    " WHERE config_name = ? LIMIT 1)";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_text(
	    stmt, 1, config_name, strlen(config_name), SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
}

static void
remove_oldest_client_msg(
    sqlite3 *db, const char *table_name, uint64_t limit, int info_id)
{
	sqlite3_stmt *stmt;
	char          sql[512] = { 0 };

	// 0 means "no cap": the shipped configs document it as
	// "( 0 means ineffective )". Without this, LIMIT 0 makes the subquery
	// empty and NOT IN () deletes the whole table.
	if (limit == 0) {
		return;
	}

	snprintf(sql, sizeof(sql),
	    "DELETE FROM %s WHERE info_id = ?1 AND id NOT IN (SELECT id FROM %s"
	    " WHERE info_id = ?1 ORDER BY id DESC LIMIT ?2)",
	    table_name, table_name);

	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_int(stmt, 1, info_id);
	sqlite3_bind_int64(stmt, 2, limit);

	sqlite3_step(stmt);
	sqlite3_finalize(stmt);

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
}

void
nni_mqtt_qos_db_remove_oldest_client_msg(
    sqlite3 *db, uint64_t limit, int info_id)
{
	remove_oldest_client_msg(
	    db, table_client_msg, limit, info_id);
}

nni_msg *
nni_mqtt_qos_db_get_one_client_msg(
    sqlite3 *db, uint64_t *id, uint16_t *packet_id, const char *config_name)
{
	nni_msg *     msg = NULL;
	sqlite3_stmt *stmt;

	char sql[] =
	    "SELECT id, pipe_id, packet_id, data, proto_ver FROM " table_client_msg
	    " WHERE info_id = (SELECT id FROM " table_client_info
	    " WHERE config_name = ? LIMIT 1) "
	    " ORDER BY id LIMIT 1";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_text(
	    stmt, 1, config_name, strlen(config_name), SQLITE_TRANSIENT);

	if (SQLITE_ROW == sqlite3_step(stmt)) {
		*id              = (uint64_t) sqlite3_column_int64(stmt, 0);
		uint32_t pipe_id = sqlite3_column_int64(stmt, 1);
		*packet_id       = sqlite3_column_int(stmt, 2);
		size_t   nbyte   = (size_t) sqlite3_column_bytes16(stmt, 3);
		uint8_t *bytes   = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 3), nbyte);
		uint8_t proto_ver = sqlite3_column_int(stmt, 4);

		// deserialize blob data to nni_msg
		msg = nni_mqtt_msg_deserialize(
		    bytes, nbyte, pipe_id > 0 ? true : false, proto_ver);
		sqlite3_free(bytes);
	}
	sqlite3_finalize(stmt);

	sqlite3_exec(db, "COMMIT;", 0, 0, 0);

	return msg;
}

int
nni_mqtt_qos_db_set_client_offline_msg(
    sqlite3 *db, nni_msg *msg, const char *config_name, uint8_t proto_ver)
{
	char sql[] = "INSERT INTO " table_client_offline_msg
	             " (proto_ver, data, info_id ) "
	             "VALUES ( ?, ?, (SELECT id FROM " table_client_info
	             " WHERE config_name = ? LIMIT 1 ))";
	size_t   len  = 0;
	uint8_t *blob = nni_mqtt_msg_serialize(msg, &len, proto_ver);

	if (!blob) {
		printf("nni_mqtt_msg_serialize failed\n");
		nni_msg_free(msg);
		return -1;
	}

	sqlite3_stmt *stmt;
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_int(stmt, 1, proto_ver);
	sqlite3_bind_blob64(stmt, 2, blob, len, SQLITE_TRANSIENT);
	sqlite3_bind_text(
	    stmt, 3, config_name, strlen(config_name), SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	nng_free(blob, len);
	int rv = sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	nni_msg_free(msg);
	return rv;
}

int
nni_mqtt_qos_db_set_client_offline_msg_batch(
    sqlite3 *db, nni_lmq *lmq, const char *config_name, uint8_t proto_ver)
{
	int info_id = nni_mqtt_qos_db_get_client_info_id(db, config_name);
	if(info_id < 0) {
		return -1;
	}

	char sql[] =
	    "INSERT INTO " table_client_offline_msg " ( data, proto_ver, info_id ) "
	    "VALUES ( ? , ? , ?)";

	sqlite3_stmt *stmt;
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	size_t lmq_len = nni_lmq_len(lmq);
	for (size_t i = 0; i < lmq_len; i++) {
		nni_msg *msg;
		if (nni_lmq_get(lmq, &msg) == 0) {
			size_t   len  = 0;
			uint8_t *blob = nni_mqtt_msg_serialize(msg, &len, proto_ver);
			if (!blob) {
				printf("nni_mqtt_msg_serialize failed\n");
				nni_msg_free(msg);
				continue;
			}
			sqlite3_reset(stmt);
			sqlite3_bind_blob64(
			    stmt, 1, blob, len, SQLITE_TRANSIENT);
			sqlite3_bind_int(stmt, 2, proto_ver);
			sqlite3_bind_int(stmt, 3, info_id);
			sqlite3_step(stmt);
			nng_free(blob, len);
			nni_msg_free(msg);
		}
	}
	sqlite3_finalize(stmt);
	int rv = sqlite3_exec(db, "COMMIT;", 0, 0, 0);

	return rv;
}

nng_msg *
nni_mqtt_qos_db_get_client_offline_msg(
    sqlite3 *db, int64_t *row_id, const char *config_name)
{
	nni_msg *     msg = NULL;
	sqlite3_stmt *stmt;

	char sql[] = "SELECT id, proto_ver, data FROM " table_client_offline_msg
	             " WHERE info_id = (SELECT id FROM " table_client_info
	             " WHERE config_name = ? LIMIT 1) "
	             " ORDER BY id ASC LIMIT 1 ";

	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_text(
	    stmt, 1, config_name, strlen(config_name), SQLITE_TRANSIENT);

	if (SQLITE_ROW == sqlite3_step(stmt)) {
		*row_id            = sqlite3_column_int64(stmt, 0);
		uint8_t  proto_ver = sqlite3_column_int(stmt, 1);
		size_t   nbyte     = (size_t) sqlite3_column_bytes16(stmt, 2);
		uint8_t *bytes     = sqlite3_malloc(nbyte);
		memcpy(bytes, sqlite3_column_blob(stmt, 2), nbyte);
		// deserialize blob data to nni_msg
		msg = nni_mqtt_msg_deserialize(bytes, nbyte, false, proto_ver);
		sqlite3_free(bytes);
	}
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);

	return msg;
}

void
nni_mqtt_qos_db_remove_oldest_client_offline_msg(
    sqlite3 *db, uint64_t limit, int info_id)
{
	remove_oldest_client_msg(
	    db, table_client_offline_msg, limit, info_id);
}

int
nni_mqtt_qos_db_remove_client_offline_msg(sqlite3 *db, int64_t row_id)
{
	sqlite3_stmt *stmt;
	char sql[] = "DELETE FROM " table_client_offline_msg " WHERE id = ?";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);

	sqlite3_bind_int64(stmt, 1, row_id);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);

	return sqlite3_exec(db, "COMMIT;", 0, 0, 0);
}

int
nni_mqtt_qos_db_remove_all_client_offline_msg(sqlite3 *db, const char *config_name)
{
	sqlite3_stmt *stmt;
	char          sql[] = "DELETE FROM " table_client_offline_msg
	             " WHERE info_id = (SELECT id FROM " table_client_info
	             " WHERE config_name = ? LIMIT 1)";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_text(
	    stmt, 1, config_name, strlen(config_name), SQLITE_TRANSIENT);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);

	return sqlite3_exec(db, "COMMIT;", 0, 0, 0);
}

int
nni_mqtt_qos_db_get_client_info_id(sqlite3 *db, const char *config_name)
{
	int           id = -1;
	sqlite3_stmt *stmt;
	char          sql[] = "SELECT id FROM " table_client_info
	             " WHERE config_name = ? LIMIT 1";
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_text(
	    stmt, 1, config_name, strlen(config_name), SQLITE_TRANSIENT);
	if (SQLITE_ROW == sqlite3_step(stmt)) {
		id = sqlite3_column_int(stmt, 0);
	}
	sqlite3_finalize(stmt);
	sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	return id;
}

int
nni_mqtt_qos_db_set_client_info(sqlite3 *db, const char *config_name,
    const char *client_id, const char *proto_name, uint8_t proto_ver)
{
	char sql[] = "INSERT OR REPLACE INTO " table_client_info
	             " (id, config_name, client_id, proto_name, proto_ver ) "
	             " VALUES ( ( SELECT id FROM " table_client_info
	             " WHERE config_name = ? LIMIT 1 ), ?, ?, ?, ? )";

	sqlite3_stmt *stmt;
	sqlite3_exec(db, "BEGIN;", 0, 0, 0);
	sqlite3_prepare_v2(db, sql, strlen(sql), &stmt, 0);
	sqlite3_reset(stmt);
	sqlite3_bind_text(
	    stmt, 1, config_name, strlen(config_name), SQLITE_TRANSIENT);
	sqlite3_bind_text(
	    stmt, 2, config_name, strlen(config_name), SQLITE_TRANSIENT);
	if (client_id) {
		sqlite3_bind_text(
		    stmt, 3, client_id, strlen(client_id), SQLITE_TRANSIENT);
	} else {
		sqlite3_bind_null(stmt, 3);
	}
	sqlite3_bind_text(
	    stmt, 4, proto_name, strlen(proto_name), SQLITE_TRANSIENT);
	sqlite3_bind_int(stmt, 5, proto_ver);
	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	int rv = sqlite3_exec(db, "COMMIT;", 0, 0, 0);
	return rv;
}

static uint8_t *
nni_mqtt_msg_serialize(nni_msg *msg, size_t *out_len, uint8_t proto_ver)
{
	NNI_ARG_UNUSED(proto_ver);

	size_t len = nni_msg_header_len(msg) + nni_msg_len(msg) +
	    (sizeof(uint32_t) * 2) + sizeof(nni_time) + sizeof(nni_aio *);
	*out_len = len;

	// bytes:
	// header:  header_len(uint32) + header(header_len)
	// body:	body_len(uint32) + body(body_len)
	// time:	nni_time(uint64)
	// aio:		address value
	uint8_t *bytes = nng_zalloc(len);

	struct pos_buf buf = { .curpos = &bytes[0], .endpos = &bytes[len] };

	if (write_uint32(nni_msg_header_len(msg), &buf) != 0) {
		goto out;
	}
	if (write_bytes(nni_msg_header(msg), nni_msg_header_len(msg), &buf) !=
	    0) {
		goto out;
	}
	if (write_uint32(nni_msg_len(msg), &buf) != 0) {
		goto out;
	}
	if (write_bytes(nni_msg_body(msg), nni_msg_len(msg), &buf) != 0) {
		goto out;
	}
	if (write_uint64(nni_msg_get_timestamp(msg), &buf) != 0) {
		goto out;
	}

	nni_aio *aio = NULL;
	if ((aio = nni_mqtt_msg_get_aio(msg)) != NULL) {
		write_uint64((uint64_t) aio, &buf);
	} else {
		write_uint64((uint64_t) 0UL, &buf);
	}

	return bytes;

out:
	nni_free(bytes, len);
	return NULL;
}

static nni_msg *
nni_mqtt_msg_deserialize(
    uint8_t *bytes, size_t len, bool aio_available, uint8_t proto_ver)
{
	nni_msg *msg;
	if (nni_mqtt_msg_alloc(&msg, 0) != 0) {
		return NULL;
	}

	struct pos_buf buf = { .curpos = &bytes[0], .endpos = &bytes[len] };

	// bytes:
	// header:  header_len(uint32) + header(header_len)
	// body:	body_len(uint32) + body(body_len)
	// time:	nni_time(uint64)
	// aio:		address value
	uint32_t header_len;
	if (read_uint32(&buf, &header_len) != 0) {
		goto out;
	}
	nni_msg_header_append(msg, buf.curpos, header_len);
	buf.curpos += header_len;

	uint32_t body_len;
	if (read_uint32(&buf, &body_len) != 0) {
		goto out;
	}
	nni_msg_append(msg, buf.curpos, body_len);
	buf.curpos += body_len;

	nni_time ts = 0;
	if (read_uint64(&buf, &ts) != 0) {
		goto out;
	}
	nni_msg_set_timestamp(msg, ts);

	if (proto_ver == MQTT_PROTOCOL_VERSION_v5) {
		nni_mqttv5_msg_decode(msg);
	} else {
		nni_mqtt_msg_decode(msg);
	}

	if (aio_available) {
		uint64_t addr = 0;
		if (read_uint64(&buf, &addr) != 0) {
			goto out;
		}
		nni_mqtt_msg_set_aio(msg, (nni_aio *) addr);
	} else {
		nni_mqtt_msg_set_aio(msg, NULL);
	}

	return msg;

out:
	if (msg) {
		nni_msg_free(msg);
	}
	return NULL;
}

static uint8_t *
nni_msg_serialize(nni_msg *msg, size_t *out_len)
{
	size_t len = nni_msg_header_len(msg) + nni_msg_len(msg) +
	    (sizeof(uint32_t) * 2) + sizeof(nni_time) + sizeof(nni_aio *);
	*out_len = len;

	// bytes:
	// header:  header_len(uint32) + header(header_len)
	// body:	body_len(uint32) + body(body_len)
	// time:	nni_time(uint64)
	uint8_t *bytes = nng_zalloc(len);

	struct pos_buf buf = { .curpos = &bytes[0], .endpos = &bytes[len] };

	if (write_uint32(nni_msg_header_len(msg), &buf) != 0) {
		goto out;
	}
	if (write_bytes(nni_msg_header(msg), nni_msg_header_len(msg), &buf) !=
	    0) {
		goto out;
	}
	if (write_uint32(nni_msg_len(msg), &buf) != 0) {
		goto out;
	}
	if (write_bytes(nni_msg_body(msg), nni_msg_len(msg), &buf) != 0) {
		goto out;
	}
	if (write_uint64(nni_msg_get_timestamp(msg), &buf) != 0) {
		goto out;
	}
	if (write_byte(nni_msg_cmd_type(msg), &buf)) {
		goto out;
	}

	return bytes;

out:
	nni_free(bytes, len);
	return NULL;
}

static nni_msg *
nni_msg_deserialize(uint8_t *bytes, size_t len)
{
	nni_msg *msg;
	if (nni_msg_alloc(&msg, 0) != 0) {
		return NULL;
	}

	struct pos_buf buf = { .curpos = &bytes[0], .endpos = &bytes[len] };

	// bytes:
	// header:  header_len(uint32) + header(header_len)
	// body:	body_len(uint32) + body(body_len)
	// time:	nni_time(uint64)
	uint32_t header_len;
	if (read_uint32(&buf, &header_len) != 0) {
		goto out;
	}
	nni_msg_header_append(msg, buf.curpos, header_len);
	buf.curpos += header_len;

	uint32_t body_len;
	if (read_uint32(&buf, &body_len) != 0) {
		goto out;
	}
	nni_msg_append(msg, buf.curpos, body_len);
	buf.curpos += body_len;

	nni_time ts = 0;
	if (read_uint64(&buf, &ts) != 0) {
		goto out;
	}
	nni_msg_set_timestamp(msg, ts);

	uint8_t cmd_type = 0;
	if (read_byte(&buf, &cmd_type) == 0) {
		nni_msg_set_cmd_type(msg, cmd_type);
	}

	return msg;

out:
	nni_msg_free(msg);
	return NULL;
}

#ifdef NNG_SUPP_SQLITE
void
nni_mqtt_sqlite_db_init(nng_mqtt_sqlite_option *opt, const char *db_name)
{
	if (opt != NULL && opt->bridge != NULL &&
	    opt->sqlite_conf->enable) {
		nni_lmq_init(&opt->offline_cache,
		    opt->sqlite_conf->flush_mem_threshold);
		opt->db_name = nni_strdup(db_name);
		nni_mqtt_qos_db_init((sqlite3 **)&opt->db,
		    opt->sqlite_conf->mounted_file_path, db_name, false);
		nni_mqtt_qos_db_set_client_info(opt->db, opt->bridge_name,
		    NULL, "MQTT", opt->proto_ver);
		opt->info_id = nni_mqtt_qos_db_get_client_info_id(
			opt->db, opt->bridge_name);
	}
}

void
nni_mqtt_sqlite_db_fini(nni_mqtt_sqlite_option *sqlite_opt)
{
	if (sqlite_opt != NULL &&
	    sqlite_opt->sqlite_conf->enable) {
		nni_lmq_fini(&sqlite_opt->offline_cache);
		nni_strfree(sqlite_opt->db_name);
		nni_mqtt_qos_db_close(sqlite_opt->db);
	}
}

// Format version of a per-node Bridge Cache database, kept in the fixed
// SQLite pragma `user_version` (it has no renameable form). 0 means the one
// time move out of the pre-per-node shared database has not finished yet.
#define BRIDGE_CACHE_DB_VERSION_MIGRATED 1

// Copy this Bridge Node's rows out of the pre-per-node shared database
// (mounted_file_path/mqtt_client.db, where every bridge used to write) into its
// own file, then drop them from the legacy file. Rows of other bridges stay
// behind. Best effort: a failure must not stop the broker.
void
nni_mqtt_qos_db_migrate_legacy(sqlite3 *db, const char *legacy_dir,
    const char *legacy_name, const char *config_name)
{
	char          legacy_path[1024] = { 0 };
	sqlite3_stmt *stmt              = NULL;
	int           ftype             = 0;
	int           rc;
	int           moved = 0;
	int64_t       info_id;

	// A NULL directory means the working directory, the same way
	// nni_mqtt_sqlite_db_init() reads it, so a deployment that never set
	// mounted_file_path still finds its legacy file.
	if (db == NULL || config_name == NULL || legacy_name == NULL) {
		return;
	}
	if (get_db_path(legacy_path, legacy_dir, legacy_name) == NULL ||
	    nni_file_type(legacy_path, &ftype) != 0) {
		log_debug("Bridge Cache: no legacy database at %s, skipping "
		          "migration",
		    legacy_path);
		return;
	}

	info_id = nni_mqtt_qos_db_get_client_info_id(db, config_name);
	if (info_id <= 0) {
		log_error("Bridge Cache: cannot migrate '%s', its client_info "
		          "row is missing",
		    config_name);
		return;
	}

	// ATTACH cannot run inside a transaction.
	if (sqlite3_prepare_v2(
	        db, "ATTACH DATABASE ? AS legacy", -1, &stmt, NULL) != SQLITE_OK) {
		log_error("Bridge Cache: cannot prepare ATTACH: %s",
		    sqlite3_errmsg(db));
		return;
	}
	sqlite3_bind_text(stmt, 1, legacy_path, -1, SQLITE_TRANSIENT);
	rc = sqlite3_step(stmt);
	sqlite3_finalize(stmt);
	if (rc != SQLITE_DONE) {
		log_error("Bridge Cache: cannot attach %s: %s", legacy_path,
		    sqlite3_errmsg(db));
		return;
	}

	// The legacy file is the only database shared between bridges on this
	// path, so wait for its lock rather than failing at once.
	sqlite3_busy_timeout(db, 5000);

	// Step 1: copy the rows and record completion, both in the node database.
	// That transaction writes one database, so its commit is atomic on its
	// own. Copying and deleting in a single transaction would not be: SQLite
	// keeps WAL databases out of the super-journal, so a crash during such a
	// commit could drop the legacy rows without keeping the copy.
	if (sqlite3_exec(db, "BEGIN IMMEDIATE;", 0, 0, 0) != SQLITE_OK) {
		log_error("Bridge Cache: cannot begin the migration for '%s': %s",
		    config_name, sqlite3_errmsg(db));
		sqlite3_exec(db, "DETACH DATABASE legacy;", 0, 0, 0);
		return;
	}
	rc = sqlite3_prepare_v2(db,
	    "INSERT INTO " table_client_offline_msg
	    " (data, info_id, proto_ver, ts) SELECT m.data, ?1, m.proto_ver, "
	    "m.ts FROM legacy." table_client_offline_msg
	    " m WHERE m.info_id = (SELECT id FROM legacy." table_client_info
	    " WHERE config_name = ?2 LIMIT 1)",
	    -1, &stmt, NULL);
	if (rc == SQLITE_OK) {
		sqlite3_bind_int64(stmt, 1, info_id);
		sqlite3_bind_text(stmt, 2, config_name, -1, SQLITE_TRANSIENT);
		rc = sqlite3_step(stmt);
		sqlite3_finalize(stmt);
	}
	if (rc != SQLITE_DONE) {
		sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
		log_error("Bridge Cache: copying the cached messages of '%s' out "
		          "of %s failed: %s",
		    config_name, legacy_path, sqlite3_errmsg(db));
		sqlite3_exec(db, "DETACH DATABASE legacy;", 0, 0, 0);
		return;
	}
	moved = sqlite3_changes(db);

	char pragma[64];
	// Committed with the copy, so "the rows moved" and "this file is marked
	// as migrated" cannot be observed apart. A marker that cannot be written
	// aborts the step instead of leaving an unmarked copy behind, which the
	// next start would copy a second time.
	snprintf(pragma, sizeof(pragma), "PRAGMA user_version = %d;",
	    BRIDGE_CACHE_DB_VERSION_MIGRATED);
	if (sqlite3_exec(db, pragma, 0, 0, 0) != SQLITE_OK) {
		sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
		log_error("Bridge Cache: cannot record the migration of '%s': %s",
		    config_name, sqlite3_errmsg(db));
		sqlite3_exec(db, "DETACH DATABASE legacy;", 0, 0, 0);
		return;
	}
	if (sqlite3_exec(db, "COMMIT;", 0, 0, 0) != SQLITE_OK) {
		sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
		log_error("Bridge Cache: committing the copy for '%s' failed: %s",
		    config_name, sqlite3_errmsg(db));
		sqlite3_exec(db, "DETACH DATABASE legacy;", 0, 0, 0);
		return;
	}
	if (moved > 0) {
		log_info("Bridge Cache: migrated %d cached message(s) for '%s' "
		         "from %s",
		    moved, config_name, legacy_path);
	} else {
		log_debug("Bridge Cache: nothing to migrate for '%s'", config_name);
	}

	// Step 2: drop the copied rows from the legacy file. The node database
	// already holds them and says the migration is done, so a failure here
	// leaves an extra copy behind rather than losing anything. It also means
	// the cleanup is not attempted again: the marker skips this whole path
	// on the next start.
	if (sqlite3_exec(db, "BEGIN IMMEDIATE;", 0, 0, 0) == SQLITE_OK) {
		rc = sqlite3_prepare_v2(db,
		    "DELETE FROM legacy." table_client_offline_msg
		    " WHERE info_id = (SELECT id FROM legacy." table_client_info
		    " WHERE config_name = ?1 LIMIT 1)",
		    -1, &stmt, NULL);
		if (rc == SQLITE_OK) {
			sqlite3_bind_text(
			    stmt, 1, config_name, -1, SQLITE_TRANSIENT);
			rc = sqlite3_step(stmt);
			sqlite3_finalize(stmt);
		}
		if (rc == SQLITE_DONE &&
		    sqlite3_exec(db, "COMMIT;", 0, 0, 0) == SQLITE_OK) {
			// done
		} else {
			sqlite3_exec(db, "ROLLBACK;", 0, 0, 0);
			log_error("Bridge Cache: could not remove the copied "
			          "messages of '%s' from %s, they stay there as a "
			          "duplicate: %s",
			    config_name, legacy_path, sqlite3_errmsg(db));
		}
	} else {
		log_error("Bridge Cache: cannot clean up %s after copying '%s': %s",
		    legacy_path, config_name, sqlite3_errmsg(db));
	}
	sqlite3_exec(db, "DETACH DATABASE legacy;", 0, 0, 0);
}

static bool
bridge_cache_migration_done(sqlite3 *db)
{
	sqlite3_stmt *stmt = NULL;
	bool          done = false;

	if (sqlite3_prepare_v2(db, "PRAGMA user_version", -1, &stmt, NULL) !=
	    SQLITE_OK) {
		return false;
	}
	if (sqlite3_step(stmt) == SQLITE_ROW) {
		done = (sqlite3_column_int(stmt, 0) >=
		    BRIDGE_CACHE_DB_VERSION_MIGRATED);
	}
	sqlite3_finalize(stmt);
	return done;
}

void
nni_mqtt_sqlite_db_init_legacy(nng_mqtt_sqlite_option *opt,
    const char *db_name, const char *legacy_dir, const char *legacy_name)
{
	nni_mqtt_sqlite_db_init(opt, db_name);

	if (opt == NULL || opt->db == NULL) {
		return;
	}
	// The per-node file is created by the init above, so "is the file new"
	// cannot tell a first start from a start that died before the move
	// finished. The node database records completion instead: a failed or
	// interrupted move leaves the marker unset and is retried on the next
	// start, while a finished one is skipped.
	if (bridge_cache_migration_done(opt->db)) {
		return;
	}
	nni_mqtt_qos_db_migrate_legacy(
	    opt->db, legacy_dir, legacy_name, opt->bridge_name);
}
#endif
