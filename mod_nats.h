/*
 * FreeSWITCH Modular Media Switching Software Library / Soft-Switch Application
 * Copyright (C) 2026, All Rights Reserved.
 *
 * mod_nats: NATS message bus integration for FreeSWITCH.
 *
 * Implements an XCC-compatible (xctrl.proto) JSON-RPC control surface over
 * NATS: call control methods, channel events and CDR publishing. Replaces
 * ESL as the primary integration path for external controllers while
 * mod_event_socket stays untouched for ops tooling (fs_cli).
 */
#ifndef MOD_NATS_H
#define MOD_NATS_H

#include <switch.h>
#include <switch_cJSON.h>
#include <nats/nats.h>

#define MOD_NATS_NAME "mod_nats"
/* Wire protocol version implemented by this module. 2.5.0 adds the owner
 * lease (2.1.0), fs.channel.record + Event.Detected DTMF (2.2.0),
 * fs.channel.detectspeech + type=asr (2.3.0), idempotency_key replays (2.4.0)
 * and the Transfer/Hold/Mute/ThreeWay/UnBridge2 leg operations. 2.5.1
 * hardens the control surface. 2.6.0 fixes media execution (Play/Broadcast/
 * NativeApp actually queue their app now, Stop breaks playback), routes
 * XNode.app through an interpreter deny-list, refuses app::args in media
 * paths, fixes the js-cdr subject classification, adds ownership check for
 * UnBridge2's b_uuid, exact JSON-RPC numeric id echo, 409 for a duplicate
 * in-flight idempotency key, silent hold, and js-workers for JetStream
 * publish throughput. Idempotency scope is now (uuid|node, ctrl_uuid,
 * method, key). 2.7.0 closes the ESL feature gap for a drop-in control
 * plane: XNode.SendDTMF, XNode.Unicast, XNode.Nomedia, XNode.XferExt and
 * the async XNode.BgAPI (202 + Event.Result with the command output).
 * sendevent stays deliberately unimplemented - injecting forged events
 * into the bus is an attack surface ESL accepts and this module does not. */
#define MOD_NATS_PROTO_VERSION "2.7.0"

#define MOD_NATS_PREFIX_MAX 64
#define MOD_NATS_URLS_MAX 1024
#define MOD_NATS_DEFAULT_PREFIX "nats.fs."
/* Set prefix to "cn.xswitch." to interop with the official xctrl SDK
 * (its subject namespace is hardcoded, see README). */
#define MOD_NATS_XSWITCH_PREFIX "cn.xswitch."

/* Default capacities; all overridable from nats.conf.xml */
#define MOD_NATS_DEFAULT_PUB_QLEN 8192
#define MOD_NATS_DEFAULT_REQ_QLEN 2048
#define MOD_NATS_DEFAULT_WORKERS 4
#define MOD_NATS_DEFAULT_PUB_WAIT_MS 1000
/* Every accept-timeout task shares this group so unload can delete them together. */
#define MOD_NATS_SCHED_GROUP "mod_nats"
#define MOD_NATS_MAX_OBSERVERS 32
/* Reject larger RPC bodies in the cnats callback, before they are copied. */
#define MOD_NATS_MAX_PAYLOAD (1024 * 1024)

typedef enum {
	MN_CONN_DOWN = 0,
	MN_CONN_CONNECTING,
	MN_CONN_UP
} mod_nats_conn_state_t;

/* One pending publish: fully serialized payload + destination subject */
typedef struct mod_nats_pub_s {
	char *subject;
	char *reply;					/* optional inbox for request-reply */
	char *payload;
	char *request_id;				/* optional X-Request-Id NATS header echo */
} mod_nats_pub_t;

/* One inbound request popped from the subscription callback */
typedef struct mod_nats_req_s {
	char *subject;
	char *reply;
	char *payload;
	char *request_id;				/* X-Request-Id NATS header, may be NULL */
} mod_nats_req_t;

/* Per-request context handed to every XNode.* method: lets async methods
 * (XNode.Dial) correlate the Event.Result with the original rpc id. */
typedef struct mod_nats_req_ctx_s {
	char rpc_id[128];				/* "" when the request is a notification */
	int rpc_id_is_number;			/* request id was a JSON number, echo it as a number */
	char ctrl_uuid[SWITCH_UUID_FORMATTED_LENGTH + 1];
	char request_id[128];			/* X-Request-Id header value, "" when absent */
} mod_nats_req_ctx_t;

/* One observer mailbox subscription. Live nodes hang off a channel binding;
 * snapshot copies use the same shape and are freed with mod_nats_obs_list_free. */
typedef struct mod_nats_obs_s {
	char ctrl_uuid[SWITCH_UUID_FORMATTED_LENGTH + 1];
	struct mod_nats_obs_s *next;
} mod_nats_obs_t;

/* Per-channel binding. Owner is set by fs.channel.accept; observers watch
 * events and never gain control. malloc'd, released by the hash destructor. */
typedef struct mod_nats_chan_s {
	char uuid[SWITCH_UUID_FORMATTED_LENGTH + 1];
	char ctrl_uuid[SWITCH_UUID_FORMATTED_LENGTH + 1]; /* "" until Accept */
	char saved_peer[SWITCH_UUID_FORMATTED_LENGTH + 1]; /* peer held aside by fs.channel.threeway */
	char *params_csv;				/* per-channel channel_params whitelist */
	mod_nats_obs_t *observers;
	uint32_t accept_task_id;		/* scheduler id, 0 when no accept-timeout is armed */
	uint32_t lease_task_id;			/* scheduler id, 0 when no lease check is pending */
	switch_time_t lease_deadline;	/* 0 when no lease is armed (owner-lease-ttl=0) */
} mod_nats_chan_t;

struct mod_nats_globals_s {
	switch_memory_pool_t *pool;
	switch_bool_t running;

	/* configuration */
	char urls[MOD_NATS_URLS_MAX];
	char subject_prefix[MOD_NATS_PREFIX_MAX];
	char node_uuid[SWITCH_UUID_FORMATTED_LENGTH + 1];
	char *user;
	char *password;
	char *credentials;
	switch_bool_t allow_native_api;	/* fs.native.api / fs.native.jsapi, default off */
	char *cdr_subject;				/* default "<prefix>cdr" */
	switch_bool_t enable_events;
	switch_bool_t enable_cdr;
	switch_bool_t publish_native_events;
	int metrics_interval;			/* heartbeat period in sec, 0=off */
	char *channel_params;			/* global channel var whitelist, comma separated */
	int pub_qlen;
	int req_qlen;
	int workers;

	/* runtime */
	mod_nats_conn_state_t conn_state;
	natsConnection *nc;
	natsSubscription *sub_node;
	switch_mutex_t *mutex;
	switch_mutex_t *chan_mutex;
	switch_hash_t *chan_hash;		/* uuid -> mod_nats_chan_t */
	int accept_timeout_sec;		/* unclaimed inbound hangup timer, 0=off */
	int owner_lease_sec;		/* ownership expires after this much owner silence, 0=off */
	enum {
		EVENT_ROUTE_BROADCAST = 0,	/* public {prefix}event.channel.* only */
		EVENT_ROUTE_MAILBOX = 1,	/* owner + observer mailboxes; unclaimed stays public */
		EVENT_ROUTE_BOTH = 2		/* public + mailboxes (load default) */
	} event_routing;
	switch_bool_t compat_xcc;		/* route XNode.* aliases (default on) */
	switch_bool_t js_cdr;			/* CDR via JetStream (stream configured server-side) */
	switch_bool_t js_metrics;		/* metrics heartbeat via JetStream */
	switch_queue_t *pub_queue;		/* channel events and node announcements; core NATS only */
	switch_queue_t *js_queue;		/* CDR and metrics; JetStream ack stays off the event path */
	switch_queue_t *reply_queue;	/* RPC replies and Event.Result; never waits on JetStream */
	switch_queue_t *event_queue;	/* duplicated FS events waiting to be serialized */
	switch_queue_t *req_queue;
	switch_queue_t *dial_queue;
	switch_thread_t *pub_thread;
	switch_thread_t *js_thread;
	switch_thread_t *reply_thread;
	switch_thread_t *event_thread;
	switch_thread_t *metrics_thread;
	switch_mutex_t *cpu_mutex;		/* /proc cpu sample shared by JStatus and metrics */
	jsCtx *js;						/* JetStream context, NULL when unused */
	switch_thread_t *req_threads[16];
	int req_thread_count;
	switch_thread_t *dial_threads[16];
	int dial_thread_count;
	int js_workers;					/* JetStream publisher threads (1-8); each waits on its own ack */
	switch_thread_t *js_threads[8];
	int js_thread_count;
	switch_bool_t pub_stop;			/* reply + event publishers exit only after dial threads finish */
	switch_bool_t event_stop;		/* serializer exits after the FS event bind is gone */

	/* idempotency cache: (uuid|node scope, ctrl_uuid, key) -> last 2xx result */
	int idem_cache_size;			/* FIFO cap, 0 disables the feature; default 1024 */
	switch_hash_t *idem_hash;
	switch_queue_t *idem_fifo;		/* insertion order for FIFO eviction */
	uint64_t idem_hits;
	uint64_t idem_stores;

	/* stats (atomic-ish under mutex) */
	uint64_t msgs_in;
	uint64_t msgs_out;
	uint64_t metrics_out;
	uint64_t msgs_dropped;
	uint64_t pub_errors;
	uint64_t js_fallbacks;			/* JetStream ack failed, resent on core NATS */
	uint64_t events_out;
	switch_time_t started;
};

typedef struct mod_nats_globals_s mod_nats_globals_t;
extern mod_nats_globals_t mod_nats_globals;

typedef struct mod_nats_method_s {
	const char *name;				/* canonical name, e.g. "fs.channel.answer" */
	const char *xcc_alias;			/* compat alias, routed when compat-xcc is on */
	switch_status_t (*fn)(mod_nats_req_ctx_t *ctx, cJSON *params, cJSON *result);
	switch_bool_t needs_channel;	/* params.uuid must resolve to a session */
} mod_nats_method_t;
extern const mod_nats_method_t mod_nats_methods[];

/* nats_conn.c */
switch_status_t mod_nats_publish_enqueue_hdr(const char *subject, const char *reply, const char *payload, const char *request_id);
switch_status_t mod_nats_conn_start(void);
void mod_nats_conn_stop(void);
/* Raise pub_stop, interrupt the three publisher queues, and join any thread that was started. */
void mod_nats_publishers_stop(void);
void mod_nats_js_ensure(void);
switch_status_t mod_nats_publish_enqueue(const char *subject, const char *reply, const char *payload);
const char *mod_nats_conn_state_name(void);

/* nats_proto.c */
void mod_nats_proto_handle_request(mod_nats_req_t *req);
void mod_nats_proto_send_reply(const char *reply, const char *rpc_id, cJSON *result);
void mod_nats_proto_send_reply_hdr(const char *reply, const char *rpc_id, int rpc_id_is_number, const char *rpc_id_header, cJSON *result);
void mod_nats_proto_send_error(const char *reply, const char *rpc_id, int code, const char *message);
/* idempotency result cache: repeated (uuid, ctrl_uuid, key) with a stored
 * 2xx result replays it instead of executing again. Failures are never
 * cached, so a retry after a failure re-executes. */
void mod_nats_proto_idem_init(void);
void mod_nats_proto_idem_shutdown(void);
cJSON *mod_nats_proto_idem_lookup(const char *key);
void mod_nats_proto_idem_store(const char *key, const char *json);
/* Reserve a key before executing (409 when another worker holds it) and
 * release it when the execution did not produce a cacheable 2xx. */
switch_bool_t mod_nats_proto_idem_try_reserve(const char *key);
void mod_nats_proto_idem_release(const char *key);
const char *mod_nats_subject_node(void);
const char *mod_nats_subject_ctrl(const char *ctrl_uuid);
const char *mod_nats_subject_event(const char *event_name);
const char *mod_nats_subject_cdr(void);
const char *mod_nats_subject_metrics(void);
int mod_nats_subject_is_persistent(const char *subject);

/* nats_methods.c */
cJSON *mod_nats_methods_node_status(void);
switch_status_t mod_nats_methods_register_channel(const char *uuid, const char *ctrl_uuid, const char *params_csv);
void mod_nats_methods_unregister_channel(const char *uuid);
void mod_nats_methods_dial_start(void);
void mod_nats_methods_dial_stop(void);
/* Shutdown: join every in-flight fs.native.bgapi job thread (mod_nats.c). */
void mod_nats_methods_bgapi_stop(void);
switch_bool_t mod_nats_methods_channel_owned(const char *uuid);
void mod_nats_methods_channel_params_copy(const char *uuid, char *buf, size_t buflen);
void mod_nats_methods_snapshot_audience(const char *uuid, char *owner, size_t owner_len, mod_nats_obs_t **obs);
/* Copy owner and observer ids under the channel lock. No allocation. Returns observer count. */
int mod_nats_methods_copy_audience(const char *uuid, char *owner, size_t owner_len,
								   char obs[][SWITCH_UUID_FORMATTED_LENGTH + 1], int max_obs);
void mod_nats_obs_list_free(mod_nats_obs_t *obs);
void mod_nats_methods_arm_accept_timeout(const char *uuid);

/* nats_events.c */
cJSON *mod_nats_events_capabilities(void);
void mod_nats_events_publish_nodeup(void);
switch_status_t mod_nats_events_start(void);
switch_status_t mod_nats_metrics_start(void);
void mod_nats_metrics_stop(void);
void mod_nats_events_unbind(void);
void mod_nats_events_shutdown(void);
void mod_nats_events_stop(void);
void mod_nats_events_rebind(void);
void mod_nats_events_send_result(const char *ctrl_uuid, const char *rpc_id, int rpc_id_is_number, cJSON *result);
/* Lease expiry announcement: old owner mailbox + public event.ownerlost. */
void mod_nats_events_publish_ownerlost(const char *uuid, const char *ctrl_uuid);
void mod_nats_event_fill_channel_params(switch_event_t *event, cJSON *params, const char *uuid);

/* mod_nats.c */
switch_status_t mod_nats_config_reload(void);
/* Copy urls masking embedded user:pass credentials for logs/CLI. */
const char *mod_nats_mask_urls(char *buf, size_t buflen, const char *urls);

#endif /* MOD_NATS_H */
