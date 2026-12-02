/* Syntax-validation stub: pretends to be FreeSWITCH's switch.h so cl /Zs
 * can typecheck mod_nats without a configured FS build tree. Only the API
 * surface the module uses is declared. Semantics are NOT checked.
 * See tests/syntax_check.bat. */
#ifndef SWITCH_H_STUB
#define SWITCH_H_STUB

#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <stdarg.h>
#include <stddef.h>
#include <ctype.h>
#include <time.h>
#include <stdint.h>

#include "switch_cJSON.h"

#define SWITCH_BEGIN_EXTERN_C
#define SWITCH_END_EXTERN_C

/* forward types */
typedef int switch_status_t;
typedef int switch_bool_t;
typedef int switch_time_t;
typedef int switch_log_level_t;
typedef int switch_event_types_t;
typedef int switch_interval_time_t;
typedef void (*switch_hash_t_destructor_t)(void *);
struct apr_pool;
typedef struct apr_pool switch_memory_pool_t;
typedef struct switch_stream_handle switch_stream_handle_t;
typedef struct switch_core_session switch_core_session_t;
typedef struct switch_channel switch_channel_t;
typedef struct switch_event switch_event_t;
typedef struct switch_event_header switch_event_header_t;
typedef struct switch_hash switch_hash_t;
typedef struct switch_queue switch_queue_t;
typedef struct switch_mutex switch_mutex_t;
typedef struct switch_thread switch_thread_t;
typedef struct switch_threadattr switch_threadattr_t;
typedef struct switch_api_interface switch_api_interface_t;
typedef struct switch_loadable_module_interface switch_loadable_module_interface_t;
typedef struct switch_scheduler_task switch_scheduler_task_t;

#define SWITCH_STATUS_SUCCESS 0
#define SWITCH_STATUS_FALSE 1
#define SWITCH_STATUS_GENERR 2
#define SWITCH_STATUS_MEMERR 3
#define SWITCH_STATUS_NOTFOUND 4
#define SWITCH_STATUS_NOTIMPL 5
#define SWITCH_STATUS_TIMEOUT 6
#define SWITCH_STATUS_UNLOAD 7
#define SWITCH_MUTEX_NESTED 0
#define SWITCH_THREAD_STACKSIZE (512 * 1024)
#define SWITCH_TRUE 1
#define SWITCH_FALSE 0
#define SWITCH_UUID_FORMATTED_LENGTH 37
#define SWITCH_CHANNEL_LOG ((void*)0)
#define SWITCH_LOG_CONSOLE 0
#define SWITCH_LOG_DEBUG 1
#define SWITCH_LOG_INFO 2
#define SWITCH_LOG_NOTICE 3
#define SWITCH_LOG_WARNING 4
#define SWITCH_LOG_ERROR 5
#define SWITCH_LOG_CRIT 6
#define SWITCH_STACK_BOTTOM 0
#define SWITCH_STACK_TOP 1

enum {
	SWITCH_EVENT_ALL = 0,
	SWITCH_EVENT_CHANNEL_CREATE,
	SWITCH_EVENT_CHANNEL_DESTROY,
	SWITCH_EVENT_CHANNEL_STATE,
	SWITCH_EVENT_CHANNEL_ANSWER,
	SWITCH_EVENT_CHANNEL_HANGUP,
	SWITCH_EVENT_CHANNEL_HANGUP_COMPLETE,
	SWITCH_EVENT_CHANNEL_BRIDGE,
	SWITCH_EVENT_CHANNEL_UNBRIDGE,
	SWITCH_EVENT_CHANNEL_PROGRESS,
	SWITCH_EVENT_CHANNEL_PROGRESS_MEDIA,
	SWITCH_EVENT_DTMF,
	SWITCH_EVENT_DETECTED_SPEECH,
	SWITCH_EVENT_LOG,
	SWITCH_EVENT_CUSTOM,
	SWITCH_EVENT_CHANNEL_DATA,
	SWITCH_EVENT_CDR,
	SWITCH_EVENT_BACKGROUND_JOB,
	SWITCH_EVENT_CHANNEL_EXECUTE
};

#define SSHF_FREE_ARG 0x1
#define SWITCH_EVENT_SUBCLASS_ANY NULL
#define SWITCH_EVENT_REQUEST_PARAMS SWITCH_EVENT_CUSTOM
typedef enum {
	SWITCH_CAUSE_NONE = 0,
	SWITCH_CAUSE_NORMAL_CLEARING = 1,
	SWITCH_CAUSE_NO_ANSWER = 19,
	SWITCH_CAUSE_USER_BUSY = 17,
	SWITCH_CAUSE_CALL_REJECTED = 21
} switch_call_cause_t;
#define SCSC_SESSIONS_PEAK 0
#define SCSC_SPS_PEAK 1
#define SCSC_LAST_MAX_SESSIONS 2
#define SCSC_MAX_SESSIONS 3
#define SCSC_SPS 4
int switch_core_stats_ctl(int s);
typedef enum {
	SOF_NONE = 0
} switch_originate_flag_t;
typedef struct switch_application_interface switch_application_interface_t;
const char *switch_channel_cause2str(int cause);
const char *switch_core_session_get_uuid(switch_core_session_t *s);
switch_status_t switch_ivr_park_session(switch_core_session_t *s);
switch_status_t switch_event_add_header(switch_event_t *e, int stack, const char *n, const char *fmt, ...);
switch_status_t switch_event_add_body(switch_event_t *e, int stack, const char *fmt, ...);
int switch_separate_string(char *buf, char delim, char **array, int max);
const char *switch_core_session_get_uuid(switch_core_session_t *s);
switch_status_t switch_ivr_park_session(switch_core_session_t *s);
switch_status_t switch_event_add_header(switch_event_t *e, int stack, const char *n, const char *fmt, ...);
switch_status_t switch_event_add_body(switch_event_t *e, int stack, const char *fmt, ...);
int switch_separate_string(char *buf, char delim, char **array, int max);
void stub_log(const char *file, const char *func, int line, const char *fmt, ...);
#define switch_log_printf(channel, level, ...) stub_log(__FILE__, __func__, __LINE__, __VA_ARGS__)
switch_status_t switch_ivr_record_session_event(switch_core_session_t *s, const char *file, int limit, void *fh, void *events);
switch_status_t switch_ivr_stop_record_session(switch_core_session_t *s, const char *file);
switch_status_t switch_ivr_record_session_pause(switch_core_session_t *s, const char *file, int pause);
switch_status_t switch_ivr_record_session_mask(switch_core_session_t *s, const char *file, int mask);
switch_status_t switch_ivr_stop_detect_speech(switch_core_session_t *s);
switch_status_t switch_ivr_pause_detect_speech(switch_core_session_t *s);
switch_status_t switch_ivr_resume_detect_speech(switch_core_session_t *s);
switch_status_t switch_ivr_detect_speech_init(switch_core_session_t *s, const char *engine, const char *dest, void *mh);
switch_status_t switch_ivr_set_param_detect_speech(switch_core_session_t *s, const char *param, const char *val);
switch_status_t switch_ivr_detect_speech_load_grammar(switch_core_session_t *s, const char *grammar, const char *dest);
switch_status_t switch_core_session_receive_message(switch_core_session_t *s, void *msg);
#define SWITCH_LOG_UNINIT -1

typedef enum {
	SMF_NONE = 0,
	SMF_REBRIDGE = (1 << 0),
	SMF_ECHO_ALEG = (1 << 1),
	SMF_ECHO_BLEG = (1 << 2),
	SMF_EXEC_INLINE = (1 << 3),
	SMF_PRIORITY = (1 << 4),
	SMF_LOCK = (1 << 5),
	SMF_HOLD_BLEG = (1 << 6),
	SMF_LOOP = (1 << 7),
	SMF_READ = (1 << 8)
} switch_media_flag_t;

#define CF_BREAK 0

/* module macros */
#define SWITCH_MODULE_LOAD_FUNCTION(name) switch_status_t name(switch_loadable_module_interface_t **module_interface, switch_memory_pool_t *pool)
#define SWITCH_MODULE_SHUTDOWN_FUNCTION(name) switch_status_t name(void)
typedef struct switch_loadable_module_function_table {
	int switch_api_version;
	switch_status_t (*load)(switch_loadable_module_interface_t **, switch_memory_pool_t *);
	switch_status_t (*shutdown)(void);
	switch_status_t (*runtime)(void);
	unsigned int flags;
} switch_loadable_module_function_table_t;
#define SWITCH_MODULE_DEFINITION_EX(name, load, shutdown, runtime, flags) static const char modname[] = #name; switch_loadable_module_function_table_t name##_module_interface = { 5, load, shutdown, runtime, flags }
#define SWITCH_MODULE_DEFINITION(name, load, shutdown, runtime) SWITCH_MODULE_DEFINITION_EX(name, load, shutdown, runtime, 0)
#define SWITCH_ADD_API(api_int, int_name, desc, funcptr, syntax) do { api_int = NULL; } while (0)
#define SWITCH_STANDARD_API(name) switch_status_t name(switch_stream_handle_t *stream, const char *cmd, switch_core_session_t *session)
#define SWITCH_THREAD_FUNC
#define SWITCH_DECLARE(type) type
#define SWITCH_DECLARE_NONSTD(type) type
#define zstr(x) ((x) ? ((*(x) == '\0') ? 1 : 0) : 1)
#define zstr_buf(x) zstr(x)
#define switch_core_uptime() ((switch_time_t) 0)

struct switch_stream_handle {
	switch_status_t (*write_function)(struct switch_stream_handle *handle, const char *fmt, ...);
	void *data;
};
struct switch_event_header {
	char *name;
	char *value;
	struct switch_event_header *next;
};
struct switch_event {
	int event_id;
	char *subclass_name;
	char *body;
	struct switch_event_header *headers;
};
struct switch_scheduler_task {
	char *name;
	char *group;
	uint32_t task_id;
	time_t created;
	time_t run_time;
	time_t next_run_time;
	uint32_t recurring;
	void *cmd_arg;
};

switch_status_t switch_mutex_lock(switch_mutex_t *m);
switch_status_t switch_mutex_unlock(switch_mutex_t *m);
switch_status_t switch_mutex_init(switch_mutex_t **m, unsigned int flags, switch_memory_pool_t *p);
switch_status_t switch_queue_create(switch_queue_t **q, unsigned int capacity, switch_memory_pool_t *p);
switch_status_t switch_queue_trypush(switch_queue_t *q, void *data);
switch_status_t switch_queue_push(switch_queue_t *q, void *data);
switch_status_t switch_queue_pop(switch_queue_t *q, void **data);
switch_status_t switch_queue_pop_timeout(switch_queue_t *q, void **data, switch_interval_time_t timeout);
switch_status_t switch_queue_trypop(switch_queue_t *q, void **data);
switch_status_t switch_queue_interrupt_all(switch_queue_t *q);
unsigned int switch_queue_size(switch_queue_t *q);
switch_status_t switch_thread_create(switch_thread_t **t, switch_threadattr_t *a, void *(*fn)(switch_thread_t *, void *), void *data, switch_memory_pool_t *p);
switch_status_t switch_thread_join(switch_status_t *st, switch_thread_t *t);
switch_status_t switch_threadattr_create(switch_threadattr_t **a, switch_memory_pool_t *p);
switch_status_t switch_threadattr_stacksize_set(switch_threadattr_t *a, int size);
switch_status_t switch_sleep(switch_interval_time_t us);
switch_time_t switch_time_now(void);
void switch_uuid_str(char *buf, int len);
const char *switch_str_nil(const char *s);
char *switch_copy_string(char *dst, const char *src, size_t dst_size);
char *switch_stristr(const char *s1, const char *s2);
void *switch_core_hash_find(switch_hash_t *h, const char *k);
switch_status_t switch_core_hash_insert(switch_hash_t *h, const char *k, void *v);
switch_status_t switch_core_hash_insert_destructor(switch_hash_t *h, const char *k, void *v, switch_hash_t_destructor_t destructor);
switch_status_t switch_core_hash_delete(switch_hash_t *h, const char *k);
switch_status_t switch_core_hash_init(switch_hash_t **h);
switch_status_t switch_core_hash_destroy(switch_hash_t **h);
uint32_t switch_scheduler_add_task(time_t when, void (*fn)(switch_scheduler_task_t *), const char *name, const char *group, int dst, void *cmd_arg, int flags);
switch_status_t switch_scheduler_del_task_id(uint32_t id);
switch_status_t switch_scheduler_del_task_group(const char *group);
int switch_core_session_count(void);
switch_core_session_t *switch_core_session_locate(const char *uuid);
switch_status_t switch_core_session_rwunlock(switch_core_session_t *s);
switch_channel_t *switch_core_session_get_channel(switch_core_session_t *s);
const char *switch_channel_get_variable(switch_channel_t *c, const char *v);
switch_status_t switch_channel_set_variable(switch_channel_t *c, const char *v, const char *val);
const char *switch_channel_get_partner_uuid(switch_channel_t *c);
void switch_channel_set_flag_value(switch_channel_t *c, int flag, int val);
#define switch_channel_set_flag(c, f) switch_channel_set_flag_value((c), (f), 0)
switch_status_t switch_ivr_broadcast(const char *uuid, const char *app, switch_media_flag_t flags);
switch_status_t switch_ivr_hold_uuid(const char *uuid, const char *moh, switch_bool_t flag);
switch_status_t switch_ivr_unhold_uuid(const char *uuid);
switch_status_t switch_ivr_uuid_bridge(const char *a, const char *b);
switch_status_t switch_ivr_session_audio(switch_core_session_t *s, const char *cmd, const char *level, int x);
switch_status_t switch_ivr_stop_session_audio(switch_core_session_t *s);
switch_status_t switch_ivr_session_transfer(switch_core_session_t *s, const char *dest, const char *dp, const char *ctx);
switch_status_t switch_ivr_record_session(switch_core_session_t *s, const char *file, int limit, void *fh);
switch_status_t switch_ivr_detect_speech(switch_core_session_t *s, const char *engine, const char *grammar, const char *dest, void *mh);
void *switch_loadable_module_get_application_interface(const char *name);
void switch_loadable_module_unprotect_interface(void *i);
#define UNPROTECT_INTERFACE(x) switch_loadable_module_unprotect_interface(x)
const char *switch_event_name(int id);
const char *switch_event_get_header(switch_event_t *e, const char *n);
switch_status_t switch_event_create(switch_event_t **e, int id);
switch_status_t switch_event_bind(const char *id, int event_id, const char *subclass_name, void (*fn)(switch_event_t *), void *user_data);
switch_status_t switch_event_unbind_callback(void (*fn)(switch_event_t *));
void switch_event_destroy(switch_event_t **e);
switch_status_t switch_event_dup(switch_event_t **dup, switch_event_t *e);
switch_status_t switch_event_add_header_string(switch_event_t *e, int stack, const char *n, const char *v);
switch_status_t switch_event_fire(switch_event_t **e);
switch_status_t switch_console_set_complete(const char *s);
switch_loadable_module_interface_t *switch_loadable_module_create_module_interface(switch_memory_pool_t *p, const char *name);
/* switch_xml minimal surface (config parsing) */
struct switch_xml { struct switch_xml *next; struct switch_xml *parent; };
typedef struct switch_xml *switch_xml_t;
typedef struct switch_xml *switch_xml;
switch_xml_t switch_xml_open_cfg(const char *file, switch_xml_t *top, switch_memory_pool_t *pool);
switch_xml_t switch_xml_child(switch_xml_t xml, const char *name);
switch_xml_t switch_xml_next(switch_xml_t xml);
const char *switch_xml_attr(switch_xml_t xml, const char *name);
const char *switch_xml_attr_soft(switch_xml_t xml, const char *name);
const char *switch_xml_txt(switch_xml_t xml);
void switch_xml_free(switch_xml_t xml);

#endif /* SWITCH_H_STUB */
