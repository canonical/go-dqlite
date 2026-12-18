//go:build linux && !nosqlite3

package telemetry

/*
#cgo LDFLAGS: -lsqlite3 -lpthread

#include <dqlite.h>

#include <errno.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <threads.h>
#include <unistd.h>
#include <sqlite3.h>
#include <sys/eventfd.h>

#define DQLITE_TELEMETRY_SQL_MAX 255
#define DQLITE_TELEMETRY_STR_SIZE (DQLITE_TELEMETRY_SQL_MAX + 1)

typedef enum {
	DQLITE_TELEMETRY_EVENT_STMT    = 1,
	DQLITE_TELEMETRY_EVENT_DROPPED = 2,
} dqlite_telemetry_event_type;

typedef struct {
	int64_t     duration_ns;
	int32_t     cache_write;
	int32_t     cache_hit;
	int32_t     cache_miss;
	int32_t     cache_spill;
	const char *sql; // points into str_pool in stored slots; transient in pushed copies
} dqlite_telemetry_stmt;

typedef struct {
	uint64_t count;
} dqlite_telemetry_dropped;

typedef struct {
	uint8_t type;
	union {
		dqlite_telemetry_stmt    stmt;
		dqlite_telemetry_dropped dropped;
	} data;
} dqlite_telemetry_event;

typedef struct dqlite_telemetry_ring {
	// Immutable configuration and reader-owned state (not protected by write_mu).
	uint64_t         cap;
	sqlite3_vfs     *vfs; // paired VFS, assigned on activation
	int64_t          sql_threshold_ns;
	int              efd;
	_Atomic uint64_t read_pos;

	// Writer state, protected by write_mu.
	mtx_t    write_mu;
	uint64_t write_pos;
	uint64_t dropped;

	// Ring slots and their 1:1 string pool (str_pool is NULL when SQL capture is off).
	dqlite_telemetry_event *slots;
	char                   *str_pool;
} dqlite_telemetry_ring;

// Mock of the future dqlite per-node extension API. Older dqlite versions
// support a single node, so this mock mirrors one node at a time.
typedef struct dqlite_telemetry_extension dqlite_telemetry_extension;

typedef int (*dqlite_sqlite_extension)(sqlite3 *db, dqlite_node *node,
                                       char **pzErrMsg,
                                       const struct sqlite3_api_routines *pThunk);

struct dqlite_telemetry_extension {
	dqlite_sqlite_extension     fn;
	void                       *ctx;
	dqlite_telemetry_extension *next;
};

typedef struct {
	dqlite_node                *node;
	sqlite3_vfs                *vfs;
	dqlite_telemetry_ring      *ring;
	dqlite_telemetry_extension *extensions;
} dqlite_telemetry_mock;

static once_flag             g_once = ONCE_FLAG_INIT;
static mtx_t                 g_mu;
static dqlite_telemetry_mock g_mock;
static int                   g_auto_registered = 0;

static void init_mutex(void) {
	mtx_init(&g_mu, mtx_plain);
}

// is_dqlite_vfs checks whether vfs->zName matches "dqlite-<N>" where <N> is a
// positive base-10 integer (no leading zero, no sign, no trailing characters)
// that fits in uint64_t.
static int is_dqlite_vfs(const sqlite3_vfs *vfs) {
	if (vfs == NULL || vfs->zName == NULL || strncmp(vfs->zName, "dqlite-", 7) != 0) {
		return 0;
	}
	const char *p = vfs->zName + 7;
	if (*p < '1' || *p > '9') {
		return 0;
	}
	uint64_t val = 0;
	for (; *p != '\0'; ++p) {
		if (*p < '0' || *p > '9') {
			return 0;
		}
		uint64_t digit = (uint64_t)(*p - '0');
		if (val > (UINT64_MAX - digit) / 10) {
			return 0;
		}
		val = val * 10 + digit;
	}
	(void)val;
	return 1;
}

static void ring_push_stmt(dqlite_telemetry_ring *rb, const dqlite_telemetry_stmt *stmt) {
	mtx_lock(&rb->write_mu);

	uint64_t w = rb->write_pos;
	uint64_t r = atomic_load_explicit(&rb->read_pos, memory_order_acquire);
	uint64_t free_slots = rb->cap - (w - r);
	uint64_t needed = rb->dropped != 0 ? 2 : 1;

	if (free_slots < needed) {
		rb->dropped++;
		mtx_unlock(&rb->write_mu);
		return;
	}

	if (rb->dropped != 0) {
		dqlite_telemetry_event *dslot = &rb->slots[w % rb->cap];
		dslot->type = DQLITE_TELEMETRY_EVENT_DROPPED;
		dslot->data.dropped.count = rb->dropped;
		rb->dropped = 0;
		w++;
	}

	uint64_t idx = w % rb->cap;
	dqlite_telemetry_event *slot = &rb->slots[idx];
	dqlite_telemetry_stmt ev = *stmt;
	ev.sql = NULL;
	if (stmt->sql != NULL && rb->str_pool != NULL &&
	    rb->sql_threshold_ns >= 0 && stmt->duration_ns >= rb->sql_threshold_ns) {
		char *dst = rb->str_pool + idx * DQLITE_TELEMETRY_STR_SIZE;
		size_t n = strnlen(stmt->sql, DQLITE_TELEMETRY_SQL_MAX);
		memcpy(dst, stmt->sql, n);
		dst[n] = '\0';
		ev.sql = dst;
	}
	slot->type = DQLITE_TELEMETRY_EVENT_STMT;
	slot->data.stmt = ev;

	rb->write_pos = w + 1;
	mtx_unlock(&rb->write_mu);

	ssize_t n = write(rb->efd, &needed, sizeof(needed));
	(void)n;
}

static int dqlite_telemetry_trace_callback(unsigned int event, void *pCtx, void *P, void *X) {
	if (event == SQLITE_TRACE_PROFILE) {
		sqlite3_vfs *vfs = (sqlite3_vfs *)pCtx;
		sqlite3_stmt *stmt = (sqlite3_stmt *)P;
		sqlite3 *db = sqlite3_db_handle(stmt);
		sqlite3_int64 duration_ns = *(sqlite3_int64 *)X;

		int hi = 0;
		int cache_write = 0, cache_hit = 0, cache_miss = 0, cache_spill = 0;
		sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_WRITE, &cache_write, &hi, 1);
		sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_HIT,   &cache_hit,   &hi, 1);
		sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_MISS,  &cache_miss,  &hi, 1);
		sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_SPILL, &cache_spill, &hi, 1);

		dqlite_telemetry_stmt ev;
		memset(&ev, 0, sizeof(ev));
		ev.duration_ns = (int64_t)duration_ns;
		ev.cache_write = (int32_t)cache_write;
		ev.cache_hit   = (int32_t)cache_hit;
		ev.cache_miss  = (int32_t)cache_miss;
		ev.cache_spill = (int32_t)cache_spill;
		ev.sql         = sqlite3_sql(stmt);

		call_once(&g_once, init_mutex);
		mtx_lock(&g_mu);
		dqlite_telemetry_ring *rb = g_mock.ring;
		if (rb != NULL && rb->vfs == vfs) {
			ring_push_stmt(rb, &ev);
		}
		mtx_unlock(&g_mu);
		return SQLITE_OK;
	}

	return SQLITE_OK;
}

// dqlite_telemetry_instrument_connection is invoked by the mock node extension
// dispatcher with the node passed right after db.
static int dqlite_telemetry_instrument_connection(sqlite3 *db, dqlite_node *node,
                                                   char **pzErrMsg,
                                                   const struct sqlite3_api_routines *pThunk) {
	(void)pzErrMsg;
	(void)pThunk;

	if (node == NULL || node != g_mock.node || g_mock.ring == NULL) {
		return SQLITE_OK;
	}

	sqlite3_vfs *vfs = NULL;
	if (sqlite3_file_control(db, "main", SQLITE_FCNTL_VFS_POINTER, &vfs) != SQLITE_OK || vfs == NULL) {
		return SQLITE_OK;
	}
	if (vfs != g_mock.vfs) {
		return SQLITE_OK;
	}

	return sqlite3_trace_v2(db, SQLITE_TRACE_PROFILE,
	                        dqlite_telemetry_trace_callback, vfs);
}

// SQLite auto-extension trampoline: dispatches to the extensions registered on
// the mock dqlite node, injecting the node pointer after db.
static int dqlite_telemetry_auto_extension(sqlite3 *db, char **pzErrMsg,
                                           const struct sqlite3_api_routines *pThunk) {
	call_once(&g_once, init_mutex);
	mtx_lock(&g_mu);
	int rc = SQLITE_OK;
	for (dqlite_telemetry_extension *e = g_mock.extensions; e != NULL; e = e->next) {
		rc = e->fn(db, g_mock.node, pzErrMsg, pThunk);
		if (rc != SQLITE_OK) {
			break;
		}
	}
	mtx_unlock(&g_mu);
	return rc;
}

// Mock of the future per-node extension registration API.
static int dqlite_node_add_sqlite_extension(dqlite_node *node,
                                            dqlite_sqlite_extension ext,
                                            void *ctx) {
	if (node == NULL || ext == NULL) {
		return SQLITE_MISUSE;
	}
	call_once(&g_once, init_mutex);
	mtx_lock(&g_mu);
	if (g_mock.node == NULL) {
		g_mock.node = node;
	} else if (g_mock.node != node) {
		mtx_unlock(&g_mu);
		return SQLITE_MISUSE; // single-node mock
	}
	for (dqlite_telemetry_extension *e = g_mock.extensions; e != NULL; e = e->next) {
		if (e->fn == ext) {
			mtx_unlock(&g_mu);
			return SQLITE_MISUSE; // same extension already registered
		}
	}
	dqlite_telemetry_extension *entry =
		(dqlite_telemetry_extension *)malloc(sizeof(*entry));
	if (entry == NULL) {
		mtx_unlock(&g_mu);
		return SQLITE_NOMEM;
	}
	entry->fn = ext;
	entry->ctx = ctx;
	entry->next = g_mock.extensions;
	g_mock.extensions = entry;

	if (!g_auto_registered) {
		int rc = sqlite3_auto_extension((void (*)(void))dqlite_telemetry_auto_extension);
		if (rc != SQLITE_OK) {
			g_mock.extensions = entry->next;
			free(entry);
			mtx_unlock(&g_mu);
			return rc;
		}
		g_auto_registered = 1;
	}
	mtx_unlock(&g_mu);
	return SQLITE_OK;
}

static void *dqlite_node_remove_sqlite_extension(dqlite_node *node,
                                                 dqlite_sqlite_extension ext) {
	if (node == NULL || ext == NULL) {
		return NULL;
	}
	call_once(&g_once, init_mutex);
	mtx_lock(&g_mu);
	void *ctx = NULL;
	if (g_mock.node == node) {
		dqlite_telemetry_extension **pp = &g_mock.extensions;
		while (*pp != NULL) {
			if ((*pp)->fn == ext) {
				dqlite_telemetry_extension *entry = *pp;
				*pp = entry->next;
				ctx = entry->ctx;
				free(entry);
				break;
			}
			pp = &(*pp)->next;
		}
	}
	if (g_mock.extensions == NULL && g_auto_registered) {
		sqlite3_cancel_auto_extension((void (*)(void))dqlite_telemetry_auto_extension);
		g_auto_registered = 0;
	}
	mtx_unlock(&g_mu);
	return ctx;
}

static dqlite_telemetry_ring *ring_create(uint64_t cap, int64_t sql_threshold_ns, int *err_out) {
	dqlite_telemetry_ring *rb = (dqlite_telemetry_ring *)calloc(1, sizeof(dqlite_telemetry_ring));
	if (rb == NULL) {
		*err_out = ENOMEM;
		return NULL;
	}

	rb->slots = (dqlite_telemetry_event *)calloc((size_t)cap, sizeof(dqlite_telemetry_event));
	if (rb->slots == NULL) {
		free(rb);
		*err_out = ENOMEM;
		return NULL;
	}

	if (sql_threshold_ns >= 0) {
		rb->str_pool = (char *)malloc((size_t)cap * DQLITE_TELEMETRY_STR_SIZE);
		if (rb->str_pool == NULL) {
			free(rb->slots);
			free(rb);
			*err_out = ENOMEM;
			return NULL;
		}
	}

	if (mtx_init(&rb->write_mu, mtx_plain) != thrd_success) {
		*err_out = ENOMEM;
		free(rb->str_pool);
		free(rb->slots);
		free(rb);
		return NULL;
	}

	int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
	if (fd < 0) {
		*err_out = errno;
		mtx_destroy(&rb->write_mu);
		free(rb->str_pool);
		free(rb->slots);
		free(rb);
		return NULL;
	}
	rb->efd = fd;

	atomic_init(&rb->read_pos, 0);
	rb->write_pos = 0;
	rb->dropped = 0;
	rb->cap = cap;
	rb->sql_threshold_ns = sql_threshold_ns;
	return rb;
}

static int ring_activate(dqlite_telemetry_ring *rb, dqlite_node *node) {
	if (node == NULL) {
		return SQLITE_MISUSE;
	}
	call_once(&g_once, init_mutex);

	mtx_lock(&g_mu);
	if (g_mock.ring != NULL) {
		mtx_unlock(&g_mu);
		return SQLITE_ERROR;
	}

	// Older dqlite versions support a single node: require exactly one
	// registered dqlite-<N> VFS and pair the ring with it.
	sqlite3_vfs *found = NULL;
	int count = 0;
	for (sqlite3_vfs *v = sqlite3_vfs_find(NULL); v != NULL; v = v->pNext) {
		if (!is_dqlite_vfs(v)) {
			continue;
		}
		count++;
		if (count == 1) {
			found = v;
		}
	}
	if (count != 1) {
		mtx_unlock(&g_mu);
		return SQLITE_ERROR;
	}

	g_mock.node = node;
	g_mock.vfs = found;
	g_mock.ring = rb;
	rb->vfs = found;
	mtx_unlock(&g_mu);

	int rc = dqlite_node_add_sqlite_extension(node, dqlite_telemetry_instrument_connection, rb);
	if (rc != SQLITE_OK) {
		mtx_lock(&g_mu);
		if (g_mock.ring == rb) {
			g_mock.node = NULL;
			g_mock.vfs = NULL;
			g_mock.ring = NULL;
		}
		rb->vfs = NULL;
		mtx_unlock(&g_mu);
		return rc;
	}
	return SQLITE_OK;
}

static void ring_deactivate(dqlite_telemetry_ring *rb) {
	call_once(&g_once, init_mutex);
	mtx_lock(&g_mu);
	dqlite_node *node = g_mock.node;
	mtx_unlock(&g_mu);

	void *ctx = dqlite_node_remove_sqlite_extension(node, dqlite_telemetry_instrument_connection);
	(void)ctx; // ctx is rb; its lifetime is managed by ring_destroy.

	mtx_lock(&g_mu);
	if (g_mock.ring == rb) {
		g_mock.node = NULL;
		g_mock.vfs = NULL;
		g_mock.ring = NULL;
	}
	rb->vfs = NULL;
	mtx_unlock(&g_mu);
}

// ring_drain_n copies exactly count events starting at read_pos into
// out_events (and any captured SQL into out_strs), then advances read_pos.
// Caller guarantees count events were signaled via eventfd.
static void ring_drain_n(dqlite_telemetry_ring *rb,
                         dqlite_telemetry_event *out_events,
                         char *out_strs,
                         size_t count) {
	uint64_t r = atomic_load_explicit(&rb->read_pos, memory_order_relaxed);
	for (size_t i = 0; i < count; ++i) {
		uint64_t idx = (r + i) % rb->cap;
		dqlite_telemetry_event ev = rb->slots[idx];
		char *dst = out_strs + i * DQLITE_TELEMETRY_STR_SIZE;
		if (ev.type == DQLITE_TELEMETRY_EVENT_STMT && ev.data.stmt.sql != NULL) {
			size_t n = strnlen(ev.data.stmt.sql, DQLITE_TELEMETRY_SQL_MAX);
			memcpy(dst, ev.data.stmt.sql, n);
			dst[n] = '\0';
		} else {
			dst[0] = '\0';
		}
		out_events[i] = ev;
	}
	atomic_store_explicit(&rb->read_pos, r + count, memory_order_release);
}

static void ring_destroy(dqlite_telemetry_ring *rb) {
	if (rb == NULL) {
		return;
	}
	mtx_destroy(&rb->write_mu);
	free(rb->str_pool);
	free(rb->slots);
	free(rb);
}
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	dqlite "github.com/canonical/go-dqlite/v3"
)

const cStrSize = int(C.DQLITE_TELEMETRY_STR_SIZE)

type eventRing struct {
	rb     *C.dqlite_telemetry_ring
	file   *os.File
	evBuf  []C.dqlite_telemetry_event
	strBuf []byte
	node   atomic.Pointer[dqlite.Node]
}

func openEventRing(capacity int, sqlThresholdNs int64) (*eventRing, error) {
	var cErr C.int
	rb := C.ring_create(C.uint64_t(capacity), C.int64_t(sqlThresholdNs), &cErr)
	if rb == nil {
		return nil, fmt.Errorf("telemetry: creating ring buffer: %w", syscall.Errno(cErr))
	}

	f := os.NewFile(uintptr(rb.efd), "dqlite-telemetry-eventfd")
	return &eventRing{
		rb:   rb,
		file: f,
	}, nil
}

func (r *eventRing) activate(node *dqlite.Node) error {
	r.node.Store(node)
	rc := C.ring_activate(r.rb, (*C.dqlite_node)(node.CNode()))
	if rc != C.SQLITE_OK {
		r.node.Store(nil)
		return fmt.Errorf("telemetry: activating ring buffer: %s", C.GoString(C.sqlite3_errstr(rc)))
	}
	return nil
}

func (r *eventRing) wait() (uint64, error) {
	var b [8]byte
	if _, err := r.file.Read(b[:]); err != nil {
		return 0, err
	}
	count := binary.LittleEndian.Uint64(b[:])
	if count == 0 {
		return 0, errors.New("telemetry: eventfd read returned zero")
	}
	return count, nil
}

func (r *eventRing) drainN(dst []rawEvent, count int) {
	if count == 0 {
		return
	}
	if cap(r.evBuf) < count {
		r.evBuf = make([]C.dqlite_telemetry_event, count)
		r.strBuf = make([]byte, count*cStrSize)
	}
	evBuf := r.evBuf[:count]
	strBuf := r.strBuf[:count*cStrSize]
	C.ring_drain_n(r.rb, &evBuf[0], (*C.char)(unsafe.Pointer(&strBuf[0])), C.size_t(count))
	for i := range count {
		ev := &evBuf[i]
		switch ev._type {
		case C.DQLITE_TELEMETRY_EVENT_STMT:
			s := (*C.dqlite_telemetry_stmt)(unsafe.Pointer(&ev.data[0]))
			off := i * cStrSize
			var sql string
			if strBuf[off] != 0 {
				if end := bytes.IndexByte(strBuf[off:off+cStrSize], 0); end >= 0 {
					sql = string(strBuf[off : off+end])
				} else {
					sql = string(strBuf[off : off+cStrSize])
				}
			}
			dst[i] = rawEvent{
				kind: eventSQLiteStmt,
				stmt: StatementEvent{
					Node:            r.node.Load(),
					Duration:        time.Duration(s.duration_ns),
					PageCacheWrites: int32(s.cache_write),
					PageCacheHits:   int32(s.cache_hit),
					PageCacheMisses: int32(s.cache_miss),
					PageCacheSpills: int32(s.cache_spill),
					SQL:             sql,
				},
			}
		case C.DQLITE_TELEMETRY_EVENT_DROPPED:
			d := (*C.dqlite_telemetry_dropped)(unsafe.Pointer(&ev.data[0]))
			dst[i] = rawEvent{
				kind:    eventDropped,
				dropped: uint64(d.count),
			}
		}
	}
}

func (r *eventRing) deactivate() {
	C.ring_deactivate(r.rb)
}

// wake unblocks wait() without writing a synthetic count into eventfd.
func (r *eventRing) wake() {
	_ = r.file.SetReadDeadline(time.Unix(1, 0))
}

func (r *eventRing) destroy() {
	_ = r.file.Close()
	C.ring_destroy(r.rb)
}
