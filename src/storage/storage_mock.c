/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* In-memory reference storage engine.
 *
 * Keeps serialized values in a per-database chained hash table. It links only
 * against storage.h and zmalloc, so unit tests can build it on its own. */

#include "storage.h"
#include "zmalloc.h"

#include <assert.h>
#include <stdlib.h>
#include <string.h>

#define MOCK_BUCKETS 1024
/* Maximum submitted requests awaiting execution before STORAGE_WOULDBLOCK. */
#define MOCK_MAX_INFLIGHT 256
/* Maximum executed requests awaiting a drain by poll_completions. */
#define MOCK_MAX_COMPLETED 256

typedef struct mockRecord {
    char *key;
    size_t klen;
    char *val;
    size_t vlen;
    struct mockRecord *next;
} mockRecord;

typedef struct mockDb {
    mockRecord *buckets[MOCK_BUCKETS];
} mockDb;

/* A queued async request. */
typedef struct mockRequest {
    storageOpType op;
    uint32_t db_id;
    char *key;
    size_t key_len;
    const valkeyObject *entry;
    storageRequestContext *request;
} mockRequest;

/* The single storage engine instance. A storage engine is a process-wide
 * singleton, so its state lives here rather than behind a handle.
 *
 * The async path uses two rings. A submitted request lands in the request
 * ring. Execution retires it into the completion ring, from which completions
 * are drained to the caller. */
static struct {
    storageConfig cfg;
    mockDb *dbs;
    uint32_t num_databases;

    /* Submitted, not yet executed. */
    mockRequest requests[MOCK_MAX_INFLIGHT];
    int requests_head;
    int requests_len;

    /* Executed, not yet drained. */
    storageCompletion completions[MOCK_MAX_COMPLETED];
    int completions_head;
    int completions_len;

    /* Set while paused. */
    bool is_paused;

    /* The counters INFO reports. Everything here runs on the main thread, so
     * INFO reads them as they are. */
    struct {
        /* Number of records stored. */
        uint64_t total_num_items;
        /* Bytes the stored records take up. */
        uint64_t allocated_db_size_bytes;
    } stats;
} mock;

/* FNV-1a hash. */
static size_t mockHash(const char *p, size_t len) {
    size_t h = 1469598103934665603ULL;
    for (size_t i = 0; i < len; i++) {
        h ^= (unsigned char)p[i];
        h *= 1099511628211ULL;
    }
    return h % MOCK_BUCKETS;
}

static mockRecord **mockFindSlot(uint32_t db_id, const char *key, size_t klen) {
    mockRecord **slot = &mock.dbs[db_id].buckets[mockHash(key, klen)];
    while (*slot) {
        if ((*slot)->klen == klen && memcmp((*slot)->key, key, klen) == 0) return slot;
        slot = &(*slot)->next;
    }
    return slot; /* Points at NULL terminator, ready for insertion. */
}

static void mockFreeRecord(mockRecord *r) {
    free(r->key);
    free(r->val);
    free(r);
}

/* Allocation failure is fatal, matching the zmalloc contract the rest of the
 * valkey server runs under. */
static void *mockAlloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (p == NULL) abort();
    return p;
}

/* ---------------------------------------------------------------------------
 * Operation executors
 *
 * These carry out a single operation against the store. They are not part of
 * the interface. Execution calls them when it retires a queued request.
 * ---------------------------------------------------------------------------*/

static storageStatus mockPut(uint32_t db_id,
                             const char *key,
                             size_t klen,
                             const valkeyObject *entry,
                             storageRequestContext *request,
                             size_t *stored_bytes) {
    if (db_id >= mock.num_databases) return STORAGE_ERR_REJECTED;

    char *vbytes = NULL;
    int vlen = mock.cfg.serializer.serialize(key, klen, entry, request, &vbytes);
    if (vlen < 0 || vbytes == NULL) return STORAGE_ERR_REJECTED;

    storageStatus st = STORAGE_OK;
    mockRecord **slot = mockFindSlot(db_id, key, klen);

    /* On overwrite, the old value's bytes come back, so the capacity check
     * compares against the final cost. */
    size_t freed = *slot ? (*slot)->vlen : 0;
    if (mock.cfg.capacity_bytes && mock.stats.allocated_db_size_bytes - freed + (uint64_t)vlen > mock.cfg.capacity_bytes) {
        st = STORAGE_ERR_FULL;
    } else {
        if (*slot) {
            free((*slot)->val);
            mock.stats.allocated_db_size_bytes -= (*slot)->vlen;
        } else {
            mockRecord *r = mockAlloc(sizeof(*r));
            r->key = mockAlloc(klen);
            memcpy(r->key, key, klen);
            r->klen = klen;
            r->val = NULL;
            r->vlen = 0;
            r->next = NULL;
            *slot = r;
            mock.stats.total_num_items++;
        }

        (*slot)->val = mockAlloc((size_t)vlen);
        memcpy((*slot)->val, vbytes, (size_t)vlen);
        (*slot)->vlen = (size_t)vlen;
        mock.stats.allocated_db_size_bytes += (size_t)vlen;
        if (stored_bytes) *stored_bytes = (size_t)vlen;
    }

    mock.cfg.serializer.free_serialized(vbytes);
    return st;
}

static storageStatus mockGet(uint32_t db_id, const char *key, size_t klen, valkeyObject **value_out) {
    *value_out = NULL;
    if (db_id >= mock.num_databases) return STORAGE_ERR_REJECTED;

    storageStatus st;
    mockRecord **slot = mockFindSlot(db_id, key, klen);
    if (*slot == NULL) {
        st = STORAGE_NOT_FOUND;
    } else {
        valkeyObject *obj = mock.cfg.serializer.deserialize(key, klen, (*slot)->val, (int)(*slot)->vlen);
        if (obj == NULL) {
            st = STORAGE_ERR_IO;
        } else {
            *value_out = obj;
            st = STORAGE_OK;
        }
        /* A get consumes the record, as FlashCache does. */
        mockRecord *victim = *slot;
        *slot = victim->next;
        mock.stats.allocated_db_size_bytes -= victim->vlen;
        mock.stats.total_num_items--;
        mockFreeRecord(victim);
    }
    return st;
}

static storageStatus mockDel(uint32_t db_id, const char *key, size_t klen) {
    if (db_id >= mock.num_databases) return STORAGE_ERR_REJECTED;

    mockRecord **slot = mockFindSlot(db_id, key, klen);
    if (*slot != NULL) {
        mockRecord *victim = *slot;
        *slot = victim->next;
        mock.stats.allocated_db_size_bytes -= victim->vlen;
        mock.stats.total_num_items--;
        mockFreeRecord(victim);
    }
    return STORAGE_OK;
}

/* ---------------------------------------------------------------------------
 * Asynchronous path
 *
 * Submit enqueues a request. Execution moves it to the completion ring, and a
 * drain hands completions to the caller. poll_completions executes and then
 * drains. storageMockRunIo executes without draining, so a test can observe
 * the two steps separately.
 * ---------------------------------------------------------------------------*/

static storageStatus mockSubmit(storageOpType op, uint32_t db_id, const char *key, size_t key_len, const valkeyObject *entry, storageRequestContext *request) {
    if (db_id >= mock.num_databases) return STORAGE_ERR_REJECTED;
    if (mock.requests_len == MOCK_MAX_INFLIGHT) return STORAGE_WOULDBLOCK;
    int tail = (mock.requests_head + mock.requests_len) % MOCK_MAX_INFLIGHT;
    char *key_copy = NULL;
    if (key_len > 0) {
        key_copy = mockAlloc(key_len);
        memcpy(key_copy, key, key_len);
    }
    mock.requests[tail] = (mockRequest){
        .op = op,
        .db_id = db_id,
        .key = key_copy,
        .key_len = key_len,
        .entry = entry,
        .request = request};
    mock.requests_len++;
    return STORAGE_OK;
}

static storageStatus mockPutAsync(uint32_t db_id, const char *key, size_t key_len, const valkeyObject *entry, storageRequestContext *request) {
    return mockSubmit(STORAGE_OP_PUT, db_id, key, key_len, entry, request);
}

static storageStatus mockGetAsync(uint32_t db_id, const char *key, size_t key_len, storageRequestContext *request) {
    return mockSubmit(STORAGE_OP_GET, db_id, key, key_len, NULL, request);
}

static storageStatus mockDelAsync(uint32_t db_id, const char *key, size_t key_len, storageRequestContext *request) {
    return mockSubmit(STORAGE_OP_DEL, db_id, key, key_len, NULL, request);
}

static void mockInfo(const storageInfoSink *s) {
    s->add_ulong_long(s->ctx, "total_num_items", mock.stats.total_num_items);
    s->add_ulong_long(s->ctx, "allocated_db_size_bytes", mock.stats.allocated_db_size_bytes);
}

/* Executes up to max queued requests and enqueues a completion for each. Stops
 * early when the completion ring is full, leaving the request in place for a
 * later pass. Runs nothing while paused. Returns the number executed. */
int storageMockRunIo(int max) {
    if (mock.is_paused) return 0;
    int n = 0;
    while (n < max && mock.requests_len > 0 && mock.completions_len < MOCK_MAX_COMPLETED) {
        mockRequest *req = &mock.requests[mock.requests_head];
        int tail = (mock.completions_head + mock.completions_len) % MOCK_MAX_COMPLETED;
        storageCompletion *comp = &mock.completions[tail];
        memset(comp, 0, sizeof(*comp));
        comp->request = req->request;
        comp->op_type = req->op;
        comp->db_id = req->db_id;

        switch (req->op) {
        case STORAGE_OP_PUT:
            comp->status = mockPut(req->db_id, req->key, req->key_len, req->entry, req->request, &comp->stored_bytes);
            break;
        case STORAGE_OP_GET:
            comp->status = mockGet(req->db_id, req->key, req->key_len, &comp->value);
            break;
        case STORAGE_OP_DEL: comp->status = mockDel(req->db_id, req->key, req->key_len); break;
        case STORAGE_OP_EVICTED: break; /* Never submitted. */
        }

        free(req->key);
        mock.requests_head = (mock.requests_head + 1) % MOCK_MAX_INFLIGHT;
        mock.requests_len--;
        mock.completions_len++;
        n++;
    }
    return n;
}

void storageMockEvict(uint32_t db_id, const char *key, size_t key_len) {
    assert(db_id < mock.num_databases && mock.completions_len < MOCK_MAX_COMPLETED);
    mockDel(db_id, key, key_len);
    int tail = (mock.completions_head + mock.completions_len) % MOCK_MAX_COMPLETED;
    char *copy = zmalloc(key_len);
    memcpy(copy, key, key_len);
    mock.completions[tail] = (storageCompletion){
        .op_type = STORAGE_OP_EVICTED,
        .db_id = db_id,
        .key = copy,
        .key_len = key_len};
    mock.completions_len++;
}

static int mockPollCompletions(storageCompletion *out, int max) {
    /* The mock executes pending requests at poll time, then drains their
     * completions. */
    storageMockRunIo(max);
    int n = 0;
    while (n < max && mock.completions_len > 0) {
        out[n] = mock.completions[mock.completions_head];
        mock.completions_head = (mock.completions_head + 1) % MOCK_MAX_COMPLETED;
        mock.completions_len--;
        n++;
    }
    return n;
}

/* ---------------------------------------------------------------------------
 * Lifecycle
 * ---------------------------------------------------------------------------*/

static storageStatus mockClose(void);

static storageStatus mockOpen(const storageConfig *cfg) {
    if (cfg == NULL || cfg->num_databases == 0) return STORAGE_ERR_REJECTED;
    /* Serialization callbacks are required. */
    if (cfg->serializer.serialize == NULL || cfg->serializer.deserialize == NULL ||
        cfg->serializer.free_serialized == NULL) {
        return STORAGE_ERR_REJECTED;
    }

    /* This reference storage engine recognizes no options, so any supplied
     * option is unknown and rejected. A real storage engine consumes the
     * names it knows here. */
    if (cfg->num_options > 0) return STORAGE_ERR_REJECTED;

    /* Reopen is refused while a prior instance has unpolled requests. */
    if (mockClose() != STORAGE_OK) return STORAGE_WOULDBLOCK;

    mock.dbs = mockAlloc(cfg->num_databases * sizeof(mockDb));
    memset(mock.dbs, 0, cfg->num_databases * sizeof(mockDb));
    mock.cfg = *cfg;
    mock.num_databases = cfg->num_databases;
    return STORAGE_OK;
}

/* Stops storageMockRunIo from running requests. */
static void mockPauseProcessing(bool paused) {
    mock.is_paused = paused;
}

static storageStatus mockClose(void) {
    assert(!mock.is_paused);
    /* An unpolled request may be a fetched value nobody else holds, so the
     * storage engine stays open until the caller has polled it. */
    if (mock.requests_len > 0 || mock.completions_len > 0) return STORAGE_WOULDBLOCK;
    if (mock.dbs) {
        for (uint32_t d = 0; d < mock.num_databases; d++) {
            for (int b = 0; b < MOCK_BUCKETS; b++) {
                mockRecord *r = mock.dbs[d].buckets[b];
                while (r) {
                    mockRecord *next = r->next;
                    mockFreeRecord(r);
                    r = next;
                }
            }
        }
        free(mock.dbs);
    }
    memset(&mock, 0, sizeof(mock));
    return STORAGE_OK;
}

static const storageEngine mock_storage_engine = {
    .name = "mock",
    .api_version = VALKEY_STORAGE_API_VERSION,
    .open = mockOpen,
    .close = mockClose,
    .put_async = mockPutAsync,
    .get_async = mockGetAsync,
    .del_async = mockDelAsync,
    .poll_completions = mockPollCompletions,
    .info = mockInfo,
    .pause_processing = mockPauseProcessing,
};

const storageEngine *storageMockEngine(void) {
    return &mock_storage_engine;
}
