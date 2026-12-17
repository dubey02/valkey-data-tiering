/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Data tiering: storage-engine-side wiring.
 * Connects the valkey server to a storage engine. */

#include "server.h"

#ifdef USE_EXT_STORAGE

#include "ext_storage.h"
#include "rdb.h"
#include "storage/storage_flashcache.h"
#include "storage/storage_mock.h"

/* Holds a storage engine registered by a module. Built-in storage engines are
 * selected by name in extStorageInit and are not held here. */

static const storageEngine *registered_engine = NULL;

storageStatus storageRegisterEngine(const storageEngine *engine) {
    if (engine == NULL || engine->name == NULL || engine->name[0] == '\0') return STORAGE_ERR_REJECTED;
    if (engine->api_version != VALKEY_STORAGE_API_VERSION) return STORAGE_ERR_REJECTED;
    if (registered_engine != NULL) return STORAGE_ERR_REJECTED;
    registered_engine = engine;
    return STORAGE_OK;
}

const storageEngine *storageLookupEngine(const char *name) {
    if (name == NULL || registered_engine == NULL) return NULL;
    if (strcmp(registered_engine->name, name) == 0) return registered_engine;
    return NULL;
}

void storageUnregisterEngine(void) {
    registered_engine = NULL;
}

/* Counted on the main thread as requests are submitted and completed.
 * TODO(#147): reset the totals on CONFIG RESETSTAT. */
typedef struct extStorageStats {
    /* Writes submitted and not yet completed. */
    uint64_t num_items_spilling;
    /* Puts that completed successfully. */
    uint64_t total_num_items_spilled;
    /* Serialized value bytes of the puts that completed successfully. */
    uint64_t total_bytes_spilled;
    /* Puts the storage engine did not accept. */
    uint64_t total_num_spills_refused;
    /* Spill rounds that found no key to spill. */
    uint64_t total_num_spill_candidate_misses;
    /* Spill rounds that found used memory over EXT_STORAGE_OOM_PERCENT of maxmemory. */
    uint64_t total_num_spill_rounds_over_oom_limit;
    /* Fetches that completed successfully. */
    uint64_t total_num_items_fetched;
    /* Deletes that completed successfully. */
    uint64_t total_num_items_deleted;
    /* Deletes the storage engine accepted whose completion is not handled yet. */
    uint64_t num_items_deleting;
    /* Fetches the storage engine accepted whose completion is not handled yet. */
    uint64_t num_items_fetching;
    /* Fetches that completed with an error. */
    uint64_t total_num_fetch_errors;
    /* Fetches waiting for a queue slot now. */
    uint64_t num_fetches_deferred;
    /* Deletes waiting for a queue slot now. */
    uint64_t num_deletes_deferred;
    /* Fetches the storage engine refused for lack of a queue slot. */
    uint64_t total_num_fetches_deferred;
    /* Deletes the storage engine refused for lack of a queue slot. */
    uint64_t total_num_deletes_deferred;
    /* Keep-awake timer runs. */
    uint64_t total_num_keep_awake_wakeups;
} extStorageStats;

/* The reason a flash record is deleted. */
typedef enum {
    DELETE_REASON_COMMAND, /* A DEL or UNLINK, which runs again to remove its key. */
} deleteReason;

/* A fetch or a delete waiting for a queue slot. */
typedef struct deferredRequest {
    int dbid;
    robj *entry; /* Referenced until the request is submitted or dropped. */
    mstime_t since;
    storageOpType op;    /* STORAGE_OP_GET or STORAGE_OP_DEL. */
    deleteReason reason; /* Of a delete. */
    uint64_t client_id;  /* The DEL or UNLINK client of a delete. */
} deferredRequest;

/* Spill accounting
 *
 * Estimates how much memory the spills in flight will free:
 * - From submit until it is sized, a spill's memory usage is unknown, so it
 *   counts as the EMA of measured memory usage.
 * - From sizing to completion, a spill counts as its measured memory usage.
 * Completion subtracts what a spill added. The counters are atomic because
 * spillAccountAddSized() may run on a storage engine thread. */
typedef struct spillAccount {
    _Atomic unsigned long num_sized;     /* Sizing increments, completion decrements. */
    _Atomic size_t sized_mem_usage;      /* Sizing adds, completion subtracts. */
    _Atomic size_t mean_value_mem_usage; /* Sizing updates. Outlives the spills. */
} spillAccount;

/* Storage Context. */
typedef struct extStorageContext {
    const storageEngine *engine;
    /* Set while the storage engine is open. */
    int open;
    /* The byte budget the storage engine was opened with. */
    uint64_t capacity_bytes;
    /* While set, completions are not polled. */
    bool is_foreground_paused;
    /* While set, the storage engine starts no new request. */
    bool is_background_paused;
    /* Set while the keep-awake timer is scheduled, as it is whenever requests are in flight. */
    bool is_keep_awake_running;
    extStorageStats stats;
    spillAccount spill_account;
    /* Fetches and deletes refused for lack of a queue slot, in arrival order. */
    list *deferred_requests;
    /* Deletes whose flash record is gone, waiting for their key to be removed. */
    list *pending_deletions;
} extStorageContext;

static extStorageContext ext_storage = {0};

/* Completions handled per poll. */
#define EXT_STORAGE_POLL_BATCH 64

/* Longest the event loop sleeps while requests are in flight. */
#define EXT_STORAGE_KEEP_AWAKE_MS 1

/* Longest beforeSleep spends handling completions. */
#define EXT_STORAGE_DRAIN_BUDGET_US 1000

/* Guards rdbLoadObject during deserialization. */
static pthread_mutex_t ext_storage_loading_mutex = PTHREAD_MUTEX_INITIALIZER;

static int extStorageTryAcquireLoadingLock(void) {
    return pthread_mutex_trylock(&ext_storage_loading_mutex) == 0;
}

static void extStorageReleaseLoadingLock(void) {
    pthread_mutex_unlock(&ext_storage_loading_mutex);
}

/* A spill request. The request must remain the first member so it can be
 * passed through the storage API and converted back on completion. */
typedef struct spillRequest {
    storageRequestContext request;
    bool is_sized;          /* Measured while serializing. */
    size_t value_mem_usage; /* Memory usage of the value, measured while serializing. */
} spillRequest;
static_assert(offsetof(spillRequest, request) == 0, "spillRequest is cast from its storageRequestContext");

/* A delete request. A DEL or UNLINK keeps it after the completion, until its
 * key is removed. */
typedef struct deleteRequest {
    storageRequestContext request; /* Its entry is referenced until the request is freed. */
    deleteReason reason;
    int dbid;
    uint64_t client_id; /* The DEL or UNLINK client. */
} deleteRequest;
static_assert(offsetof(deleteRequest, request) == 0, "deleteRequest is cast from its storageRequestContext");

typedef struct spillAccountStats {
    unsigned long num_unsized;   /* Spills in flight not yet sized. */
    size_t sized_mem_usage;      /* Memory usage of the sized ones. */
    size_t mean_value_mem_usage; /* Moving average of value_mem_usage. */
    size_t inflight_mem;         /* Estimated memory the spills in flight will free. */
} spillAccountStats;

/* Weight of a new value in the mean: 1/16. */
#define SPILL_MEAN_SHIFT 4

/* Moves the mean 1/16 of the way to a new value. The first value sets it. */
static size_t spillAccountUpdateMean(size_t mean, size_t mem_usage) {
    if (mean == 0) return mem_usage;
    if (mem_usage >= mean) return mean + ((mem_usage - mean) >> SPILL_MEAN_SHIFT);
    return mean - ((mean - mem_usage) >> SPILL_MEAN_SHIFT);
}

/* Zeroes the account. Runs before any storage engine thread starts. */
static void spillAccountReset(void) {
    spillAccount *sa = &ext_storage.spill_account;
    atomic_store_explicit(&sa->num_sized, 0, memory_order_relaxed);
    atomic_store_explicit(&sa->sized_mem_usage, 0, memory_order_relaxed);
    atomic_store_explicit(&sa->mean_value_mem_usage, 0, memory_order_relaxed);
}

/* Adds the spill's memory usage and updates the mean. Call once per spill,
 * before its completion is posted. Safe to call from a storage engine thread.
 * The count is added before the memory usage (release), so a reader that sees
 * the memory usage sees the count. */
static void spillAccountAddSized(spillRequest *req, size_t mem_usage) {
    spillAccount *sa = &ext_storage.spill_account;
    serverAssert(!req->is_sized);
    req->value_mem_usage = mem_usage;
    req->is_sized = true;
    atomic_fetch_add_explicit(&sa->num_sized, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&sa->sized_mem_usage, mem_usage, memory_order_release);

    size_t mean = atomic_load_explicit(&sa->mean_value_mem_usage, memory_order_relaxed);
    while (!atomic_compare_exchange_weak_explicit(&sa->mean_value_mem_usage, &mean, spillAccountUpdateMean(mean, mem_usage),
                                                  memory_order_relaxed, memory_order_relaxed));
}

/* Takes a completed spill's memory usage back out. */
static void spillAccountSubtractSized(spillRequest *req) {
    spillAccount *sa = &ext_storage.spill_account;
    if (req->is_sized) {
        atomic_fetch_sub_explicit(&sa->sized_mem_usage, req->value_mem_usage, memory_order_relaxed);
        atomic_fetch_sub_explicit(&sa->num_sized, 1, memory_order_relaxed);
    }
}

/* Reads the sized memory usage (acquire), then the sized count. A spill sized
 * in between may be missed, but never counted twice. */
static void spillAccountGetStats(spillAccountStats *out) {
    spillAccount *sa = &ext_storage.spill_account;
    out->sized_mem_usage = atomic_load_explicit(&sa->sized_mem_usage, memory_order_acquire);
    unsigned long sized = atomic_load_explicit(&sa->num_sized, memory_order_relaxed);
    serverAssert(sized <= ext_storage.stats.num_items_spilling);
    out->num_unsized = ext_storage.stats.num_items_spilling - sized;
    out->mean_value_mem_usage = atomic_load_explicit(&sa->mean_value_mem_usage, memory_order_relaxed);
    out->inflight_mem = out->sized_mem_usage + out->num_unsized * out->mean_value_mem_usage;
}

/* Estimated memory the spills in flight will free. Unsized spills count as
 * the mean, which is 0 until the first spill is sized. */
static size_t spillAccountGetEstimatedInflightMem(void) {
    spillAccountStats st;
    spillAccountGetStats(&st);
    return st.inflight_mem;
}

/* Serialization and Deserialization Functions
 * The storage engine may call these from its own IO thread. */

/* Serialize in the DUMP wire format, so every type and encoding is handled. A
 * put from extStorageSpillItem() passes the request inside its spillRequest,
 * and its size is recorded there. */
static int extStorageSerialize(const char *key, size_t key_len, const valkeyObject *entry, storageRequestContext *request, char **out) {
    spillRequest *req = (spillRequest *)request;
    sds key_sds = sdsnewlen(key, key_len);
    robj key_obj;
    initStaticStringObject(key_obj, key_sds);

    rio payload;
    size_t value_mem_usage = 0;
    createDumpPayloadSized(&payload, (robj *)entry, &key_obj, -1, req ? &value_mem_usage : NULL);
    sdsfree(key_sds);

    size_t len = sdslen(payload.io.buffer.ptr);
    if (len > INT_MAX) {
        sdsfree(payload.io.buffer.ptr);
        *out = NULL;
        return -1;
    }
    if (req) spillAccountAddSized(req, value_mem_usage);
    *out = payload.io.buffer.ptr;
    return (int)len;
}

static valkeyObject *extStorageDeserialize(const char *key, size_t key_len, const char *bytes, int len) {
    if (len < 0) return NULL;
    /* Verify the DUMP footer (version + CRC) before loading, so a corrupt or
     * truncated record returns NULL instead of garbage, as restoreCommand does. */
    if (verifyDumpPayload((unsigned char *)bytes, (size_t)len, NULL) == C_ERR) return NULL;
    rio payload;
    sds buf = sdsnewlen(bytes, (size_t)len);
    rioInitWithBuffer(&payload, buf);
    int type = rdbLoadType(&payload);
    robj *o = NULL;
    if (type != -1) {
        sds key_sds = sdsnewlen(key, key_len);
        if (extStorageTryAcquireLoadingLock()) {
            o = rdbLoadObject(type, &payload, key_sds, -1, NULL, RDBFLAGS_NONE, 0);
            extStorageReleaseLoadingLock();
        }
        sdsfree(key_sds);
    }
    sdsfree(buf);
    return o;
}

static void extStorageFreeSerialized(char *bytes) {
    if (bytes) sdsfree((sds)bytes);
}

static const storageSerializer ext_storage_serializer = {
    .serialize = extStorageSerialize,
    .deserialize = extStorageDeserialize,
    .free_serialized = extStorageFreeSerialized,
};

const storageSerializer *extStorageSerializer(void) {
    return &ext_storage_serializer;
}

/* Runs first on every storage engine thread. */
static void extStorageOnThreadStart(const char *name) {
    valkey_set_thread_title(name);
    serverSetCpuAffinity(server.ext_storage_cpulist);
    makeThreadKillable();

    /* Only the main thread may receive the watchdog signal. */
    sigset_t sigset;
    sigemptyset(&sigset);
    sigaddset(&sigset, SIGALRM);
    int err = pthread_sigmask(SIG_BLOCK, &sigset, NULL);
    if (err) serverLog(LL_WARNING, "Warning: can't mask SIGALRM in the %s thread: %s", name, strerror(err));
}

static const storageThreadConfig ext_storage_thread_config = {
    .stack_size = VALKEY_THREAD_STACK_SIZE,
    .on_thread_start = extStorageOnThreadStart,
};

/* Forwards a storage engine log line to the valkey server log. */
static void extStorageLog(storageLogLevel level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void extStorageLog(storageLogLevel level, const char *fmt, ...) {
    int server_level;
    switch (level) {
    case STORAGE_LOG_DEBUG: server_level = LL_DEBUG; break;
    case STORAGE_LOG_VERBOSE: server_level = LL_VERBOSE; break;
    case STORAGE_LOG_NOTICE: server_level = LL_NOTICE; break;
    default: server_level = LL_WARNING; break;
    }
    if (server_level < server.verbosity) return;

    char msg[LOG_MAX_LEN];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    serverLogRaw(server_level, msg);
}

/* Storage Engine Initialization. */
void extStorageInit(void) {
    serverAssert(server.ext_storage_enabled);

    if (server.ext_storage_engine == NULL || server.ext_storage_engine[0] == '\0') {
        serverLog(LL_WARNING, "ext-storage-enabled is set but ext-storage-engine is empty.");
        exit(1);
    }

    /* Resolve the storage engine. */
    const storageEngine *engine = storageLookupEngine(server.ext_storage_engine);
    if (engine == NULL && strcmp(server.ext_storage_engine, "mock") == 0) {
        engine = storageMockEngine();
    }
    if (engine == NULL && strcmp(server.ext_storage_engine, "flashcache") == 0) {
        engine = storageFlashCacheEngine();
    }
    if (engine == NULL) {
        serverLog(LL_WARNING,
                  "Unknown ext-storage-engine \"%s\". A module storage engine only appears if its module "
                  "was loaded from the configuration file or with --loadmodule.",
                  server.ext_storage_engine);
        exit(1);
    }

    /* Storage engine's API version verification */
    if (engine->api_version != VALKEY_STORAGE_API_VERSION) {
        serverLog(LL_WARNING,
                  "Storage engine \"%s\" reports API version %d, but this valkey server requires %d.", engine->name,
                  engine->api_version, VALKEY_STORAGE_API_VERSION);
        exit(1);
    }

    if (extStorageSpillPolicyConflicts()) {
        serverLog(LL_WARNING, "ext-storage-spill-policy must match an LRU or LFU maxmemory-policy.");
        exit(1);
    }

    if (!extStorageThrottleBandIsValid()) {
        serverLog(LL_WARNING, "ext-storage-throttle percents must keep measure <= start < max.");
        exit(1);
    }

    storageConfig cfg = {
        .path = server.ext_storage_path,
        .capacity_bytes = server.ext_storage_capacity,
        .num_databases = (uint32_t)server.dbnum,
        .serializer = ext_storage_serializer,
        .thread_config = ext_storage_thread_config,
        .logger = extStorageLog,
        .monotonic_clock_us = getMonotonicUs,
        /* No storage-engine-specific options are forwarded yet. The
         * configuration directive that collects them is future work. */
        .options = NULL,
        .num_options = 0,
    };

    if (engine->open(&cfg) != STORAGE_OK) {
        serverLog(LL_WARNING, "Storage engine \"%s\" failed to open (path=\"%s\", capacity=%llu bytes).",
                  engine->name, server.ext_storage_path ? server.ext_storage_path : "",
                  (unsigned long long)server.ext_storage_capacity);
        exit(1);
    }

    ext_storage.engine = engine;
    ext_storage.open = 1;
    ext_storage.capacity_bytes = cfg.capacity_bytes;
    ext_storage.is_foreground_paused = false;
    ext_storage.is_background_paused = false;
    ext_storage.is_keep_awake_running = false;
    ext_storage.stats = (extStorageStats){0};
    ext_storage.deferred_requests = listCreate();
    ext_storage.pending_deletions = listCreate();
    spillAccountReset();

    serverLog(LL_NOTICE, "Data tiering enabled. Storage engine \"%s\", capacity %llu bytes.", engine->name,
              (unsigned long long)server.ext_storage_capacity);
}

/* Completions
 * extStorageBeforeSleep and the shutdown drain both go through here. */

static void spillComplete(const storageCompletion *comp);
static void handleGetCompletion(const storageCompletion *completion);
static void retryDeferredRequests(bool deletes_only);
static void dropDeferredRequest(listNode *ln);
static storageStatus submitDelete(int dbid, robj *entry, deleteReason reason, uint64_t client_id);
static bool isDeleteWithoutValue(client *c);
static mstime_t oldestDeferredFetchMs(void);
storageState getStorageState(const robj *o);
void setStorageState(robj *o, storageState state);

static void wakeClientsOnEntry(robj *entry) {
    robj key;
    initStaticStringObject(key, objectGetKey(entry));
    unblockClientsInUseOnKey(&key);
}

/* Removes a key whose flash record is deleted, as the delete's reason requires.
 * A replica removes it without propagating. */
static void removeDeletedKey(serverDb *db, robj *entry, deleteReason reason) {
    sds name = objectGetKey(entry);
    robj *key = createStringObject(name, sdslen(name));
    int slot = getKVStoreIndexForKey(name);
    enterExecutionUnit(1, 0);
    dbDelete(db, key);
    signalModifiedKey(NULL, db, key);
    switch (reason) {
    case DELETE_REASON_COMMAND:
        notifyKeyspaceEvent(NOTIFY_GENERIC, "del", key, db->id);
        if (server.primary_host == NULL) propagateDeletion(db, key, 0, slot);
        break;
    }
    server.dirty++;
    exitExecutionUnit();
    postExecutionUnitOperations();
    decrRefCount(key);
}

/* True while the DEL or UNLINK of the delete's client still waits to run, so it
 * removes the key itself. */
static bool deleteClientWillRun(const deleteRequest *req) {
    client *c = lookupClientByID(req->client_id);
    if (c == NULL || c->cmd == NULL || c->db->id != req->dbid) return false;
    return (c->flag.blocked || c->flag.unblocked) && isDeleteWithoutValue(c);
}

/* Wakes the clients blocked on the key of a delete and frees its request. */
static void freeDeleteRequest(deleteRequest *req) {
    wakeClientsOnEntry(req->request.entry);
    decrRefCount(req->request.entry); /* Taken in submitDelete(). */
    zfree(req);
}

/* Forgets the pending deletions whose key is gone. Removes the keys whose DEL
 * or UNLINK won't run again, because its client is gone or the command was
 * rejected. A key stays while its command still waits to run. A primary keeps
 * every key while it may not propagate a DEL, during CLIENT PAUSE WRITE. */
static void finishPendingDeletions(void) {
    if (server.primary_host == NULL && isPausedActions(PAUSE_ACTION_REPLICA)) return;
    listIter li;
    listNode *ln;
    listRewind(ext_storage.pending_deletions, &li);
    while ((ln = listNext(&li)) != NULL) {
        deleteRequest *req = listNodeValue(ln);
        robj *entry = req->request.entry;
        serverDb *db = server.db[req->dbid];
        if (getStorageState(entry) == STORAGE_STATE_PENDING_DELETION && dbFind(db, objectGetKey(entry)) == entry) {
            if (deleteClientWillRun(req)) continue;
            removeDeletedKey(db, entry, req->reason);
        }
        listDelNode(ext_storage.pending_deletions, ln);
        freeDeleteRequest(req);
    }
}

/* Forgets the pending deletions of 'dbnum', or of every db when it is -1,
 * without removing their keys. The caller is about to free those keys. */
static void discardPendingDeletions(int dbnum) {
    listIter li;
    listNode *ln;
    listRewind(ext_storage.pending_deletions, &li);
    while ((ln = listNext(&li)) != NULL) {
        deleteRequest *req = listNodeValue(ln);
        if (dbnum != -1 && req->dbid != dbnum) continue;
        listDelNode(ext_storage.pending_deletions, ln);
        freeDeleteRequest(req);
    }
}

/* Handles a finished delete, as its reason requires. A key removed meanwhile
 * by a flush or a diskless load needs nothing more. */
static void handleDeleteCompletion(const storageCompletion *completion) {
    serverAssert(completion->request != NULL);
    serverAssert(ext_storage.stats.num_items_deleting > 0);
    ext_storage.stats.num_items_deleting--;
    if (completion->status != STORAGE_OK) {
        serverPanic("Delete from flash failed"); /* TODO(#137): Proper error handling. */
    }
    ext_storage.stats.total_num_items_deleted++;

    deleteRequest *req = (deleteRequest *)completion->request;
    robj *entry = req->request.entry;
    if (getStorageState(entry) != STORAGE_STATE_COPYING_TO_MEMORY ||
        dbFind(server.db[req->dbid], objectGetKey(entry)) != entry) {
        freeDeleteRequest(req);
        return;
    }
    switch (req->reason) {
    case DELETE_REASON_COMMAND:
        /* The key waits for its DEL or UNLINK to run again and remove it.
         * Other clients block again until it is gone. */
        setStorageState(entry, STORAGE_STATE_PENDING_DELETION);
        listAddNodeTail(ext_storage.pending_deletions, req);
        wakeClientsOnEntry(entry);
        break;
    }
}

/* Handles one finished request. */
static void extStorageProcessCompletion(const storageCompletion *completion) {
    switch (completion->op_type) {
    case STORAGE_OP_PUT:
        spillComplete(completion);
        break;
    case STORAGE_OP_GET:
        handleGetCompletion(completion);
        break;
    case STORAGE_OP_DEL:
        handleDeleteCompletion(completion);
        break;
    }
}

/* Polls the storage engine once and handles what finished. Returns the count. */
static int extStoragePollCompletions(void) {
    if (ext_storage.is_foreground_paused) return 0;
    storageCompletion done[EXT_STORAGE_POLL_BATCH];
    int n = ext_storage.engine->poll_completions(done, EXT_STORAGE_POLL_BATCH);
    for (int i = 0; i < n; i++) extStorageProcessCompletion(&done[i]);
    return n;
}

static bool extStorageHasRequestsInFlight(void) {
    return ext_storage.stats.num_items_spilling + ext_storage.stats.num_items_fetching +
               ext_storage.stats.num_items_deleting >
           0;
}

/* Wakes the event loop while requests are in flight, so beforeSleep handles
 * their completions. */
static long long extStorageKeepAwakeProc(struct aeEventLoop *el, long long id, void *client_data) {
    UNUSED(el);
    UNUSED(id);
    UNUSED(client_data);
    ext_storage.stats.total_num_keep_awake_wakeups++;
    if (ext_storage.open && extStorageHasRequestsInFlight()) return EXT_STORAGE_KEEP_AWAKE_MS;
    ext_storage.is_keep_awake_running = false;
    return AE_NOMORE;
}

/* Keeps the event loop awake until the requests in flight complete. */
static void extStorageKeepAwake(void) {
    if (ext_storage.is_keep_awake_running) return;
    ext_storage.is_keep_awake_running =
        aeCreateTimeEvent(server.el, EXT_STORAGE_KEEP_AWAKE_MS, extStorageKeepAwakeProc, NULL, NULL) != AE_ERR;
}

/* Spills over maxmemory without a command, also on replicas, which never evict.
 * TODO(#74): on a replica, a replicated write to a spilled key would block the
 * primary's client, which blockClient() doesn't allow. */
static void spillIfOverMaxmemory(void) {
    if (!extStorageIsActive() || server.loading) return;
    size_t mem_tofree;
    if (getMaxmemoryState(NULL, NULL, &mem_tofree, NULL) == C_OK) return;
    extStorageSpillOverMaxmemory(mem_tofree);
}

/* Runs once per event loop iteration, from beforeSleep. Handles the completions
 * that are ready, up to the drain budget, then spills over maxmemory. */
void extStorageBeforeSleep(void) {
    if (!ext_storage.open) return;
    /* Completions free queue slots. Waiting fetches and deletes take them before the next pass spills. */
    monotime start = getMonotonicUs();
    while (extStoragePollCompletions() == EXT_STORAGE_POLL_BATCH &&
           getMonotonicUs() - start < EXT_STORAGE_DRAIN_BUDGET_US) {
    }
    retryDeferredRequests(false);
    spillIfOverMaxmemory();
    debugServerAssert(ext_storage.is_keep_awake_running || !extStorageHasRequestsInFlight());
}

/* Runs after the unblocked clients, so each DEL or UNLINK woken by its delete
 * has removed its key. The clients woken for the keys removed here run now. */
void extStorageFinishDeletes(void) {
    if (!ext_storage.open || listLength(ext_storage.pending_deletions) == 0) return;
    finishPendingDeletions();
    if (listLength(server.unblocked_clients)) processUnblockedClients();
}

/* Pauses or resumes the handling of completions. */
static void extStoragePauseForeground(bool paused) {
    ext_storage.is_foreground_paused = paused;
}

/* Pauses or resumes the storage engine. Returns false if it can't pause. */
static bool extStoragePauseBackground(bool paused) {
    if (ext_storage.engine->pause_processing == NULL) return false;
    ext_storage.engine->pause_processing(paused);
    ext_storage.is_background_paused = paused;
    return true;
}

/* Lifts both DEBUG pauses, so a drain can finish. */
static void extStorageResumeProcessing(void) {
    extStoragePauseForeground(false);
    if (ext_storage.is_background_paused) extStoragePauseBackground(false);
}

/* Closes the storage engine. Outstanding requests are polled and handled first.
 * Nothing new is submitted, so the drain ends when they finish. Any DEBUG
 * pause is lifted first. */
void extStorageDeinit(void) {
    if (!ext_storage.open) return;
    extStorageResumeProcessing();
    /* A deferred request was never handed to the storage engine, so it is dropped. */
    listNode *ln;
    while ((ln = listFirst(ext_storage.deferred_requests)) != NULL) dropDeferredRequest(ln);
    listRelease(ext_storage.deferred_requests);
    ext_storage.deferred_requests = NULL;
    storageStatus st;
    int drained = 0;
    mstime_t drain_start = 0;
    while ((st = ext_storage.engine->close()) == STORAGE_WOULDBLOCK) {
        if (drain_start == 0) {
            drain_start = mstime();
            serverLog(LL_NOTICE, "Storage engine \"%s\" has requests outstanding, draining before close.",
                      ext_storage.engine->name);
        }
        int n = extStoragePollCompletions();
        drained += n;
        if (n == 0) usleep(1000);
    }
    if (drain_start != 0) {
        serverLog(LL_NOTICE, "Storage engine \"%s\" drained %d requests in %lld ms.", ext_storage.engine->name,
                  drained, (long long)(mstime() - drain_start));
    }
    if (st != STORAGE_OK) {
        serverLog(LL_WARNING, "Storage engine \"%s\" failed to close, status %d.", ext_storage.engine->name, (int)st);
    }
    /* Every delete is done after the close. The pending ones are forgotten and
     * their keys stay. */
    discardPendingDeletions(-1);
    listRelease(ext_storage.pending_deletions);
    ext_storage.pending_deletions = NULL;
    ext_storage.open = 0;
    ext_storage.engine = NULL;
}

/* Crash handler only. Stops the storage engine threads with no cleanup. */
void extStorageKillThreads(void) {
    if (!ext_storage.open) return;
    if (ext_storage.engine->kill_threads == NULL) return;
    ext_storage.engine->kill_threads();
    serverLog(LL_WARNING, "Storage engine \"%s\" threads terminated", ext_storage.engine->name);
}

/* Returns 1 when the storage engine is active, otherwise 0. */
int extStorageIsActive(void) {
    return ext_storage.open;
}

/* DEBUG EXT-STORAGE PAUSE-FOREGROUND|PAUSE-BACKGROUND <0|1>
 * Foreground stops completion handling. Background stops the storage engine
 * from starting requests. */
static void extStorageDebugPause(client *c, const char *subcommand) {
    if (c->argc != 4) {
        addReplySubcommandSyntaxError(c);
        return;
    }
    long paused;
    if (getLongFromObjectOrReply(c, c->argv[3], &paused, NULL) != C_OK) return;
    if (paused != 0 && paused != 1) {
        addReplyError(c, "Value must be 0 or 1");
        return;
    }

    const char *side;
    if (!strcasecmp(subcommand, "pause-foreground")) {
        extStoragePauseForeground(paused);
        side = "Foreground";
    } else {
        if (!extStoragePauseBackground(paused)) {
            addReplyErrorFormat(c, "Storage engine \"%s\" does not support pausing", ext_storage.engine->name);
            return;
        }
        side = "Background";
    }
    serverLog(LL_NOTICE, "%s processing of storage engine \"%s\" %s by DEBUG.", side, ext_storage.engine->name,
              paused ? "paused" : "resumed");
    addReply(c, shared.ok);
}

/* INFO
 * The Ext_storage section holds what the valkey server counts. The
 * Storage_engine section holds what the storage engine reports through the
 * sink below. */

sds extStorageInfoString(sds info) {
    if (!extStorageIsActive()) return sdscatprintf(info, "ext_storage_enabled:0\r\n");

    const extStorageStats *st = &ext_storage.stats;
    spillAccountStats sa;
    spillAccountGetStats(&sa);
    return sdscatprintf(info,
                        "ext_storage_enabled:1\r\n"
                        "ext_storage_engine:%s\r\n"
                        "ext_storage_api_version:%d\r\n"
                        "ext_storage_capacity_bytes:%llu\r\n"
                        "ext_storage_num_items_spilling_to_storage:%llu\r\n"
                        "ext_storage_num_items_spilling_unsized:%lu\r\n"
                        "ext_storage_spilling_sized_bytes:%zu\r\n"
                        "ext_storage_spilling_mean_bytes:%zu\r\n"
                        "ext_storage_spilling_bytes:%zu\r\n"
                        "ext_storage_total_num_items_spilled_to_storage:%llu\r\n"
                        "ext_storage_total_bytes_spilled_to_storage:%llu\r\n"
                        "ext_storage_total_num_spills_refused:%llu\r\n"
                        "ext_storage_total_num_spill_candidate_misses:%llu\r\n"
                        "ext_storage_total_num_spill_rounds_over_oom_limit:%llu\r\n"
                        "ext_storage_total_num_items_fetched_from_storage:%llu\r\n"
                        "ext_storage_total_num_items_deleted_from_storage:%llu\r\n"
                        "ext_storage_num_items_deleting_from_storage:%llu\r\n"
                        "ext_storage_num_items_fetching_from_storage:%llu\r\n"
                        "ext_storage_total_num_fetch_errors:%llu\r\n"
                        "ext_storage_num_fetches_deferred:%llu\r\n"
                        "ext_storage_num_deletes_deferred:%llu\r\n"
                        "ext_storage_total_num_fetches_deferred:%llu\r\n"
                        "ext_storage_total_num_deletes_deferred:%llu\r\n"
                        "ext_storage_deferred_fetch_oldest_ms:%lld\r\n"
                        "ext_storage_total_num_keep_awake_wakeups:%llu\r\n"
                        "ext_storage_foreground_paused:%d\r\n"
                        "ext_storage_background_paused:%d\r\n",
                        ext_storage.engine->name, VALKEY_STORAGE_API_VERSION,
                        (unsigned long long)ext_storage.capacity_bytes,
                        (unsigned long long)st->num_items_spilling, sa.num_unsized, sa.sized_mem_usage,
                        sa.mean_value_mem_usage, sa.inflight_mem,
                        (unsigned long long)st->total_num_items_spilled,
                        (unsigned long long)st->total_bytes_spilled,
                        (unsigned long long)st->total_num_spills_refused,
                        (unsigned long long)st->total_num_spill_candidate_misses,
                        (unsigned long long)st->total_num_spill_rounds_over_oom_limit,
                        (unsigned long long)st->total_num_items_fetched,
                        (unsigned long long)st->total_num_items_deleted,
                        (unsigned long long)st->num_items_deleting,
                        (unsigned long long)st->num_items_fetching,
                        (unsigned long long)st->total_num_fetch_errors,
                        (unsigned long long)st->num_fetches_deferred,
                        (unsigned long long)st->num_deletes_deferred,
                        (unsigned long long)st->total_num_fetches_deferred,
                        (unsigned long long)st->total_num_deletes_deferred,
                        (long long)oldestDeferredFetchMs(),
                        (unsigned long long)st->total_num_keep_awake_wakeups,
                        ext_storage.is_foreground_paused,
                        ext_storage.is_background_paused);
}

/* The INFO buffer under construction, handed to the storage engine as the
 * sink's opaque context. */
typedef struct extStorageInfoCtx {
    sds info;
    /* Set while a dict field is open. Fields added inside it print as
     * name=value pairs on the dict's line. */
    int in_dict;
} extStorageInfoCtx;

#define EXT_STORAGE_ENGINE_INFO_PREFIX "storage_engine_"

static void extStorageInfoAddLongLong(void *c, const char *name, long long value) {
    extStorageInfoCtx *ctx = c;
    if (ctx->in_dict) {
        ctx->info = sdscatfmt(ctx->info, "%s=%I,", name, value);
    } else {
        ctx->info = sdscatfmt(ctx->info, EXT_STORAGE_ENGINE_INFO_PREFIX "%s:%I\r\n", name, value);
    }
}

static void extStorageInfoAddULongLong(void *c, const char *name, unsigned long long value) {
    extStorageInfoCtx *ctx = c;
    if (ctx->in_dict) {
        ctx->info = sdscatfmt(ctx->info, "%s=%U,", name, value);
    } else {
        ctx->info = sdscatfmt(ctx->info, EXT_STORAGE_ENGINE_INFO_PREFIX "%s:%U\r\n", name, value);
    }
}

static void extStorageInfoAddDouble(void *c, const char *name, double value) {
    extStorageInfoCtx *ctx = c;
    if (ctx->in_dict) {
        ctx->info = sdscatprintf(ctx->info, "%s=%.17g,", name, value);
    } else {
        ctx->info = sdscatprintf(ctx->info, EXT_STORAGE_ENGINE_INFO_PREFIX "%s:%.17g\r\n", name, value);
    }
}

static void extStorageInfoAddCString(void *c, const char *name, const char *value) {
    extStorageInfoCtx *ctx = c;
    if (ctx->in_dict) {
        ctx->info = sdscatfmt(ctx->info, "%s=%s,", name, value);
    } else {
        ctx->info = sdscatfmt(ctx->info, EXT_STORAGE_ENGINE_INFO_PREFIX "%s:%s\r\n", name, value);
    }
}

static void extStorageInfoEndDict(void *c) {
    extStorageInfoCtx *ctx = c;
    if (!ctx->in_dict) return;
    /* The last pair leaves a trailing comma. */
    if (ctx->info[sdslen(ctx->info) - 1] == ',') sdsIncrLen(ctx->info, -1);
    ctx->info = sdscat(ctx->info, "\r\n");
    ctx->in_dict = 0;
}

static void extStorageInfoBeginDict(void *c, const char *name) {
    extStorageInfoCtx *ctx = c;
    /* A dict cannot nest. Opening one closes the one before it. */
    extStorageInfoEndDict(ctx);
    ctx->info = sdscatfmt(ctx->info, EXT_STORAGE_ENGINE_INFO_PREFIX "%s:", name);
    ctx->in_dict = 1;
}

int extStorageEngineHasInfo(void) {
    return ext_storage.open && ext_storage.engine->info != NULL;
}

sds extStorageEngineInfoString(sds info) {
    if (!extStorageEngineHasInfo()) return info;

    extStorageInfoCtx ctx = {.info = info, .in_dict = 0};
    const storageInfoSink sink = {
        .ctx = &ctx,
        .add_long_long = extStorageInfoAddLongLong,
        .add_ulong_long = extStorageInfoAddULongLong,
        .add_double = extStorageInfoAddDouble,
        .add_cstring = extStorageInfoAddCString,
        .begin_dict = extStorageInfoBeginDict,
        .end_dict = extStorageInfoEndDict,
    };
    ext_storage.engine->info(&sink);
    /* A dict the storage engine left open still ends its line. */
    extStorageInfoEndDict(&ctx);
    return ctx.info;
}

storageState getStorageState(const robj *o) {
    return (storageState)o->storage_state;
}

void setStorageState(robj *o, storageState state) {
    o->storage_state = state;
}

/* True when the value of 'o' may be moved to the storage engine. The value
 * must still be in memory and be the only reference to its allocation.
 * Embedded strings and INT encodings have no separate allocation to free.
 * Module values have no serializer yet (#81). A key with a TTL, or a hash with
 * field expirations, stays in DRAM because expiry deletes and changes values
 * without checking where they are.
 * TODO(#57): spill them once expiry handles keys on flash. */
static bool isSpillCandidate(const robj *o) {
    if (!extStorageIsMemoryOnly(o) || o->hasembval || objectGetRefcount(o) != 1) return false;
    if (objectGetEncoding(o) == OBJ_ENCODING_INT || objectGetType(o) == OBJ_MODULE) return false;
    if (objectGetExpire(o) != EXPIRY_NONE) return false;
    return !(objectGetType(o) == OBJ_HASH && hashTypeHasVolatileFields((robj *)o));
}

/* Whether data tiering spills by LRU while maxmemory-policy evicts by LFU, or
 * the other way round. A key has one lru field, holding either an LRU clock or
 * an LFU counter, so the two can't rank by different ones. */
bool extStorageSpillPolicyConflicts(void) {
    if (!server.ext_storage_enabled) return false;
    if (!(server.maxmemory_policy & (MAXMEMORY_FLAG_LRU | MAXMEMORY_FLAG_LFU))) return false;
    return (server.maxmemory_policy & MAXMEMORY_FLAG_LFU) != (server.ext_storage_spill_policy & MAXMEMORY_FLAG_LFU);
}

/* When most keys are already on flash, one sample can miss every spillable
 * key. Retry a few times before giving up. */
#define SPILL_SELECT_RETRIES 8

/* Returns the coldest spillable key, or NULL if none was sampled. Every key is
 * ranked by ext-storage-spill-policy, whatever the maxmemory-policy. */
robj *extStorageSpillSelectCandidate(int *dbid) {
    for (int i = 0; i <= SPILL_SELECT_RETRIES; i++) {
        robj *entry = evictionPoolPopColdest(server.ext_storage_spill_policy, isSpillCandidate, dbid);
        if (entry) return entry;
    }
    return NULL;
}

/* Submits an item to the storage engine, which borrows it until the completion
 * is polled. On any status other than STORAGE_OK nothing changes. */
storageStatus extStorageSpillItem(int dbid, robj *entry) {
    serverAssert(ext_storage.open && isSpillCandidate(entry));

    spillRequest *req = zcalloc(sizeof(*req));
    req->request.entry = entry;
    sds key = objectGetKey(entry);
    incrRefCount(entry);                    /* Released in spillComplete(), keeps defrag from moving the entry. */
    ext_storage.stats.num_items_spilling++; /* Before put_async, which may serialize the entry before it returns. */
    storageStatus status = ext_storage.engine->put_async((uint32_t)dbid, key, sdslen(key), entry, &req->request);
    if (status != STORAGE_OK) {
        ext_storage.stats.num_items_spilling--;
        decrRefCount(entry);
        zfree(req);
        ext_storage.stats.total_num_spills_refused++;
        return status;
    }

    setStorageState(entry, STORAGE_STATE_COPYING_TO_FLASH);
    extStorageKeepAwake();
    return STORAGE_OK;
}

/* Most keys one DEBUG EXT-STORAGE SPILL submits.
 * TODO(#80): drop the cap once spilling is throttled. */
#define DEBUG_SPILL_MAX_KEYS 256

/* DEBUG EXT-STORAGE SPILL <key> [<key> ...]
 * Submits each key's value to the storage engine. */
static void extStorageDebugSpill(client *c) {
    if (c->argc < 4) {
        addReplySubcommandSyntaxError(c);
        return;
    }
    if (c->argc - 3 > DEBUG_SPILL_MAX_KEYS) {
        addReplyErrorFormat(c, "DEBUG EXT-STORAGE SPILL takes at most %d keys", DEBUG_SPILL_MAX_KEYS);
        return;
    }
    /* Stops at the first key that fails. The keys before it stay submitted. */
    for (int j = 3; j < c->argc; j++) {
        sds key = objectGetVal(c->argv[j]);
        robj *entry = dbFind(c->db, key);
        if (entry == NULL) {
            addReplyErrorFormat(c, "No such key '%s'", key);
            return;
        }
        storageState state = getStorageState(entry);
        /* Already on flash or on its way there, so there's nothing to do. */
        if (state == STORAGE_STATE_COPYING_TO_FLASH || state == STORAGE_STATE_ONLY_FLASH) continue;
        if (!isSpillCandidate(entry)) {
            addReplyErrorFormat(c, "The key '%s' can't be spilled", key);
            return;
        }
        if (extStorageSpillItem(c->db->id, entry) != STORAGE_OK) {
            addReplyErrorFormat(c, "Spilling the key '%s' failed", key);
            return;
        }
    }
    addReply(c, shared.ok);
}

/* Handles DEBUG EXT-STORAGE. Returns 0, without replying, for any other DEBUG
 * subcommand. */
int extStorageDebugCommand(client *c) {
    if (c->argc < 3 || strcasecmp(objectGetVal(c->argv[1]), "ext-storage")) return 0;
    if (!ext_storage.open) {
        addReplyError(c, "ext-storage is not enabled");
        return 1;
    }
    const char *subcommand = objectGetVal(c->argv[2]);
    if (!strcasecmp(subcommand, "spill")) {
        extStorageDebugSpill(c);
    } else if (!strcasecmp(subcommand, "pause-foreground") || !strcasecmp(subcommand, "pause-background")) {
        extStorageDebugPause(c, subcommand);
    } else {
        addReplySubcommandSyntaxError(c);
    }
    return 1;
}

/* Frees the value the way dbSetValue() frees an overwritten one. The object,
 * which holds the key, stays.
 * TODO(#81): pass the key and dbid once module values spill, since a module's
 * free_effort callback may read them. */
static void spillFreeValue(robj *entry) {
    robj *val = createObject(objectGetType(entry), objectGetVal(entry));
    val->encoding = objectGetEncoding(entry);
    objectSetVal(entry, NULL);
    if (server.lazyfree_lazy_server_del)
        freeObjAsync(NULL, val, -1);
    else
        decrRefCount(val);
}

/* Handles a finished write. A write accepted by the storage engine must
 * succeed, so the value is always freed. */
static void spillComplete(const storageCompletion *comp) {
    spillRequest *req = (spillRequest *)comp->request;
    robj *entry = req->request.entry;
    serverAssert(getStorageState(entry) == STORAGE_STATE_COPYING_TO_FLASH);
    serverAssert(comp->status == STORAGE_OK);

    spillFreeValue(entry);
    setStorageState(entry, STORAGE_STATE_ONLY_FLASH);
    spillAccountSubtractSized(req);
    ext_storage.stats.num_items_spilling--;
    ext_storage.stats.total_num_items_spilled++;
    ext_storage.stats.total_bytes_spilled += comp->stored_bytes;

    /* Unblock clients blocked on the key while it was being spilled. */
    sds name = objectGetKey(entry);
    robj *key = createStringObject(name, sdslen(name));
    unblockClientsInUseOnKey(key);
    decrRefCount(key);
    decrRefCount(entry);
    zfree(req);
}

/* ---------------------------------------------------------------------------
 * Fetching Paths
 * ---------------------------------------------------------------------------*/

/* Hands one fetch to the storage engine. Returns STORAGE_WOULDBLOCK, with
 * nothing changed, when the queue is full. */
static storageStatus submitFetch(int dbid, robj *o) {
    sds key = objectGetKey(o);
    storageRequestContext *req = zcalloc(sizeof(*req));
    req->entry = o;
    storageStatus st = ext_storage.engine->get_async(dbid, key, sdslen(key), req);
    if (st == STORAGE_WOULDBLOCK) {
        zfree(req);
        return st;
    }
    if (st != STORAGE_OK) serverPanic("Storage engine rejected the fetch");
    incrRefCount(o); /* Released in handleGetCompletion. */
    setStorageState(o, STORAGE_STATE_COPYING_TO_MEMORY);
    ext_storage.stats.num_items_fetching++;
    extStorageKeepAwake();
    return STORAGE_OK;
}

/* Puts a fetch or a delete aside until a queue slot frees. The clients blocked
 * on the key stay blocked meanwhile. The entry is COPYING_TO_MEMORY, as when
 * submitted, so it gets no second request and is not spilled. */
static deferredRequest *deferRequest(int dbid, robj *o, storageOpType op) {
    deferredRequest *df = zcalloc(sizeof(*df));
    df->dbid = dbid;
    df->entry = o;
    df->since = mstime();
    df->op = op;
    incrRefCount(o); /* Released when the request is submitted or dropped. */
    listAddNodeTail(ext_storage.deferred_requests, df);
    setStorageState(o, STORAGE_STATE_COPYING_TO_MEMORY);
    if (op == STORAGE_OP_DEL) {
        ext_storage.stats.num_deletes_deferred++;
        ext_storage.stats.total_num_deletes_deferred++;
    } else {
        ext_storage.stats.num_fetches_deferred++;
        ext_storage.stats.total_num_fetches_deferred++;
    }
    return df;
}

/* Submits a fetch for one ONLY_FLASH object, or defers it when the queue is
 * full. */
void submitFetchOrDefer(int dbid, robj *o) {
    serverAssert(getStorageState(o) == STORAGE_STATE_ONLY_FLASH);
    if (submitFetch(dbid, o) == STORAGE_WOULDBLOCK) deferRequest(dbid, o, STORAGE_OP_GET);
}

/* Submits the delete of the flash record of one ONLY_FLASH object, or defers
 * it when the queue is full. */
static void submitDeleteOrDefer(int dbid, robj *o, deleteReason reason, uint64_t client_id) {
    serverAssert(getStorageState(o) == STORAGE_STATE_ONLY_FLASH);
    if (submitDelete(dbid, o, reason, client_id) != STORAGE_WOULDBLOCK) return;
    deferredRequest *df = deferRequest(dbid, o, STORAGE_OP_DEL);
    df->reason = reason;
    df->client_id = client_id;
}

/* Hands a deferred request to the storage engine. */
static storageStatus submitDeferredRequest(deferredRequest *df) {
    switch (df->op) {
    case STORAGE_OP_GET: return submitFetch(df->dbid, df->entry);
    case STORAGE_OP_DEL: return submitDelete(df->dbid, df->entry, df->reason, df->client_id);
    case STORAGE_OP_PUT: break;
    }
    serverPanic("Unexpected deferred request type %d", (int)df->op);
}

/* Takes a deferred request off the list. */
static void removeDeferredRequest(listNode *ln) {
    deferredRequest *df = listNodeValue(ln);
    if (df->op == STORAGE_OP_DEL) {
        ext_storage.stats.num_deletes_deferred--;
    } else {
        ext_storage.stats.num_fetches_deferred--;
    }
    decrRefCount(df->entry);
    zfree(df);
    listDelNode(ext_storage.deferred_requests, ln);
}

/* Drops a deferred request and wakes the clients blocked on its key, so the
 * command runs again against whatever the key is now. Nothing was sent to the
 * storage engine, so a key still in the keyspace goes back to ONLY_FLASH. */
static void dropDeferredRequest(listNode *ln) {
    deferredRequest *df = listNodeValue(ln);
    if (dbFind(server.db[df->dbid], objectGetKey(df->entry)) == df->entry) {
        setStorageState(df->entry, STORAGE_STATE_ONLY_FLASH);
    }
    wakeClientsOnEntry(df->entry);
    removeDeferredRequest(ln);
}

/* Submits deferred requests in arrival order until the queue is full again. A
 * key removed meanwhile by a flush or a diskless load is dropped instead. With
 * 'deletes_only', fetches wait. */
static void retryDeferredRequests(bool deletes_only) {
    listIter li;
    listNode *ln;
    listRewind(ext_storage.deferred_requests, &li);
    while ((ln = listNext(&li)) != NULL) {
        deferredRequest *df = listNodeValue(ln);
        if (deletes_only && df->op != STORAGE_OP_DEL) continue;
        robj *o = df->entry;
        serverDb *db = server.db[df->dbid];
        if (dbFind(db, objectGetKey(o)) != o) {
            dropDeferredRequest(ln);
            continue;
        }
        if (submitDeferredRequest(df) == STORAGE_WOULDBLOCK) return;
        removeDeferredRequest(ln);
    }
}

/* Age of the oldest deferred fetch, 0 when none is waiting. */
static mstime_t oldestDeferredFetchMs(void) {
    listIter li;
    listNode *ln;
    listRewind(ext_storage.deferred_requests, &li);
    while ((ln = listNext(&li)) != NULL) {
        deferredRequest *df = listNodeValue(ln);
        if (df->op == STORAGE_OP_GET) return mstime() - df->since;
    }
    return 0;
}

/* Moves a fetched value into its entry, then unblocks the clients waiting on
 * the key. submitFetch's reference on the request's entry keeps it from being
 * freed or moved by defrag until now. */
static void handleGetCompletion(const storageCompletion *completion) {
    serverAssert(ext_storage.stats.num_items_fetching > 0);
    ext_storage.stats.num_items_fetching--;
    if (completion->status == STORAGE_OK) {
        ext_storage.stats.total_num_items_fetched++;
    } else {
        /* Counted before the panic so it shows in the crash report's INFO. */
        ext_storage.stats.total_num_fetch_errors++;
        serverPanic("Fetch from flash failed"); /* TODO(#137): Proper error handling. */
    }

    robj *entry = completion->request->entry;
    zfree(completion->request);
    serverAssert(getStorageState(entry) == STORAGE_STATE_COPYING_TO_MEMORY);
    serverAssert(objectGetVal(entry) == NULL);

    /* Move the fetched value into the entry with a pointer swap. Loading turns
     * a short string into an embedded one, whose bytes live in the shell freed
     * below, so that value is copied instead. */
    robj *fetched = completion->value;
    serverAssert(objectGetType(entry) == objectGetType(fetched));
    if (fetched->hasembval) {
        objectSetVal(entry, sdsdup(objectGetVal(fetched)));
        objectSetEncoding(entry, OBJ_ENCODING_RAW);
    } else {
        objectSetVal(entry, objectGetVal(fetched));
        objectSetEncoding(entry, objectGetEncoding(fetched));
        objectSetVal(fetched, NULL);
    }
    decrRefCount(fetched); /* decrRefCount skips a NULL value, so only the shell is freed. */
    /* A fetched key was just accessed, so it shouldn't be the next spill
     * candidate. Unlike lookupKey, no copy-on-write guard: the header was
     * already written above. */
    entry->lru = lrulfu_touch(entry->lru);
    setStorageState(entry, STORAGE_STATE_ONLY_MEMORY);

    robj key;
    initStaticStringObject(key, objectGetKey(entry));
    unblockClientsInUseOnKey(&key);
    decrRefCount(entry);
}

/* Most keys a command can have before the key array is allocated on the heap. */
#define MAX_NUM_KEYS_FOR_STACK_BUFFER 16

/* Submits the delete of the flash record of 'entry'. Until it completes, the
 * key is COPYING_TO_MEMORY like a fetch, and commands on it block. Returns
 * STORAGE_WOULDBLOCK, with nothing changed, when the queue is full. */
static storageStatus submitDelete(int dbid, robj *entry, deleteReason reason, uint64_t client_id) {
    deleteRequest *req = zcalloc(sizeof(*req));
    req->request.entry = entry;
    req->reason = reason;
    req->dbid = dbid;
    req->client_id = client_id;
    sds name = objectGetKey(entry);
    storageStatus st = ext_storage.engine->del_async((uint32_t)dbid, name, sdslen(name), &req->request);
    if (st == STORAGE_WOULDBLOCK) {
        zfree(req);
        return st;
    }
    if (st != STORAGE_OK) serverPanic("Storage engine rejected the delete");
    incrRefCount(entry); /* Released in freeDeleteRequest(). */
    setStorageState(entry, STORAGE_STATE_COPYING_TO_MEMORY);
    ext_storage.stats.num_items_deleting++;
    extStorageKeepAwake();
    return STORAGE_OK;
}

/* True when the command of 'c' removes its keys without reading them.
 * TODO(#45): a DEL queued in MULTI fetches, since the transaction may not run.
 * TODO(#74): the primary's DEL of a key on flash fetches, which blocks the
 * primary's client. */
static bool isDeleteWithoutValue(client *c) {
    if (c->cmd->proc != delCommand && c->cmd->proc != unlinkCommand) return false;
    return !c->flag.multi && !mustObeyClient(c);
}

/* Returns true if the client was blocked and the command must not run now.
 * TODO(#45): keys fetched while a MULTI command is queued can be spilled again
 * before EXEC, which has no keys of its own to block on. */
bool extStorageBlockClientIfRequired(client *c) {
    if (!ext_storage.open) return false;
    if (!doesCommandHaveKeys(c->cmd)) return false;

    /* If any of the keys are spilled for this command, then block the client for tiered storage. */
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommand(c->cmd, c->argv, c->argc, &result);

    robj *stackbuf[MAX_NUM_KEYS_FOR_STACK_BUFFER];
    robj **keys = numkeys <= MAX_NUM_KEYS_FOR_STACK_BUFFER ? stackbuf : zmalloc(sizeof(robj *) * numkeys);
    int n = 0;
    bool is_delete = isDeleteWithoutValue(c);
    for (int i = 0; i < numkeys; i++) {
        robj *key = c->argv[result.keys[i].pos];
        robj *item = dbFind(c->db, objectGetVal(key));
        if (item == NULL) continue;
        switch (getStorageState(item)) {
        case STORAGE_STATE_ONLY_MEMORY: continue;
        case STORAGE_STATE_ONLY_FLASH:
            /* A DEL or UNLINK deletes the flash record and never fetches the
             * value. On a full queue the request waits for a slot. */
            if (is_delete) {
                submitDeleteOrDefer(c->db->id, item, DELETE_REASON_COMMAND, c->id);
            } else {
                submitFetchOrDefer(c->db->id, item);
            }
            break;
        case STORAGE_STATE_COPYING_TO_FLASH:
        case STORAGE_STATE_COPYING_TO_MEMORY:
            /* A spill, fetch or delete is underway. Any command on the key,
             * including a DEL behind a GET, waits for it. */
            break;
        case STORAGE_STATE_PENDING_DELETION:
            /* Any DEL or UNLINK removes a key whose flash record is deleted,
             * then the others see it gone.
             * TODO(#50): SWAPDB can move a key waiting for its DEL to another db.
             * TODO(#74): after a failover makes this node a replica, the
             * primary's DEL of the key blocks the primary's client. */
            if (is_delete) {
                unblockClientsInUseOnKey(key);
                continue;
            }
            break;
        case STORAGE_STATE_NUM_STATES: serverPanic("Invalid storage state");
        }
        keys[n++] = key;
    }
    if (n > 0) blockClientInUseOnKeys(c, n, keys); /* All the keys that spilled. */

    if (keys != stackbuf) zfree(keys);
    getKeysFreeResult(&result);
    return n > 0;
}

/* Keys spilled per call, to bound the time spent selecting. */
#define SPILL_MAX_PER_CALL 64

/* Spills cold keys until the spills in flight are expected to free mem_tofree,
 * what getMaxmemoryState() reports over maxmemory. Spills at most 64, or fewer
 * if no candidate is found or the storage engine refuses one. Every call spills
 * 64 until the first spill is sized, since the mean is 0 until then. Returns
 * false when writes must be rejected, which is only when used memory is over
 * EXT_STORAGE_OOM_PERCENT of maxmemory. Below that, writes go on even when no
 * key could be spilled.
 * TODO(#163): evict a key in memory when no key can be spilled.
 * TODO(#151): make the cap a config.
 * TODO(#150): with lazyfree-lazy-server-del, a completed spill leaves the
 * account before a background thread frees its value, so the loop may spill a
 * few extra keys. */
bool extStorageSpillOverMaxmemory(size_t mem_tofree) {
    if (!extStorageIsActive()) return true;

    for (int i = 0; i < SPILL_MAX_PER_CALL && spillAccountGetEstimatedInflightMem() < mem_tofree; i++) {
        int dbid;
        robj *entry = extStorageSpillSelectCandidate(&dbid);
        if (entry == NULL) {
            ext_storage.stats.total_num_spill_candidate_misses++;
            break;
        }
        if (extStorageSpillItem(dbid, entry) != STORAGE_OK) break;
    }

    if (mem_tofree > server.maxmemory / 100 * (EXT_STORAGE_OOM_PERCENT - 100)) {
        ext_storage.stats.total_num_spill_rounds_over_oom_limit++;
        return false;
    }
    return true;
}

/* Waits for every spill in flight and every delete in flight or waiting for a
 * slot. The caller then frees the keys of 'dbnum', or of every db when it is
 * -1, so their pending deletions are forgotten. A DEBUG pause would make the
 * wait endless, so it is lifted first. */
void extStorageDrain(int dbnum) {
    if (!ext_storage.open) return;
    if (ext_storage.is_foreground_paused || ext_storage.is_background_paused) {
        serverLog(LL_WARNING, "Lifting the DEBUG pause of storage engine \"%s\" to drain requests in flight.",
                  ext_storage.engine->name);
        extStorageResumeProcessing();
    }
    while (ext_storage.stats.num_items_spilling > 0 || ext_storage.stats.num_items_deleting > 0 ||
           ext_storage.stats.num_deletes_deferred > 0) {
        extStoragePollCompletions();
        retryDeferredRequests(true);
    }
    discardPendingDeletions(dbnum);
}

#endif /* USE_EXT_STORAGE */
