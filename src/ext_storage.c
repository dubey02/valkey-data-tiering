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
#include "script.h"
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
    /* Fetches the storage engine accepted whose completion is not handled yet. */
    uint64_t num_items_fetching;
    /* Fetches that completed with an error. */
    uint64_t total_num_fetch_errors;
    /* Fetches the storage engine refused for lack of a queue slot. */
    uint64_t total_num_fetches_deferred;
    /* Keep-awake timer runs. */
    uint64_t total_num_keep_awake_wakeups;
    /* Script and module commands that waited for keys not in memory before they ran. */
    uint64_t total_num_sync_waits;
    /* Time those waits took, in microseconds. */
    uint64_t total_sync_wait_us;
} extStorageStats;

/* A fetch waiting for a queue slot. */
typedef struct deferredFetch {
    uint32_t storage_dbid;
    robj *entry; /* Referenced until the fetch is submitted or dropped. */
    mstime_t since;
} deferredFetch;

/* A set of entry pointers. The hashtable defaults hash and compare the pointer
 * itself. The reference held by the deferred fetch keeps the entry in place,
 * so the pointer stays valid. */
static hashtableType deferredFetchSetType = {0};

/* A key name that stays in memory, with the number of holds on it. Names are
 * held across all databases. */
typedef struct heldKey {
    sds name;
    unsigned long count;
} heldKey;

/* The key names a client holds until its command finishes. */
typedef struct extLease {
    client *owner;
    int numkeys;
    sds *keys;
} extLease;

static const void *heldKeyGetName(const void *entry) {
    return ((const heldKey *)entry)->name;
}

static void heldKeyFree(void *entry) {
    heldKey *hk = entry;
    sdsfree(hk->name);
    zfree(hk);
}

static hashtableType heldKeyType = {
    .entryGetKey = heldKeyGetName,
    .hashFunction = dictSdsHash,
    .keyCompare = dictSdsKeyCompare,
    .entryDestructor = heldKeyFree,
};

static const void *leaseGetOwner(const void *entry) {
    return ((const extLease *)entry)->owner;
}

static void leaseFree(void *entry) {
    extLease *lease = entry;
    for (int i = 0; i < lease->numkeys; i++) sdsfree(lease->keys[i]);
    zfree(lease->keys);
    zfree(lease);
}

/* One lease per client, found by the client pointer. A lease is released
 * before its client is freed. */
static hashtableType leaseType = {
    .entryGetKey = leaseGetOwner,
    .entryDestructor = leaseFree,
};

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
    /* Fetches refused for lack of a queue slot, in arrival order. */
    list *deferred_fetches;
    /* The deferred entries, so a second client on one key adds no second fetch. */
    hashtable *deferred_fetch_index;
    /* Key names that must not spill, with their hold counts. */
    hashtable *held_keys;
    /* One extLease per client that holds keys. */
    hashtable *leases;
    /* The storage engine db_id of the keyspace at each database index. */
    uint32_t *storage_dbid_of_db;
    /* The database index of the keyspace with each storage engine db_id. */
    int *db_of_storage_dbid;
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
    ext_storage.deferred_fetches = listCreate();
    ext_storage.deferred_fetch_index = hashtableCreate(&deferredFetchSetType);
    ext_storage.held_keys = hashtableCreate(&heldKeyType);
    ext_storage.leases = hashtableCreate(&leaseType);
    ext_storage.storage_dbid_of_db = zmalloc(sizeof(uint32_t) * server.dbnum);
    ext_storage.db_of_storage_dbid = zmalloc(sizeof(int) * server.dbnum);
    for (int i = 0; i < server.dbnum; i++) {
        ext_storage.storage_dbid_of_db[i] = (uint32_t)i;
        ext_storage.db_of_storage_dbid[i] = i;
    }
    spillAccountReset();

    serverLog(LL_NOTICE, "Data tiering enabled. Storage engine \"%s\", capacity %llu bytes.", engine->name,
              (unsigned long long)server.ext_storage_capacity);
}

/* Completions
 * extStorageBeforeSleep and the shutdown drain both go through here. */

static void spillComplete(const storageCompletion *comp);
static void handleGetCompletion(const storageCompletion *completion);
static void retryDeferredFetches(void);
static void dropDeferredFetch(listNode *ln);
static mstime_t oldestDeferredFetchMs(void);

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
        if (completion->status == STORAGE_OK) ext_storage.stats.total_num_items_deleted++;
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
    return ext_storage.stats.num_items_spilling + ext_storage.stats.num_items_fetching > 0;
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
    /* Completions free queue slots. Waiting fetches take them before the next pass spills. */
    monotime start = getMonotonicUs();
    while (extStoragePollCompletions() == EXT_STORAGE_POLL_BATCH &&
           getMonotonicUs() - start < EXT_STORAGE_DRAIN_BUDGET_US) {
    }
    retryDeferredFetches();
    spillIfOverMaxmemory();
    debugServerAssert(ext_storage.is_keep_awake_running || !extStorageHasRequestsInFlight());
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

/* A wait for requests in flight would never end under a DEBUG pause. */
static void extStorageLiftDebugPause(const char *reason) {
    if (!ext_storage.is_foreground_paused && !ext_storage.is_background_paused) return;
    serverLog(LL_WARNING, "Lifting the DEBUG pause of storage engine \"%s\" to %s.", ext_storage.engine->name, reason);
    extStorageResumeProcessing();
}

/* Closes the storage engine. Outstanding requests are polled and handled first.
 * Nothing new is submitted, so the drain ends when they finish. Any DEBUG
 * pause is lifted first. */
void extStorageDeinit(void) {
    if (!ext_storage.open) return;
    extStorageResumeProcessing();
    /* A deferred fetch was never handed to the storage engine, so it is dropped. */
    listNode *ln;
    while ((ln = listFirst(ext_storage.deferred_fetches)) != NULL) dropDeferredFetch(ln);
    listRelease(ext_storage.deferred_fetches);
    ext_storage.deferred_fetches = NULL;
    hashtableRelease(ext_storage.deferred_fetch_index);
    ext_storage.deferred_fetch_index = NULL;
    hashtableRelease(ext_storage.leases);
    ext_storage.leases = NULL;
    hashtableRelease(ext_storage.held_keys);
    ext_storage.held_keys = NULL;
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
    ext_storage.open = 0;
    ext_storage.engine = NULL;
    zfree(ext_storage.storage_dbid_of_db);
    ext_storage.storage_dbid_of_db = NULL;
    zfree(ext_storage.db_of_storage_dbid);
    ext_storage.db_of_storage_dbid = NULL;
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
                        "ext_storage_num_items_fetching_from_storage:%llu\r\n"
                        "ext_storage_total_num_fetch_errors:%llu\r\n"
                        "ext_storage_num_fetches_deferred:%lu\r\n"
                        "ext_storage_total_num_fetches_deferred:%llu\r\n"
                        "ext_storage_deferred_fetch_oldest_ms:%lld\r\n"
                        "ext_storage_total_num_keep_awake_wakeups:%llu\r\n"
                        "ext_storage_num_keys_held:%zu\r\n"
                        "ext_storage_total_num_sync_waits:%llu\r\n"
                        "ext_storage_total_sync_wait_us:%llu\r\n"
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
                        (unsigned long long)st->num_items_fetching,
                        (unsigned long long)st->total_num_fetch_errors,
                        listLength(ext_storage.deferred_fetches),
                        (unsigned long long)st->total_num_fetches_deferred,
                        (long long)oldestDeferredFetchMs(),
                        (unsigned long long)st->total_num_keep_awake_wakeups,
                        hashtableSize(ext_storage.held_keys),
                        (unsigned long long)st->total_num_sync_waits,
                        (unsigned long long)st->total_sync_wait_us,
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

/* ---------------------------------------------------------------------------
 * Holds
 * ---------------------------------------------------------------------------*/

static bool isKeyHeld(const robj *o) {
    if (ext_storage.held_keys == NULL || hashtableSize(ext_storage.held_keys) == 0) return false;
    return hashtableFind(ext_storage.held_keys, objectGetKey(o), NULL);
}

static void holdKey(sds name) {
    heldKey *hk;
    if (hashtableFind(ext_storage.held_keys, name, (void **)&hk)) {
        hk->count++;
        return;
    }
    hk = zmalloc(sizeof(*hk));
    hk->name = sdsdup(name);
    hk->count = 1;
    serverAssert(hashtableAdd(ext_storage.held_keys, hk));
}

static void unholdKey(sds name) {
    heldKey *hk;
    serverAssert(hashtableFind(ext_storage.held_keys, name, (void **)&hk));
    if (--hk->count == 0) serverAssert(hashtableDelete(ext_storage.held_keys, name));
}

/* Drops the keys the client holds, if any. */
void extStorageReleaseHold(client *c) {
    if (ext_storage.leases == NULL || hashtableSize(ext_storage.leases) == 0) return;
    extLease *lease;
    if (!hashtablePop(ext_storage.leases, c, (void **)&lease)) return;
    for (int i = 0; i < lease->numkeys; i++) unholdKey(lease->keys[i]);
    leaseFree(lease);
}

/* Holds every key name in 'keys' for the client. */
static void acquireHold(client *c, robj **keys, int numkeys) {
    extLease *lease = zmalloc(sizeof(*lease));
    lease->owner = c;
    lease->numkeys = numkeys;
    lease->keys = zmalloc(sizeof(sds) * numkeys);
    for (int i = 0; i < numkeys; i++) {
        lease->keys[i] = sdsdup(objectGetVal(keys[i]));
        holdKey(lease->keys[i]);
    }
    serverAssert(hashtableAdd(ext_storage.leases, lease));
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
 * A held key stays in memory until its command runs.
 * Module values have no serializer yet (#81). A key with a TTL, or a hash with
 * field expirations, stays in DRAM because expiry deletes and changes values
 * without checking where they are.
 * TODO(#57): spill them once expiry handles keys on flash. */
static bool isSpillCandidate(const robj *o) {
    if (!extStorageIsMemoryOnly(o) || o->hasembval || objectGetRefcount(o) != 1) return false;
    if (isKeyHeld(o)) return false;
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

/* The storage engine db_id of the keyspace now at database index 'dbid'. */
static uint32_t storageDbIdOf(int dbid) {
    debugServerAssert(dbid >= 0 && dbid < server.dbnum);
    return ext_storage.storage_dbid_of_db[dbid];
}

/* The database that now holds the keyspace with storage engine db_id 'storage_dbid'. */
static serverDb *dbOfStorageDbId(uint32_t storage_dbid) {
    debugServerAssert(storage_dbid < (uint32_t)server.dbnum);
    return server.db[ext_storage.db_of_storage_dbid[storage_dbid]];
}

void extStorageSwapDb(int id1, int id2) {
    if (!ext_storage.open) return;
    uint32_t storage_dbid1 = storageDbIdOf(id1);
    uint32_t storage_dbid2 = storageDbIdOf(id2);
    ext_storage.storage_dbid_of_db[id1] = storage_dbid2;
    ext_storage.storage_dbid_of_db[id2] = storage_dbid1;
    ext_storage.db_of_storage_dbid[storage_dbid1] = id2;
    ext_storage.db_of_storage_dbid[storage_dbid2] = id1;
    debugServerAssert(ext_storage.db_of_storage_dbid[storageDbIdOf(id1)] == id1);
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
    storageStatus status = ext_storage.engine->put_async(storageDbIdOf(dbid), key, sdslen(key), entry, &req->request);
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
static storageStatus submitFetch(uint32_t storage_dbid, robj *o) {
    sds key = objectGetKey(o);
    storageRequestContext *req = zcalloc(sizeof(*req));
    req->entry = o;
    storageStatus st = ext_storage.engine->get_async(storage_dbid, key, sdslen(key), req);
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

/* Puts a fetch aside until a queue slot frees. The entry stays ONLY_FLASH and
 * the clients blocked on the key stay blocked meanwhile. */
static void deferFetch(uint32_t storage_dbid, robj *o) {
    deferredFetch *df = zmalloc(sizeof(*df));
    df->storage_dbid = storage_dbid;
    df->entry = o;
    df->since = mstime();
    incrRefCount(o); /* Released when the fetch is submitted or dropped. */
    listAddNodeTail(ext_storage.deferred_fetches, df);
    serverAssert(hashtableAdd(ext_storage.deferred_fetch_index, o));
    ext_storage.stats.total_num_fetches_deferred++;
}

/* Submits a fetch for one ONLY_FLASH object, or defers it when the queue is
 * full. A key whose fetch is already deferred gets no second one. */
void fetchItem(serverDb *db, robj *key) {
    robj *o = dbFind(db, objectGetVal(key));
    storageState state = getStorageState(o);
    if (state == STORAGE_STATE_COPYING_TO_MEMORY) return;
    serverAssert(state == STORAGE_STATE_ONLY_FLASH);
    if (hashtableFind(ext_storage.deferred_fetch_index, o, NULL)) return;
    uint32_t storage_dbid = storageDbIdOf(db->id);
    if (submitFetch(storage_dbid, o) == STORAGE_WOULDBLOCK) deferFetch(storage_dbid, o);
}

/* Takes a deferred fetch off the list and the index. */
static void removeDeferredFetch(listNode *ln) {
    deferredFetch *df = listNodeValue(ln);
    serverAssert(hashtableDelete(ext_storage.deferred_fetch_index, df->entry));
    decrRefCount(df->entry);
    zfree(df);
    listDelNode(ext_storage.deferred_fetches, ln);
}

/* Drops a deferred fetch and wakes the clients blocked on its key, so the
 * command runs again against whatever the key is now. */
static void dropDeferredFetch(listNode *ln) {
    deferredFetch *df = listNodeValue(ln);
    robj key;
    initStaticStringObject(key, objectGetKey(df->entry));
    unblockClientsInUseOnKey(&key);
    removeDeferredFetch(ln);
}

/* Submits deferred fetches in arrival order until the queue is full again. A
 * key that was flushed or replaced meanwhile is dropped instead. */
static void retryDeferredFetches(void) {
    listNode *ln;
    while ((ln = listFirst(ext_storage.deferred_fetches)) != NULL) {
        deferredFetch *df = listNodeValue(ln);
        robj *o = df->entry;
        if (dbFind(dbOfStorageDbId(df->storage_dbid), objectGetKey(o)) != o) {
            dropDeferredFetch(ln);
            continue;
        }
        serverAssert(getStorageState(o) == STORAGE_STATE_ONLY_FLASH);
        if (submitFetch(df->storage_dbid, o) == STORAGE_WOULDBLOCK) return;
        removeDeferredFetch(ln);
    }
}

/* Age of the oldest deferred fetch, 0 when none is waiting. */
static mstime_t oldestDeferredFetchMs(void) {
    listNode *ln = listFirst(ext_storage.deferred_fetches);
    if (ln == NULL) return 0;
    return mstime() - ((deferredFetch *)listNodeValue(ln))->since;
}

/* Moves a fetched value into its entry, then unblocks the clients waiting on
 * the key. fetchItem's reference on the request's entry keeps it from being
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

/* Determines if the client should be blocked on a key. */
static bool shouldBlockClientOnKey(robj *item) {
    if (!item) return false; /* If the item doesn't exist, external storage doesn't handle it */
    storageState state = getStorageState(item);
    return state != STORAGE_STATE_ONLY_MEMORY;
}

/* Determines if a fetchRequest should be submitted. */
static bool shouldFetchItem(robj *item) {
    if (!item) return false; /* If the item doesn't exist, external storage doesn't handle it */
    storageState state = getStorageState(item);
    return state == STORAGE_STATE_ONLY_FLASH;
}

/* Most keys a command can have before the key arrays are allocated on the heap. */
#define MAX_NUM_KEYS_FOR_STACK_BUFFER 16

/* The keys a command or a transaction uses, each with the database it is read
 * from. */
typedef struct commandKeys {
    int n;
    int cap;
    robj **keys;
    int *dbids;
    robj *stack_keys[MAX_NUM_KEYS_FOR_STACK_BUFFER];
    int stack_dbids[MAX_NUM_KEYS_FOR_STACK_BUFFER];
} commandKeys;

static void commandKeysInit(commandKeys *ck) {
    ck->n = 0;
    ck->cap = MAX_NUM_KEYS_FOR_STACK_BUFFER;
    ck->keys = ck->stack_keys;
    ck->dbids = ck->stack_dbids;
}

static void commandKeysFree(commandKeys *ck) {
    if (ck->keys == ck->stack_keys) return;
    zfree(ck->keys);
    zfree(ck->dbids);
}

static void commandKeysAdd(commandKeys *ck, robj *key, int dbid) {
    if (ck->n == ck->cap) {
        int cap = ck->cap * 2;
        if (ck->keys == ck->stack_keys) {
            ck->keys = zmalloc(sizeof(robj *) * cap);
            ck->dbids = zmalloc(sizeof(int) * cap);
            memcpy(ck->keys, ck->stack_keys, sizeof(robj *) * ck->n);
            memcpy(ck->dbids, ck->stack_dbids, sizeof(int) * ck->n);
        } else {
            ck->keys = zrealloc(ck->keys, sizeof(robj *) * cap);
            ck->dbids = zrealloc(ck->dbids, sizeof(int) * cap);
        }
        ck->cap = cap;
    }
    ck->keys[ck->n] = key;
    ck->dbids[ck->n] = dbid;
    ck->n++;
}

/* The database a MOVE, or a COPY with DB, writes the key at argv[pos] to.
 * COPY uses its last DB clause. Returns -1 for any other key or a bad command. */
static int crossDbTarget(struct serverCommand *cmd, robj **argv, int argc, int pos) {
    bool is_move = cmd->proc == moveCommand && pos == 1;
    bool is_copy = cmd->proc == copyCommand && pos == 2;
    if (!is_move && !is_copy) return -1;
    int count;
    int *positions = cmd->get_dbid_args(argv, argc, &count);
    if (positions == NULL) return -1;
    long long dbid;
    getLongLongFromObject(argv[positions[count - 1]], &dbid); /* Range checked by get_dbid_args. */
    zfree(positions);
    return (int)dbid;
}

/* Adds the keys of one command run in database 'curdb'. Inside EXEC,
 * 'cur_to_orig_db' maps a database index, as seen after the SWAPDBs queued
 * before the command, to the database that holds that keyspace now. MOVE reads
 * its key in 'curdb' and writes it in the target. */
static void collectCommandKeys(struct serverCommand *cmd, robj **argv, int argc, int curdb, const int *cur_to_orig_db, commandKeys *ck) {
    if (!doesCommandHaveKeys(cmd)) return;
    getKeysResult result;
    initGetKeysResult(&result);
    int numkeys = getKeysFromCommand(cmd, argv, argc, &result);
    int here = cur_to_orig_db ? cur_to_orig_db[curdb] : curdb;
    for (int i = 0; i < numkeys; i++) {
        robj *key = argv[result.keys[i].pos];
        int target = crossDbTarget(cmd, argv, argc, result.keys[i].pos);
        if (target == -1) {
            commandKeysAdd(ck, key, here);
            continue;
        }
        commandKeysAdd(ck, key, cur_to_orig_db ? cur_to_orig_db[target] : target);
        if (cmd->proc == moveCommand) commandKeysAdd(ck, key, here);
    }
    getKeysFreeResult(&result);
}

/* Adds the keys of every queued command. A queued SELECT or SWAPDB changes the
 * database the later commands read from. */
static void collectExecKeys(client *c, commandKeys *ck) {
    int curdb = c->db->id;
    int *cur_to_orig_db = NULL;
    for (int j = 0; j < c->mstate->count; j++) {
        multiCmd *mc = &c->mstate->commands[j];
        int id1, id2;
        if (mc->cmd->proc == selectCommand) {
            if (getParamsForSelect(mc->argc, mc->argv, c, &id1)) curdb = id1;
            continue;
        }
        if (mc->cmd->proc == swapdbCommand) {
            if (getParamsForSwapdb(mc->argc, mc->argv, c, &id1, &id2)) {
                if (cur_to_orig_db == NULL) {
                    cur_to_orig_db = zmalloc(sizeof(int) * server.dbnum);
                    for (int i = 0; i < server.dbnum; i++) cur_to_orig_db[i] = i;
                }
                int tmp = cur_to_orig_db[id1];
                cur_to_orig_db[id1] = cur_to_orig_db[id2];
                cur_to_orig_db[id2] = tmp;
            }
            continue;
        }
        collectCommandKeys(mc->cmd, mc->argv, mc->argc, curdb, cur_to_orig_db, ck);
    }
    zfree(cur_to_orig_db);
}

/* Starts a fetch for each key on flash. Returns how many keys are not in
 * memory, and stores them in 'waiting' unless it is NULL. */
static int fetchKeys(commandKeys *ck, robj **waiting) {
    int n = 0;
    for (int i = 0; i < ck->n; i++) {
        serverDb *db = server.db[ck->dbids[i]];
        if (db == NULL) continue; /* A database never selected has no keys. */
        robj *item = dbFind(db, objectGetVal(ck->keys[i]));
        if (!shouldBlockClientOnKey(item)) continue;
        if (waiting) waiting[n] = ck->keys[i];
        n++;
        /* fetchItem should go last because it can mutate the storage state. */
        if (shouldFetchItem(item)) fetchItem(db, ck->keys[i]);
    }
    return n;
}

/* Returns true if the client was blocked and the command must not run now.
 * A command queued in MULTI is not checked. EXEC checks the keys of every
 * queued command. A blocked client holds all its keys, so none of them spills
 * before the command runs. Nothing can spill between this check and the
 * command, so a client that does not block holds nothing.
 * Commands a script or module runs are checked by extStorageWaitForKeys(). */
bool extStorageBlockClientIfRequired(client *c) {
    if (!ext_storage.open) return false;
    extStorageReleaseHold(c);
    bool is_exec = c->cmd->proc == execCommand;
    if (c->flag.multi && !is_exec) return false;

    commandKeys ck;
    commandKeysInit(&ck);
    if (is_exec) {
        /* EXEC without MULTI, or a transaction that will abort, runs nothing. */
        if (!c->flag.multi || c->flag.dirty_cas || c->flag.dirty_exec) return false;
        collectExecKeys(c, &ck);
    } else {
        collectCommandKeys(c->cmd, c->argv, c->argc, c->db->id, NULL, &ck);
    }

    robj *stackbuf[MAX_NUM_KEYS_FOR_STACK_BUFFER];
    robj **blocking = ck.n <= MAX_NUM_KEYS_FOR_STACK_BUFFER ? stackbuf : zmalloc(sizeof(robj *) * ck.n);
    int num_blocking = fetchKeys(&ck, blocking);
    if (num_blocking > 0) {
        acquireHold(c, ck.keys, ck.n);
        blockClientInUseOnKeys(c, num_blocking, blocking);
    }

    if (blocking != stackbuf) zfree(blocking);
    commandKeysFree(&ck);
    return num_blocking > 0;
}

/* A stuck sync wait logs a warning this often. */
#define EXT_STORAGE_SYNC_WAIT_WARN_US 5000000
/* A sync wait polls without sleeping for this long. */
#define EXT_STORAGE_SYNC_WAIT_SPIN_US 1000
/* After that, an empty poll sleeps, so a long wait yields the CPU. */
#define EXT_STORAGE_SYNC_WAIT_SLEEP_US 10

/* The error of a command that a killed script runs. The Lua scripting engine
 * replaces it with its own kill error. */
#define EXT_STORAGE_SCRIPT_KILLED_ERR "Script killed by user with SCRIPT KILL or FUNCTION KILL."

/* True when a key of the command is not in memory. Starts no fetch. */
static bool hasKeyNotInMemory(commandKeys *ck) {
    for (int i = 0; i < ck->n; i++) {
        serverDb *db = server.db[ck->dbids[i]];
        if (db && shouldBlockClientOnKey(dbFind(db, objectGetVal(ck->keys[i])))) return true;
    }
    return false;
}

/* TODO(#47): a key a module opens directly is not fetched, and a spill that
 * finishes during the wait frees a value the module still has open. A module
 * command waiting here does not yield as VM_Yield does. */
int extStorageWaitForKeys(client *c, bool in_script, const char **err) {
    if (!ext_storage.open) return 0;
    /* A killed script's error can be caught with pcall, so its later commands are refused too. */
    if (in_script && scriptIsKilled()) {
        *err = EXT_STORAGE_SCRIPT_KILLED_ERR;
        return ECANCELED;
    }
    if (!doesCommandHaveKeys(c->cmd)) return 0;
    commandKeys ck;
    commandKeysInit(&ck);
    collectCommandKeys(c->cmd, c->argv, c->argc, c->db->id, NULL, &ck);
    int ret = 0;
    if (server.in_fork_child != CHILD_TYPE_NONE) {
        /* The storage engine threads don't exist in a forked child, so a fetch would never finish. */
        if (hasKeyNotInMemory(&ck)) {
            *err = "A value held by the storage engine can't be read in a forked process.";
            ret = ESPIPE;
        }
    } else if (fetchKeys(&ck, NULL) > 0) {
        /* A DEBUG pause would never end the wait. A script that can turn busy
         * keeps the pause until it is busy, so other clients see BUSY first. */
        bool can_turn_busy = in_script && server.busy_reply_threshold > 0;
        monotime start = getMonotonicUs();
        uint64_t next_warn_us = EXT_STORAGE_SYNC_WAIT_WARN_US;
        do {
            if (!can_turn_busy || scriptIsTimedout()) extStorageLiftDebugPause("finish a sync wait");
            uint64_t waited_us = getMonotonicUs() - start;
            if (extStoragePollCompletions() == 0) {
                /* A busy script answers other clients here and can be killed. */
                if (in_script && scriptInterruptRunning() == SCRIPT_KILL) {
                    *err = EXT_STORAGE_SCRIPT_KILLED_ERR;
                    ret = ECANCELED;
                    break;
                }
                if (waited_us >= EXT_STORAGE_SYNC_WAIT_SPIN_US) usleep(EXT_STORAGE_SYNC_WAIT_SLEEP_US);
            }
            retryDeferredFetches();
            if (waited_us >= next_warn_us) {
                serverLog(LL_WARNING, "A script or module command has waited %llu seconds for storage engine \"%s\".",
                          (unsigned long long)(waited_us / 1000000), ext_storage.engine->name);
                next_warn_us += EXT_STORAGE_SYNC_WAIT_WARN_US;
            }
        } while (fetchKeys(&ck, NULL) > 0);
        ext_storage.stats.total_num_sync_waits++;
        ext_storage.stats.total_sync_wait_us += getMonotonicUs() - start;
    }
    commandKeysFree(&ck);
    return ret;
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

/* Waits for every spill in flight to finish. A DEBUG pause would make the wait
 * endless, so it is lifted first. */
void extStorageSpillDrain(void) {
    if (!ext_storage.open) return;
    extStorageLiftDebugPause("drain spills in flight");
    while (ext_storage.stats.num_items_spilling > 0) extStoragePollCompletions();
}

#endif /* USE_EXT_STORAGE */
