/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <cstring>
#include <map>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string>
#include <unistd.h>
#include <vector>

extern "C" {
#include "server.h"
}

#ifdef USE_EXT_STORAGE

extern "C" {
#include "bio.h"
#include "ext_storage.h"
#include "module.h"
#include "storage/storage.h"
#include "storage/storage_flashcache.h"
#include "storage/storage_mock.h"
void submitFetchOrDefer(int dbid, robj *o);
extern hashtableType commandSetType;
void streamFreeCG(streamCG *cg);
void createSharedObjects(void);
storageState getStorageState(const robj *o);
void setStorageState(robj *o, storageState state);
}

/* The log and the thread setup. */
static void testLog(storageLogLevel level, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "[storage %d] ", level);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

static const storageThreadConfig test_thread_config = {};

/* A sink that keeps the reported fields by name. The mock reports only
 * unsigned counters, so the other field kinds are not kept. */
typedef std::map<std::string, unsigned long long> StatMap;
static void sinkAddULongLong(void *c, const char *name, unsigned long long v) {
    (*(StatMap *)c)[name] = v;
}
static void sinkAddLongLong(void *, const char *, long long) {
}
static void sinkAddDouble(void *, const char *, double) {
}
static void sinkAddCString(void *, const char *, const char *) {
}
static void sinkBeginDict(void *, const char *) {
}
static void sinkEndDict(void *) {
}
/* Runs extStorageDebugCommand on DEBUG <args>, returns the raw reply and sets
 * *handled. A module client keeps the reply in c->buf. */
static std::string runDebug(int argc, const char **args, int *handled) {
    if (shared.ok == NULL) createSharedObjects();
    client *c = (client *)zcalloc(sizeof(client));
    c->buf = (char *)zmalloc_usable(PROTO_REPLY_CHUNK_BYTES, &c->buf_usable_size);
    c->reply = listCreate();
    c->deferred_reply_bytes = ULLONG_MAX;
    c->flag.module = 1;
    robj *argv[8];
    argv[0] = createStringObject("debug", 5);
    for (int i = 0; i < argc; i++) argv[i + 1] = createStringObject(args[i], strlen(args[i]));
    c->argv = argv;
    c->argc = argc + 1;

    *handled = extStorageDebugCommand(c);
    std::string reply(c->buf, c->bufpos);

    for (int i = 0; i < c->argc; i++) decrRefCount(argv[i]);
    if (c->deferred_reply_errors) listRelease(c->deferred_reply_errors);
    listRelease(c->reply);
    zfree(c->buf);
    zfree(c);
    return reply;
}

/* Runs DEBUG EXT-STORAGE <subcommand> <value> and returns the raw reply. */
static std::string debugExtStorage(const char *subcommand, const char *value) {
    const char *args[] = {"ext-storage", subcommand, value};
    int handled = 0;
    std::string reply = runDebug(3, args, &handled);
    EXPECT_EQ(handled, 1);
    return reply;
}

static const storageInfoSink stat_map_sink_template = {
    nullptr, sinkAddLongLong, sinkAddULongLong, sinkAddDouble, sinkAddCString, sinkBeginDict, sinkEndDict};

/* ---------------------------------------------------------------------------
 * Mock storage engine
 *
 * These tests drive the mock storage engine with the real serializer.
 * ---------------------------------------------------------------------------*/

/* The real serializer without spill sizing. These tests pass their own tokens
 * as the request, not spill requests, so the request isn't passed on. */
static int serializeIgnoringCtx(const char *key, size_t key_len, const valkeyObject *entry, storageRequestContext *request, char **out) {
    (void)request;
    return extStorageSerializer()->serialize(key, key_len, entry, NULL, out);
}

class StorageMockTest : public ::testing::Test {
  protected:
    MockValkey mock;
    RealValkey real;

    const storageEngine *engine = nullptr;
    storageConfig cfg = {};

    void SetUp() override {
        storageUnregisterEngine();
        /* The real value serde uses the CRC64 table and logs through
         * server.logfile. Both must be initialized. */
        memset(&server, 0, sizeof(valkeyServer));
        server.hz = CONFIG_DEFAULT_HZ;
        server.logfile = zstrdup("");
        crc64_init();

        engine = storageMockEngine();
        cfg.path = "";
        cfg.capacity_bytes = 0; /* unbounded unless a test overrides it */
        cfg.num_databases = 4;
        cfg.serializer = *extStorageSerializer();
        cfg.serializer.serialize = serializeIgnoringCtx;
        cfg.thread_config = test_thread_config;
        cfg.logger = testLog;
    }

    void openEngine() {
        ASSERT_EQ(engine->open(&cfg), STORAGE_OK);
    }

    /* Waits for one completed request. The mock storage engine is async only, so a
     * test submits a request and then waits for its completion. Returns
     * the number of completions fetched into out, 0 if none within max_ticks. */
    int waitForCompletedRequest(storageCompletion *out, int max_ticks = 8) {
        int fetched = 0;
        int retry = max_ticks;
        while (!fetched && retry) {
            storageMockRunIo(1);
            fetched = engine->poll_completions(out, 1);
            retry--;
        }
        return fetched;
    }

    /* Single-operation convenience wrappers. Each submits one async request and
     * waits for its completion, which is what a test does repeatedly against a
     * real async storage engine. A test that wants to observe the intermediate
     * states drives put_async, storageMockRunIo, and poll_completions directly.
     */

    /* Puts a value and returns the completion status. stored_bytes, when not
     * NULL, receives the serialized size. */
    storageStatus putAndWait(uint32_t db_id, sds key, const dbEntry *entry, size_t *stored_bytes) {
        storageStatus submit = engine->put_async(db_id, key, sdslen(key), entry, nullptr);
        if (submit != STORAGE_OK) return submit;
        storageCompletion comp = {};
        EXPECT_EQ(waitForCompletedRequest(&comp), 1);
        if (stored_bytes) *stored_bytes = comp.stored_bytes;
        return comp.status;
    }

    /* Gets a value. On STORAGE_OK, *out receives the value object the caller
     * must release. */
    storageStatus getAndWait(uint32_t db_id, sds key, robj **out) {
        *out = nullptr;
        storageStatus submit = engine->get_async(db_id, key, sdslen(key), nullptr);
        if (submit != STORAGE_OK) return submit;
        storageCompletion comp = {};
        EXPECT_EQ(waitForCompletedRequest(&comp), 1);
        if (comp.status == STORAGE_OK) *out = (robj *)comp.value;
        return comp.status;
    }

    /* Deletes a key and returns the completion status. */
    storageStatus delAndWait(uint32_t db_id, sds key) {
        storageStatus submit = engine->del_async(db_id, key, sdslen(key), nullptr);
        if (submit != STORAGE_OK) return submit;
        storageCompletion comp = {};
        EXPECT_EQ(waitForCompletedRequest(&comp), 1);
        return comp.status;
    }

    /* Reads what the storage engine reports to INFO. The mock runs on this
     * thread, so the counters are current. */
    StatMap readStats() {
        StatMap m;
        storageInfoSink sink = stat_map_sink_template;
        sink.ctx = &m;
        engine->info(&sink);
        return m;
    }

    /* Drains the inflight request. */
    void drainCompletions() {
        storageCompletion done[16];
        int n;
        while ((n = engine->poll_completions(done, 16)) > 0) {
            for (int i = 0; i < n; i++) {
                if (done[i].value) decrRefCount((robj *)done[i].value);
            }
        }
    }

    void TearDown() override {
        /* Resume first, so a test that failed while paused still closes. */
        engine->pause_processing(false);
        drainCompletions();
        EXPECT_EQ(engine->close(), STORAGE_OK);
        storageUnregisterEngine();
        zfree(server.logfile);
        server.logfile = NULL;
    }

    /* Serialized DUMP length of a string value, for byte-accounting asserts. */
    size_t serializedLen(const char *s) {
        robj *o = createStringObject(s, strlen(s));
        char *bytes = nullptr;
        int len = cfg.serializer.serialize("k", 1, o, NULL, &bytes);
        cfg.serializer.free_serialized(bytes);
        decrRefCount(o);
        return (size_t)len;
    }

    /* A keyspace entry, which is what put_async receives. The key is embedded in
     * the object, so this exercises the value accessors that branch on the
     * embedded key, expire, and value. */
    dbEntry *makeEntry(sds key, const char *val, long long expire = EXPIRY_NONE) {
        robj *o = createStringObject(val, strlen(val));
        return objectSetKeyAndExpire(o, key, expire);
    }

    dbEntry *makeIntEntry(sds key, long long val) {
        robj *o = createStringObjectFromLongLong(val);
        return objectSetKeyAndExpire(o, key, EXPIRY_NONE);
    }
};

TEST_F(StorageMockTest, ARegisteredEngineIsFoundByName) {
    ASSERT_EQ(storageRegisterEngine(storageMockEngine()), STORAGE_OK);
    ASSERT_NE(storageLookupEngine("mock"), nullptr);
}

TEST_F(StorageMockTest, RejectsAnEngineWithAMismatchedApiVersion) {
    storageEngine bad = *storageMockEngine();
    bad.api_version = VALKEY_STORAGE_API_VERSION + 1;
    EXPECT_EQ(storageRegisterEngine(&bad), STORAGE_ERR_REJECTED);
    EXPECT_EQ(storageLookupEngine("mock"), nullptr);
}

TEST_F(StorageMockTest, RejectsASecondEngine) {
    ASSERT_EQ(storageRegisterEngine(storageMockEngine()), STORAGE_OK);
    EXPECT_EQ(storageRegisterEngine(storageMockEngine()), STORAGE_ERR_REJECTED);
}

TEST_F(StorageMockTest, RefusesToOpenWithoutSerializer) {
    storageConfig missing_serialize = cfg;
    missing_serialize.serializer.serialize = nullptr;
    EXPECT_EQ(engine->open(&missing_serialize), STORAGE_ERR_REJECTED);

    storageConfig missing_deserialize = cfg;
    missing_deserialize.serializer.deserialize = nullptr;
    EXPECT_EQ(engine->open(&missing_deserialize), STORAGE_ERR_REJECTED);

    storageConfig missing_free = cfg;
    missing_free.serializer.free_serialized = nullptr;
    EXPECT_EQ(engine->open(&missing_free), STORAGE_ERR_REJECTED);
}

TEST_F(StorageMockTest, RejectsAnUnknownOption) {
    storageOption opts[] = {{"no-such-option", "1"}};
    cfg.options = opts;
    cfg.num_options = 1;
    EXPECT_EQ(engine->open(&cfg), STORAGE_ERR_REJECTED);
}

TEST_F(StorageMockTest, RejectsABadDbIdAtSubmit) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");
    EXPECT_EQ(engine->put_async(cfg.num_databases, key, sdslen(key), entry, nullptr), STORAGE_ERR_REJECTED);
    EXPECT_EQ(engine->get_async(cfg.num_databases, key, sdslen(key), nullptr), STORAGE_ERR_REJECTED);
    EXPECT_EQ(engine->del_async(cfg.num_databases, key, sdslen(key), nullptr), STORAGE_ERR_REJECTED);
    storageCompletion comp = {};
    EXPECT_EQ(engine->poll_completions(&comp, 1), 0);
    sdsfree(key);
    decrRefCount(entry);
}

TEST_F(StorageMockTest, PutGetDelRoundTrip) {
    openEngine();
    sds key = sdsnew("k1");
    dbEntry *entry = makeEntry(key, "hello");
    size_t stored = 0;

    ASSERT_EQ(putAndWait(0, key, entry, &stored), STORAGE_OK);
    EXPECT_EQ(stored, serializedLen("hello"));

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), "hello"), 0);
    /* A fetched value is keyless */
    EXPECT_EQ(objectGetKey(out), nullptr);
    decrRefCount(out);

    /* The get consumed the record. */
    EXPECT_EQ(readStats()["total_num_items"], 0u);
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_NOT_FOUND);

    ASSERT_EQ(putAndWait(0, key, entry, &stored), STORAGE_OK);
    ASSERT_EQ(delAndWait(0, key), STORAGE_OK);
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_NOT_FOUND);
    /* A delete of a missing record is still OK. */
    EXPECT_EQ(delAndWait(0, key), STORAGE_OK);

    sdsfree(key);
    decrRefCount(entry);
}

/* A keyspace entry carries its key inside the object, and for a short string the
 * value is embedded in the same allocation. Both make the value accessors take
 * branches a keyless object does not. */
TEST_F(StorageMockTest, EmbeddedKeyEntryRoundTrips) {
    openEngine();
    sds key = sdsnew("embedded");
    dbEntry *entry = makeEntry(key, "value");

    ASSERT_NE(objectGetKey(entry), nullptr);
    EXPECT_EQ(sdscmp(objectGetKey(entry), key), 0);
    ASSERT_EQ(entry->hasembval, 1);

    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), "value"), 0);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(entry);
}

/* An entry with an expire shifts the offset of every field that follows it. */
TEST_F(StorageMockTest, EntryWithAnExpireRoundTrips) {
    openEngine();
    sds key = sdsnew("volatile");
    dbEntry *entry = makeEntry(key, "value", 1893456000000LL);

    ASSERT_EQ(objectGetExpire(entry), 1893456000000LL);
    ASSERT_NE(objectGetKey(entry), nullptr);
    ASSERT_EQ(entry->hasexpire, 1);

    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), "value"), 0);
    /* The expire is not part of the record. The keyspace holds it. */
    EXPECT_EQ(objectGetExpire(out), EXPIRY_NONE);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(entry);
}

/* A value too large to embed keeps its value in a separate allocation, so the
 * entry takes the val_ptr branch rather than the embedded one. */
TEST_F(StorageMockTest, UnembeddedValueEntryRoundTrips) {
    openEngine();
    sds key = sdsnew("big");
    std::string big(200, 'x');
    dbEntry *entry = makeEntry(key, big.c_str());
    ASSERT_EQ(entry->hasembval, 0);

    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), big.c_str()), 0);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(entry);
}

/* An integer value is OBJ_ENCODING_INT, not an sds. It must round-trip through
 * the real serializer as its numeric value. */
TEST_F(StorageMockTest, IntEncodedValueRoundTrips) {
    openEngine();
    sds key = sdsnew("counter");
    dbEntry *entry = makeIntEntry(key, 1234567);
    ASSERT_EQ(objectGetEncoding(entry), OBJ_ENCODING_INT);

    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    long long v = 0;
    ASSERT_EQ(getLongLongFromObject(out, &v), C_OK);
    EXPECT_EQ(v, 1234567);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(entry);
}

/* The same key in two databases is two records. */
TEST_F(StorageMockTest, KeysAreScopedPerDatabase) {
    openEngine();
    sds key = sdsnew("same");
    dbEntry *e0 = makeEntry(key, "in-db-0");
    dbEntry *e2 = makeEntry(key, "in-db-2");

    ASSERT_EQ(putAndWait(0, key, e0, nullptr), STORAGE_OK);
    ASSERT_EQ(putAndWait(2, key, e2, nullptr), STORAGE_OK);

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(2, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), "in-db-2"), 0);
    decrRefCount(out);

    ASSERT_EQ(delAndWait(2, key), STORAGE_OK);
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(e0);
    decrRefCount(e2);
}

TEST_F(StorageMockTest, RejectsOutOfRangeDatabase) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");
    EXPECT_EQ(putAndWait(cfg.num_databases, key, entry, nullptr), STORAGE_ERR_REJECTED);
    sdsfree(key);
    decrRefCount(entry);
}

TEST_F(StorageMockTest, OverwriteReplacesRatherThanAccumulates) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *first = makeEntry(key, "aaaa");
    dbEntry *second = makeEntry(key, "bb");

    ASSERT_EQ(putAndWait(0, key, first, nullptr), STORAGE_OK);
    ASSERT_EQ(putAndWait(0, key, second, nullptr), STORAGE_OK);

    StatMap st = readStats();
    EXPECT_EQ(st["total_num_items"], 1u);
    EXPECT_EQ(st["allocated_db_size_bytes"], serializedLen("bb"));

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), "bb"), 0);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(first);
    decrRefCount(second);
}

TEST_F(StorageMockTest, ReportsFullWhenOverCapacity) {
    /* Two serialized five-byte values must not both fit. */
    cfg.capacity_bytes = serializedLen("12345") + 1;
    openEngine();
    sds k1 = sdsnew("k1");
    sds k2 = sdsnew("k2");
    dbEntry *e1 = makeEntry(k1, "12345");
    dbEntry *e2 = makeEntry(k2, "12345");

    ASSERT_EQ(putAndWait(0, k1, e1, nullptr), STORAGE_OK);
    EXPECT_EQ(putAndWait(0, k2, e2, nullptr), STORAGE_ERR_FULL);

    /* The rejected write left nothing behind. */
    StatMap st = readStats();
    EXPECT_EQ(st["total_num_items"], 1u);
    EXPECT_EQ(st["allocated_db_size_bytes"], serializedLen("12345"));

    sdsfree(k1);
    sdsfree(k2);
    decrRefCount(e1);
    decrRefCount(e2);
}

/* An async request is accepted but not executed at submit. Polling executes
 * the queued work and delivers its completion. */
TEST_F(StorageMockTest, AsyncPutIsNotExecutedAtSubmit) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");
    storageRequestContext token = {};

    ASSERT_EQ(engine->put_async(0, key, sdslen(key), entry, &token), STORAGE_OK);
    EXPECT_EQ(readStats()["total_num_items"], 0u);

    /* One poll both executes the queued put and delivers its completion. */
    storageCompletion comps[4] = {};
    ASSERT_EQ(engine->poll_completions(comps, 4), 1);
    EXPECT_EQ(comps[0].request, &token);
    EXPECT_EQ(comps[0].op_type, STORAGE_OP_PUT);
    EXPECT_EQ(comps[0].status, STORAGE_OK);
    EXPECT_EQ(comps[0].stored_bytes, serializedLen("v"));

    EXPECT_EQ(readStats()["total_num_items"], 1u);

    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    decrRefCount(out);

    sdsfree(key);
    decrRefCount(entry);
}

TEST_F(StorageMockTest, AsyncGetDeliversTheValueOnTheCompletion) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "payload");
    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);

    storageRequestContext token = {};
    ASSERT_EQ(engine->get_async(0, key, sdslen(key), &token), STORAGE_OK);

    ASSERT_EQ(storageMockRunIo(2), 1);
    storageCompletion comps[2] = {};
    ASSERT_EQ(engine->poll_completions(comps, 2), 1);
    EXPECT_EQ(comps[0].op_type, STORAGE_OP_GET);
    EXPECT_EQ(comps[0].status, STORAGE_OK);
    ASSERT_NE(comps[0].value, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal((robj *)comps[0].value), "payload"), 0);
    decrRefCount((robj *)comps[0].value);

    sdsfree(key);
    decrRefCount(entry);
}

TEST_F(StorageMockTest, AsyncMissReportsNotFoundAndNoValue) {
    openEngine();
    sds key = sdsnew("absent");
    storageRequestContext token = {};
    ASSERT_EQ(engine->get_async(0, key, sdslen(key), &token), STORAGE_OK);

    ASSERT_EQ(storageMockRunIo(1), 1);
    storageCompletion comps[1] = {};
    ASSERT_EQ(engine->poll_completions(comps, 1), 1);
    EXPECT_EQ(comps[0].status, STORAGE_NOT_FOUND);
    EXPECT_EQ(comps[0].value, nullptr);

    sdsfree(key);
}

TEST_F(StorageMockTest, CompletionsArriveInSubmissionOrder) {
    openEngine();
    sds k1 = sdsnew("k1");
    sds k2 = sdsnew("k2");
    dbEntry *e1 = makeEntry(k1, "v");
    dbEntry *e2 = makeEntry(k2, "v");
    storageRequestContext t1 = {}, t2 = {};

    ASSERT_EQ(engine->put_async(0, k1, sdslen(k1), e1, &t1), STORAGE_OK);
    ASSERT_EQ(engine->put_async(0, k2, sdslen(k2), e2, &t2), STORAGE_OK);

    /* One IO tick executes both queued requests in submission order. */
    ASSERT_EQ(storageMockRunIo(8), 2);
    storageCompletion comps[8] = {};
    ASSERT_EQ(engine->poll_completions(comps, 8), 2);
    EXPECT_EQ(comps[0].request, &t1);
    EXPECT_EQ(comps[1].request, &t2);

    sdsfree(k1);
    sdsfree(k2);
    decrRefCount(e1);
    decrRefCount(e2);
}

/* A full request queue must return WOULDBLOCK so the caller can back off and
 * retry. Running the IO thread and draining the completions makes room. */
TEST_F(StorageMockTest, ReportsWouldBlockWhenTheQueueIsFull) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");

    storageRequestContext token = {};
    int accepted = 0;
    for (int i = 0; i < 1000; i++) {
        if (engine->get_async(0, key, sdslen(key), &token) != STORAGE_OK) break;
        accepted++;
    }
    ASSERT_GT(accepted, 0);
    EXPECT_EQ(engine->get_async(0, key, sdslen(key), &token), STORAGE_WOULDBLOCK);

    /* Execute the queued requests, then drain the completions. Both steps are
     * needed to free the request ring. */
    ASSERT_GT(storageMockRunIo(1000), 0);
    storageCompletion comps[256] = {};
    int drained = engine->poll_completions(comps, 256);
    ASSERT_GT(drained, 0);
    for (int i = 0; i < drained; i++)
        if (comps[i].value) decrRefCount((robj *)comps[i].value);
    EXPECT_EQ(engine->put_async(0, key, sdslen(key), entry, &token), STORAGE_OK);

    /* The put borrows the entry until its completion is reported, so wait for
     * that before dropping the reference. */
    storageCompletion put_comp = {};
    ASSERT_EQ(waitForCompletedRequest(&put_comp), 1);
    EXPECT_EQ(put_comp.status, STORAGE_OK);

    sdsfree(key);
    decrRefCount(entry);
}

TEST_F(StorageMockTest, PollingAnIdleEngineReturnsNothing) {
    openEngine();
    storageCompletion comps[4] = {};
    EXPECT_EQ(engine->poll_completions(comps, 4), 0);
}

/* The key is only lent for the submit call, so the storage engine has to copy it.
 * Overwriting the caller's buffer afterwards must not move the record. */
TEST_F(StorageMockTest, TheKeyIsOnlyLentForTheCall) {
    openEngine();
    sds key = sdsnew("k1");
    dbEntry *entry = makeEntry(key, "hello");

    ASSERT_EQ(engine->put_async(0, key, sdslen(key), entry, nullptr), STORAGE_OK);
    memset(key, 'X', sdslen(key));
    ASSERT_EQ(storageMockRunIo(1), 1);
    storageCompletion comp = {};
    ASSERT_EQ(engine->poll_completions(&comp, 1), 1);
    ASSERT_EQ(comp.status, STORAGE_OK);

    sds original = sdsnew("k1");
    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, original, &out), STORAGE_OK);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(out), "hello"), 0);
    decrRefCount(out);

    sdsfree(original);
    sdsfree(key);
    decrRefCount(entry);
}

/* A close after everything was polled leaves no record behind on reopen. */
TEST_F(StorageMockTest, ClosingAfterPollingKeepsNothing) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");

    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);
    ASSERT_EQ(putAndWait(0, key, entry, nullptr), STORAGE_OK);
    ASSERT_EQ(engine->close(), STORAGE_OK);

    openEngine();
    StatMap st = readStats();
    EXPECT_EQ(st["total_num_items"], 0u);
    EXPECT_EQ(st["allocated_db_size_bytes"], 0u);

    robj *out = nullptr;
    EXPECT_EQ(getAndWait(0, key, &out), STORAGE_NOT_FOUND);

    sdsfree(key);
    decrRefCount(entry);
}

/* Close is refused while a request is unpolled and the storage engine stays
 * open. Once the request is polled, close goes through. */
TEST_F(StorageMockTest, CloseIsRefusedWhileARequestIsUnpolled) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");

    ASSERT_EQ(engine->put_async(0, key, sdslen(key), entry, nullptr), STORAGE_OK);
    EXPECT_EQ(engine->close(), STORAGE_WOULDBLOCK);

    storageCompletion comp = {};
    ASSERT_EQ(waitForCompletedRequest(&comp), 1);
    EXPECT_EQ(comp.status, STORAGE_OK);
    EXPECT_EQ(engine->close(), STORAGE_OK);

    sdsfree(key);
    decrRefCount(entry);
}

/* An IO tick executes only up to its budget. The rest stay queued for a later
 * tick. */
TEST_F(StorageMockTest, IoTickExecutesOnlyUpToItsBudget) {
    openEngine();
    sds k1 = sdsnew("k1");
    sds k2 = sdsnew("k2");
    sds k3 = sdsnew("k3");
    dbEntry *e1 = makeEntry(k1, "v");
    dbEntry *e2 = makeEntry(k2, "v");
    dbEntry *e3 = makeEntry(k3, "v");
    storageRequestContext t1 = {}, t2 = {}, t3 = {};

    ASSERT_EQ(engine->put_async(0, k1, sdslen(k1), e1, &t1), STORAGE_OK);
    ASSERT_EQ(engine->put_async(0, k2, sdslen(k2), e2, &t2), STORAGE_OK);
    ASSERT_EQ(engine->put_async(0, k3, sdslen(k3), e3, &t3), STORAGE_OK);

    /* A tick with a budget of two executes two. The third stays queued. */
    ASSERT_EQ(storageMockRunIo(2), 2);

    /* A second tick executes the remainder. */
    ASSERT_EQ(storageMockRunIo(8), 1);

    /* All three completions drain in submission order. */
    storageCompletion comps[8] = {};
    ASSERT_EQ(engine->poll_completions(comps, 8), 3);
    EXPECT_EQ(comps[0].request, &t1);
    EXPECT_EQ(comps[1].request, &t2);
    EXPECT_EQ(comps[2].request, &t3);

    EXPECT_EQ(readStats()["total_num_items"], 3u);

    sdsfree(k1);
    sdsfree(k2);
    sdsfree(k3);
    decrRefCount(e1);
    decrRefCount(e2);
    decrRefCount(e3);
}

/* While paused, a request is accepted but does not run. It runs and completes
 * once resumed. */
TEST_F(StorageMockTest, NothingRunsWhilePaused) {
    openEngine();
    sds key = sdsnew("k");
    dbEntry *entry = makeEntry(key, "v");

    engine->pause_processing(true);
    ASSERT_EQ(engine->put_async(0, key, sdslen(key), entry, nullptr), STORAGE_OK);
    EXPECT_EQ(storageMockRunIo(8), 0);
    storageCompletion comp = {};
    EXPECT_EQ(engine->poll_completions(&comp, 1), 0);
    EXPECT_EQ(readStats()["total_num_items"], 0u);

    engine->pause_processing(false);
    ASSERT_EQ(waitForCompletedRequest(&comp), 1);
    EXPECT_EQ(comp.status, STORAGE_OK);
    robj *out = nullptr;
    ASSERT_EQ(getAndWait(0, key, &out), STORAGE_OK);
    EXPECT_STREQ((const char *)objectGetVal(out), "v");

    decrRefCount(out);
    sdsfree(key);
    decrRefCount(entry);
}

/* A paused storage engine returns the same codes at submit as a running one. */
TEST_F(StorageMockTest, SubmitReturnsTheUsualCodesWhilePaused) {
    openEngine();
    engine->pause_processing(true);
    sds key = sdsnew("k");
    EXPECT_EQ(engine->get_async(cfg.num_databases, key, sdslen(key), nullptr), STORAGE_ERR_REJECTED);

    int accepted = 0;
    for (int i = 0; i < 1000; i++) {
        if (engine->get_async(0, key, sdslen(key), nullptr) != STORAGE_OK) break;
        accepted++;
    }
    ASSERT_GT(accepted, 0);
    EXPECT_EQ(engine->get_async(0, key, sdslen(key), nullptr), STORAGE_WOULDBLOCK);

    engine->pause_processing(false);
    sdsfree(key);
}

/* A completion produced before the pause is still handed out. */
TEST_F(StorageMockTest, ACompletionFromBeforeThePauseCanBePolled) {
    openEngine();
    sds key = sdsnew("k");
    ASSERT_EQ(engine->get_async(0, key, sdslen(key), nullptr), STORAGE_OK);
    ASSERT_EQ(storageMockRunIo(1), 1);

    engine->pause_processing(true);
    storageCompletion comp = {};
    EXPECT_EQ(engine->poll_completions(&comp, 1), 1);
    EXPECT_EQ(comp.status, STORAGE_NOT_FOUND);

    engine->pause_processing(false);
    sdsfree(key);
}

/* ---------------------------------------------------------------------------
 * Engine serialization
 *
 * Values round-trip through the DUMP wire format. These check more than plain
 * strings survive it. */

class ExtStorageSerializerTest : public ::testing::Test {
  protected:
    MockValkey mock;
    RealValkey real;

    void SetUp() override {
        memset(&server, 0, sizeof(valkeyServer));
        server.hz = CONFIG_DEFAULT_HZ;
        /* rdbReportError logs through serverLog, which reads server.logfile. A
         * NULL here crashes when a malformed payload is rejected. */
        server.logfile = zstrdup("");
        /* createDumpPayload and verifyDumpPayload both use the CRC64 table, so
         * it has to be initialized or a valid payload fails its own checksum. */
        crc64_init();
        /* Compression off. These tests check the round trip, not compactness. */
        server.rdb_compression = 0;
    }

    void TearDown() override {
        zfree(server.logfile);
        server.logfile = NULL;
    }

    /* A keyspace entry */
    dbEntry *makeEntry(const char *key, const char *val, long long expire = EXPIRY_NONE) {
        sds k = sdsnew(key);
        robj *o = createStringObject(val, strlen(val));
        dbEntry *e = objectSetKeyAndExpire(o, k, expire);
        sdsfree(k);
        return e;
    }
};

TEST_F(ExtStorageSerializerTest, StringValueSurvivesTheRoundTrip) {
    const storageSerializer *s = extStorageSerializer();
    dbEntry *entry = makeEntry("mykey", "some value");

    char *bytes = nullptr;
    int len = s->serialize("mykey", 5, entry, NULL, &bytes);
    ASSERT_GT(len, 0);
    ASSERT_NE(bytes, nullptr);

    robj *back = (robj *)s->deserialize("mykey", 5, bytes, len);
    ASSERT_NE(back, nullptr);
    EXPECT_EQ((int)back->type, OBJ_STRING);
    EXPECT_EQ(strcmp((const char *)objectGetVal(back), "some value"), 0);
    /* The record holds the value only, so what comes back has no key. */
    EXPECT_EQ(objectGetKey(back), nullptr);

    s->free_serialized(bytes);
    decrRefCount(entry);
    decrRefCount(back);
}

/* The key is the address of the record, not part of it. The same value under two
 * different keys serializes to identical bytes, and either key deserializes
 * either record. */
TEST_F(ExtStorageSerializerTest, TheKeyIsNotPartOfTheRecord) {
    const storageSerializer *s = extStorageSerializer();
    dbEntry *e1 = makeEntry("short", "same value");
    dbEntry *e2 = makeEntry("a-much-longer-key", "same value");

    char *a = nullptr;
    char *b = nullptr;
    int alen = s->serialize("short", 5, e1, NULL, &a);
    int blen = s->serialize("a-much-longer-key", 17, e2, NULL, &b);
    ASSERT_GT(alen, 0);
    ASSERT_EQ(alen, blen);
    EXPECT_EQ(memcmp(a, b, (size_t)alen), 0);

    robj *back = (robj *)s->deserialize("unrelated", 9, a, alen);
    ASSERT_NE(back, nullptr);
    EXPECT_EQ(strcmp((const char *)objectGetVal(back), "same value"), 0);

    s->free_serialized(a);
    s->free_serialized(b);
    decrRefCount(e1);
    decrRefCount(e2);
    decrRefCount(back);
}

TEST_F(ExtStorageSerializerTest, AnExpireIsNotPartOfTheRecord) {
    const storageSerializer *s = extStorageSerializer();
    dbEntry *with = makeEntry("k", "value", 1893456000000LL);
    dbEntry *without = makeEntry("k", "value");

    char *a = nullptr;
    char *b = nullptr;
    int alen = s->serialize("k", 1, with, NULL, &a);
    int blen = s->serialize("k", 1, without, NULL, &b);
    ASSERT_GT(alen, 0);
    ASSERT_EQ(alen, blen);
    EXPECT_EQ(memcmp(a, b, (size_t)alen), 0);

    s->free_serialized(a);
    s->free_serialized(b);
    decrRefCount(with);
    decrRefCount(without);
}

TEST_F(ExtStorageSerializerTest, RejectsAMalformedBuffer) {
    const storageSerializer *s = extStorageSerializer();
    EXPECT_EQ(s->deserialize("k", 1, "not a dump payload", 18), nullptr);
    EXPECT_EQ(s->deserialize("k", 1, "", -1), nullptr);

    // A real payload with its trailing version and CRC chopped off must be
    // rejected, not loaded. This is the case that matters: the bytes parse as a
    // valid type but fail verification.
    dbEntry *entry = makeEntry("k", "some value");
    char *bytes = nullptr;
    int len = s->serialize("k", 1, entry, NULL, &bytes);
    ASSERT_GT(len, 10);
    EXPECT_EQ(s->deserialize("k", 1, bytes, len - 4), nullptr);
    s->free_serialized(bytes);
    decrRefCount(entry);
}

/* ---------------------------------------------------------------------------
 * Module data type context
 * ---------------------------------------------------------------------------*/

static std::string observed_key;
static int observed_dbid = 0;
static int observed_saves = 0;

/* The module API entry points are defined in module.c but not declared in a
 * header, since a module reaches them through the function pointer table. */
extern "C" {
const ValkeyModuleString *VM_GetKeyNameFromIO(ValkeyModuleIO *io);
int VM_GetDbIdFromIO(ValkeyModuleIO *io);
void VM_SaveUnsigned(ValkeyModuleIO *io, uint64_t value);
}

static void recordIoContextOnSave(ValkeyModuleIO *io, void *value) {
    UNUSED(value);
    const ValkeyModuleString *k = VM_GetKeyNameFromIO(io);
    observed_key = k ? std::string((const char *)objectGetVal((robj *)k), sdslen((sds)objectGetVal((robj *)k)))
                     : std::string("<null>");
    observed_dbid = VM_GetDbIdFromIO(io);
    observed_saves++;
    /* A payload is required, else the record has no module content. */
    VM_SaveUnsigned(io, 1);
}

static void freeNothingOnRelease(void *value) {
    UNUSED(value);
}

TEST_F(ExtStorageSerializerTest, AModuleTypeSeesTheKeyAndNoDbId) {
    const storageSerializer *s = extStorageSerializer();

    moduleType mt = {};
    mt.id = 1;
    mt.rdb_save = recordIoContextOnSave;
    mt.free = freeNothingOnRelease;
    strcpy(mt.name, "testtype1");

    moduleValue *mv = (moduleValue *)zmalloc(sizeof(*mv));
    mv->type = &mt;
    mv->value = nullptr;

    robj *o = createObject(OBJ_MODULE, mv);
    sds key = sdsnew("mykey");
    dbEntry *entry = objectSetKeyAndExpire(o, key, EXPIRY_NONE);

    observed_key.clear();
    observed_dbid = 0;
    observed_saves = 0;

    char *bytes = nullptr;
    int len = s->serialize(key, sdslen(key), entry, NULL, &bytes);
    ASSERT_GT(len, 0);
    ASSERT_EQ(observed_saves, 1);
    EXPECT_EQ(observed_key, "mykey");
    EXPECT_EQ(observed_dbid, -1);

    s->free_serialized(bytes);
    sdsfree(key);
    decrRefCount(entry);
}

/* ---------------------------------------------------------------------------
 * Object header storage state
 * ---------------------------------------------------------------------------*/

#define NUM_TEST_OBJECTS 12

static int createOneOfEachObject(robj **objs) {
    int n = 0;
    objs[n++] = createRawStringObject("hello", 5);
    objs[n++] = createStringObject("hello", 5);
    objs[n++] = createStringObjectFromLongLong(OBJ_SHARED_INTEGERS + 1);
    objs[n++] = createQuicklistObject(0, 0);
    objs[n++] = createListListpackObject();
    objs[n++] = createSetObject();
    objs[n++] = createIntsetObject();
    objs[n++] = createSetListpackObject();
    objs[n++] = createHashObject();
    objs[n++] = createZsetObject();
    objs[n++] = createZsetListpackObject();
    objs[n++] = createStreamObject();
    assert(n == NUM_TEST_OBJECTS);
    return n;
}

/* Adds one element to a collection, since the keyspace holds no empty ones. */
static void addOneElement(robj *o) {
    sds one = sdsnew("1");
    robj *ele = createStringObject("1", 1);
    int out_flags = 0;
    switch (o->type) {
    case OBJ_LIST: listTypePush(o, ele, LIST_TAIL); break;
    case OBJ_SET: setTypeAdd(o, one); break;
    case OBJ_HASH: hashTypeSet(o, one, one, EXPIRY_NONE, HASH_SET_COPY, NULL); break;
    case OBJ_ZSET: zsetAdd(o, 1, one, ZADD_IN_NONE, &out_flags, NULL); break;
    }
    decrRefCount(ele);
    sdsfree(one);
}

TEST(StorageStateTest, NewObjectsStartInMemory) {
    robj *objs[NUM_TEST_OBJECTS];
    int n = createOneOfEachObject(objs);
    for (int i = 0; i < n; i++) {
        EXPECT_EQ(getStorageState(objs[i]), STORAGE_STATE_ONLY_MEMORY) << "type " << objs[i]->type << " encoding "
                                                                       << strEncoding(objs[i]->encoding);
        decrRefCount(objs[i]);
    }

    robj stack;
    initStaticStringObject(stack, NULL);
    EXPECT_EQ(getStorageState(&stack), STORAGE_STATE_ONLY_MEMORY);
}

TEST(StorageStateTest, SetStorageState) {
    robj *objs[NUM_TEST_OBJECTS];
    int n = createOneOfEachObject(objs);
    for (int i = 0; i < n; i++) {
        for (int state = 0; state < STORAGE_STATE_NUM_STATES; state++) {
            setStorageState(objs[i], (storageState)state);
            EXPECT_EQ(getStorageState(objs[i]), (storageState)state)
                << "type " << objs[i]->type << " encoding " << strEncoding(objs[i]->encoding);
        }
        setStorageState(objs[i], STORAGE_STATE_ONLY_MEMORY);
        decrRefCount(objs[i]);
    }
}

/* ---------------------------------------------------------------------------
 * Spill candidate selection
 * ---------------------------------------------------------------------------*/

class SpillSelectTest : public ::testing::Test {
  protected:
    static void SetUpTestSuite() {
        static bool pool_allocated = false;
        if (!pool_allocated) evictionPoolAlloc();
        pool_allocated = true;
    }

    void SetUp() override {
        memset(&server, 0, sizeof(valkeyServer));
        server.el = aeCreateEventLoop(1024); /* Never run, so its timers don't fire. */
        server.dbnum = 1;
        server.maxmemory_samples = 5;
        server.maxmemory_policy = MAXMEMORY_ALLKEYS_LRU;
        server.ext_storage_spill_policy = MAXMEMORY_ALLKEYS_LRU;
        server.db = (serverDb **)zcalloc(sizeof(serverDb *));
        server.db[0] = (serverDb *)zcalloc(sizeof(serverDb));
        server.db[0]->keys = kvstoreCreate(&kvstoreKeysHashtableType, 0, 0);
        server.db[0]->expires = kvstoreCreate(&kvstoreExpiresHashtableType, 0, 0);
    }

    void TearDown() override {
        /* With the keys gone, one more selection empties the shared pool. */
        drainPool();
        kvstoreRelease(server.db[0]->expires);
        kvstoreRelease(server.db[0]->keys);
        zfree(server.db[0]);
        zfree(server.db);
        aeDeleteEventLoop(server.el);
        server.el = NULL;
    }

    void drainPool(void) {
        for (int i = 0; i < server.dbnum; i++) {
            kvstoreEmpty(server.db[i]->expires, NULL);
            kvstoreEmpty(server.db[i]->keys, NULL);
        }
        int dbid;
        usePolicy(MAXMEMORY_ALLKEYS_LRU);
        extStorageSpillSelectCandidate(&dbid);
    }

    /* Sets maxmemory-policy and a spill policy that agrees with it. */
    void usePolicy(int policy) {
        server.maxmemory_policy = policy;
        server.ext_storage_spill_policy = (policy & MAXMEMORY_FLAG_LFU) ? MAXMEMORY_ALLKEYS_LFU : MAXMEMORY_ALLKEYS_LRU;
        lrulfu_updateClockAndPolicy(mstime(), (policy & MAXMEMORY_FLAG_LFU) != 0);
    }

    /* Deleting keys notifies modules, touches watched keys and propagates a DEL. */
    void startKeyDeletes(void) {
        static bool server_initialized = false;
        if (!server_initialized) {
            monotonicInit();
            if (shared.ok == NULL) createSharedObjects();
            moduleInitModulesSystem();
            server_initialized = true;
        }
        server.replicas = listCreate();
        server.db[0]->watched_keys = dictCreate(&keylistDictType);
    }

    void endKeyDeletes(void) {
        dictRelease(server.db[0]->watched_keys);
        server.db[0]->watched_keys = NULL;
        listRelease(server.replicas);
        server.replicas = NULL;
    }

    /* Runs performEvictions() one byte over maxmemory and returns its result. */
    int runEvictions(void) {
        startKeyDeletes();
        server.maxmemory = zmalloc_used_memory() - 1;
        int result = performEvictions();
        server.maxmemory = 0;
        endKeyDeletes();
        return result;
    }

    /* Evicts one key and leaves the rest of its sample in the pool. */
    void evictOneKey(void) {
        EXPECT_EQ(runEvictions(), EVICT_OK);
    }

    bool keyExists(const char *key) {
        sds k = sdsnew(key);
        void *entry;
        bool found = kvstoreHashtableFind(server.db[0]->keys, 0, k, &entry);
        sdsfree(k);
        return found;
    }

    /* Whether spill selection would pick 'entry', the only candidate there. */
    bool isSelected(robj *entry) {
        int dbid;
        return extStorageSpillSelectCandidate(&dbid) == entry;
    }

    /* Adds a key to 'db' in 'slot', with a TTL unless expire is -1, and returns its entry. */
    robj *addKeyTo(serverDb *db, int slot, const char *key, robj *val, long long expire) {
        sds k = sdsnew(key);
        robj *entry = objectSetKeyAndExpire(val, k, expire);
        sdsfree(k);
        initObjectLRUOrLFU(entry);
        kvstoreHashtableAdd(db->keys, slot, entry);
        if (expire != -1) kvstoreHashtableAdd(db->expires, slot, entry);
        return entry;
    }

    robj *addKeyWithExpire(const char *key, robj *val, long long expire) {
        return addKeyTo(server.db[0], 0, key, val, expire);
    }

    robj *addKey(const char *key, robj *val) {
        return addKeyWithExpire(key, val, -1);
    }

    robj *rawValue(void) {
        /* Too big to embed. */
        char val[200];
        memset(val, 'v', sizeof(val));
        return createStringObject(val, sizeof(val));
    }

    robj *addRawKeyWithExpire(const char *key, long long expire) {
        robj *entry = addKeyWithExpire(key, rawValue(), expire);
        EXPECT_EQ(entry->encoding, OBJ_ENCODING_RAW);
        EXPECT_FALSE(entry->hasembval);
        return entry;
    }

    robj *addRawKey(const char *key) {
        return addRawKeyWithExpire(key, -1);
    }
};

/* Only embedded and INT strings have no separate value to free. */
TEST_F(SpillSelectTest, EveryTypeIsACandidateExceptEmbeddedAndIntStrings) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    robj *objs[NUM_TEST_OBJECTS];
    int n = createOneOfEachObject(objs);
    for (int i = 0; i < n; i++) {
        int type = objs[i]->type;
        int encoding = objs[i]->encoding;
        bool expected = encoding != OBJ_ENCODING_EMBSTR && encoding != OBJ_ENCODING_INT;
        addOneElement(objs[i]);
        robj *entry = addKey("key", objs[i]);

        int dbid = -1;
        EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), expected ? entry : nullptr)
            << "type " << type << " encoding " << strEncoding(encoding);
        kvstoreEmpty(server.db[0]->keys, NULL);
    }
}

TEST_F(SpillSelectTest, PicksTheLeastRecentlyUsedKeyUnderAllkeysLru) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    objectSetLRUOrLFU(addRawKey("recent"), -1, 10);
    robj *oldest = addRawKey("oldest");
    objectSetLRUOrLFU(oldest, -1, 1000);
    objectSetLRUOrLFU(addRawKey("middle"), -1, 100);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), oldest);
    EXPECT_EQ(dbid, 0);
}

TEST_F(SpillSelectTest, PicksTheLeastFrequentlyUsedKeyUnderAllkeysLfu) {
    usePolicy(MAXMEMORY_ALLKEYS_LFU);
    objectSetLRUOrLFU(addRawKey("hot"), 200, -1);
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, 1, -1);
    objectSetLRUOrLFU(addRawKey("warm"), 50, -1);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);
}

/* Under a maxmemory-policy that ranks by neither LRU nor LFU, the lru field
 * follows ext-storage-spill-policy, so spilling ranks by LFU. */
TEST_F(SpillSelectTest, PicksTheLeastFrequentlyUsedKeyUnderNoevictionWithAnLfuSpillPolicy) {
    server.maxmemory_policy = MAXMEMORY_NO_EVICTION;
    server.ext_storage_spill_policy = MAXMEMORY_ALLKEYS_LFU;
    server.ext_storage_enabled = 1;
    updateCachedTime(0);
    ASSERT_TRUE(lrulfu_isUsingLFU());

    objectSetLRUOrLFU(addRawKey("hot"), 200, -1);
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, 1, -1);
    objectSetLRUOrLFU(addRawKey("warm"), 50, -1);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);
    server.ext_storage_enabled = 0;
}

/* Colder keys that can't be spilled are passed over. */
TEST_F(SpillSelectTest, SkipsKeysThatCannotBeSpilled) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    robj *embedded = addKey("embedded", createStringObject("short", 5));
    ASSERT_TRUE(embedded->hasembval);
    objectSetLRUOrLFU(embedded, -1, 5000);

    robj *int_encoded = addKey("int", createStringObjectFromLongLong(OBJ_SHARED_INTEGERS + 1));
    ASSERT_EQ(int_encoded->encoding, OBJ_ENCODING_INT);
    objectSetLRUOrLFU(int_encoded, -1, 4000);

    robj *in_flight = addRawKey("in_flight");
    setStorageState(in_flight, STORAGE_STATE_COPYING_TO_FLASH);
    objectSetLRUOrLFU(in_flight, -1, 3000);

    robj *referenced = addRawKey("referenced");
    incrRefCount(referenced);
    objectSetLRUOrLFU(referenced, -1, 2000);

    robj *candidate = addRawKey("candidate");
    objectSetLRUOrLFU(candidate, -1, 10);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), candidate);
    decrRefCount(referenced);
}

/* Module keys aren't spillable yet (#81). */
TEST_F(SpillSelectTest, SkipsModuleKeys) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    static moduleType mt = {};
    mt.free = freeNothingOnRelease;
    moduleValue *mv = (moduleValue *)zmalloc(sizeof(*mv));
    mv->type = &mt;
    mv->value = nullptr;
    robj *module_key = addKey("module", createObject(OBJ_MODULE, mv));
    ASSERT_FALSE(module_key->hasembval);
    objectSetLRUOrLFU(module_key, -1, 5000);

    robj *candidate = addRawKey("candidate");
    objectSetLRUOrLFU(candidate, -1, 10);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), candidate);
}

TEST_F(SpillSelectTest, SpillsUnexpiredTtlKeysOnAStandalonePrimary) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    server.cmd_time_snapshot = mstime();
    objectSetLRUOrLFU(addRawKeyWithExpire("expired", server.cmd_time_snapshot - 1000), -1, 5000);
    robj *live = addRawKeyWithExpire("live", server.cmd_time_snapshot + 3600 * 1000);
    objectSetLRUOrLFU(live, -1, 4000);
    robj *no_ttl = addRawKey("no_ttl");
    objectSetLRUOrLFU(no_ttl, -1, 10);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), live);

    char primary[] = "primary";
    server.primary_host = primary;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), no_ttl);
    server.primary_host = NULL;
}

/* Field expiry reads and changes the hash's value, so it has to stay in DRAM. */
TEST_F(SpillSelectTest, SkipsHashesWithFieldExpirations) {
    robj *hash = createHashObject();
    hashTypeSet(hash, sdsnew("field"), sdsnew("value"), EXPIRY_NONE, HASH_SET_TAKE_FIELD | HASH_SET_TAKE_VALUE, NULL);
    robj *entry = addKey("hash", hash);
    EXPECT_TRUE(isSelected(entry));
    hashTypeSet(entry, sdsnew("ttl"), sdsnew("value"), mstime() + 100000, HASH_SET_TAKE_FIELD | HASH_SET_TAKE_VALUE,
                NULL);
    EXPECT_FALSE(isSelected(entry));
}

/* Non-candidates must not crowd the candidate out of the pool. */
TEST_F(SpillSelectTest, KeysThatCannotBeSpilledDoNotFillThePool) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    char name[32];
    for (int i = 0; i < 20; i++) {
        snprintf(name, sizeof(name), "embedded:%d", i);
        objectSetLRUOrLFU(addKey(name, createStringObject("short", 5)), -1, 1000 + i);
    }
    robj *candidate = addRawKey("candidate");
    objectSetLRUOrLFU(candidate, -1, 10);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), candidate);
}

/* Deleted keys left in the pool must not hide a live one. */
TEST_F(SpillSelectTest, DeletedPooledKeysDoNotHideACandidate) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    char name[32];
    for (int i = 0; i < 20; i++) {
        snprintf(name, sizeof(name), "cold:%d", i);
        objectSetLRUOrLFU(addRawKey(name), -1, 1000 + i);
    }
    int dbid = -1;
    ASSERT_NE(extStorageSpillSelectCandidate(&dbid), nullptr);

    /* Leave the pool holding only deleted keys. */
    for (int i = 0; i < 20; i++) {
        snprintf(name, sizeof(name), "cold:%d", i);
        sds key = sdsnew(name);
        kvstoreHashtableDelete(server.db[0]->keys, 0, key);
        sdsfree(key);
    }
    robj *candidate = addRawKey("candidate");
    objectSetLRUOrLFU(candidate, -1, 10);

    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), candidate);
}

/* A pooled key that has since been overwritten with a short value is skipped. */
TEST_F(SpillSelectTest, SkipsPooledKeysOverwrittenWithEmbeddedValues) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, -1, 3000);
    objectSetLRUOrLFU(addRawKey("overwritten"), -1, 2000);
    robj *candidate = addRawKey("candidate");
    objectSetLRUOrLFU(candidate, -1, 10);

    int dbid = -1;
    ASSERT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);
    setStorageState(coldest, STORAGE_STATE_COPYING_TO_FLASH); /* submitted */

    /* As dbSetValue() does for a short value: a new embedded object under the
     * same name, keeping the old LRU. */
    sds key = sdsnew("overwritten");
    kvstoreHashtableDelete(server.db[0]->keys, 0, key);
    sdsfree(key);
    robj *embedded = addKey("overwritten", createStringObject("short", 5));
    ASSERT_TRUE(embedded->hasembval);
    objectSetLRUOrLFU(embedded, -1, 2000);

    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), candidate);
}

TEST_F(SpillSelectTest, ReturnsNullWhenNoKeyCanBeSpilled) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    addKey("embedded", createStringObject("short", 5));
    setStorageState(addRawKey("on_flash"), STORAGE_STATE_ONLY_FLASH);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), nullptr);
}

/* One sample of one key lands on a key already on flash about 3 times in 10.
 * Selection samples again on a miss, so every call finds a spillable key. */
TEST_F(SpillSelectTest, ResamplesWhenASampleMissesEverySpillableKey) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 1;
    char name[32];
    for (int i = 0; i < 7; i++) {
        snprintf(name, sizeof(name), "spillable:%d", i);
        addRawKey(name);
    }
    for (int i = 0; i < 3; i++) {
        snprintf(name, sizeof(name), "on_flash:%d", i);
        setStorageState(addRawKey(name), STORAGE_STATE_ONLY_FLASH);
    }

    int dbid = -1;
    for (int i = 0; i < 20; i++) {
        robj *entry = extStorageSpillSelectCandidate(&dbid);
        ASSERT_NE(entry, nullptr) << "call " << i;
        EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    }
}

/* Spill ranks every key by LRU or LFU whatever the maxmemory-policy: keys
 * without a TTL are picked under volatile-*, and volatile-ttl doesn't rank by
 * TTL. */
TEST_F(SpillSelectTest, PicksTheColdestKeyUnderEveryPolicy) {
    server.maxmemory_samples = 64; /* sample every key in one pass */
    int policies[] = {MAXMEMORY_ALLKEYS_LRU, MAXMEMORY_ALLKEYS_LFU, MAXMEMORY_VOLATILE_LRU,
                      MAXMEMORY_VOLATILE_LFU, MAXMEMORY_VOLATILE_TTL, MAXMEMORY_VOLATILE_RANDOM,
                      MAXMEMORY_ALLKEYS_RANDOM, MAXMEMORY_NO_EVICTION};
    for (int i = 0; i < 8; i++) {
        usePolicy(policies[i]);
        bool lfu = policies[i] & MAXMEMORY_FLAG_LFU;
        robj *coldest = addRawKey("coldest");
        robj *warm = addRawKeyWithExpire("warm", mstime() + 3600 * 1000);
        robj *expires_soonest = addRawKeyWithExpire("expires_soonest", mstime() + 1000);
        objectSetLRUOrLFU(coldest, lfu ? 1 : -1, lfu ? -1 : 5000);
        objectSetLRUOrLFU(warm, lfu ? 50 : -1, lfu ? -1 : 100);
        objectSetLRUOrLFU(expires_soonest, lfu ? 200 : -1, lfu ? -1 : 10);

        int dbid = -1;
        EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), coldest) << "policy " << policies[i];

        drainPool();
    }
}

/* Under volatile-ttl eviction leaves entries scored by expiry in the pool.
 * Those outrank every idleness score, so spill must not pick from them, also
 * after maxmemory-policy has been changed away from volatile-ttl. */
TEST_F(SpillSelectTest, IgnoresTtlScoresEvictionLeftInThePool) {
    server.maxmemory_samples = 64; /* sample every key in one pass */
    int policies[] = {MAXMEMORY_VOLATILE_TTL, MAXMEMORY_ALLKEYS_LRU, MAXMEMORY_NO_EVICTION};
    for (int i = 0; i < 3; i++) {
        usePolicy(MAXMEMORY_VOLATILE_TTL);
        long long now = mstime();
        robj *coldest = addRawKey("coldest");
        objectSetLRUOrLFU(coldest, -1, 5000);
        objectSetLRUOrLFU(addRawKeyWithExpire("expires_soon", now + 1000), -1, 10);
        objectSetLRUOrLFU(addRawKeyWithExpire("expires_later", now + 2000), -1, 10);

        /* Evicts expires_soon and leaves expires_later in the pool. */
        evictOneKey();
        ASSERT_FALSE(keyExists("expires_soon"));

        usePolicy(policies[i]);
        int dbid = -1;
        EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), coldest) << "policy " << policies[i];
        drainPool();
    }
}

/* A key that loses its TTL after eviction pooled it is no longer evictable
 * under a volatile policy, so eviction must skip it and pick another key. */
TEST_F(SpillSelectTest, EvictionSkipsPooledKeysThatLostTheirTtl) {
    usePolicy(MAXMEMORY_VOLATILE_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    long long expire = mstime() + 3600 * 1000;
    objectSetLRUOrLFU(addRawKeyWithExpire("coldest", expire), -1, 5000);
    robj *persisted = addRawKeyWithExpire("persisted", expire);
    objectSetLRUOrLFU(persisted, -1, 4000);
    objectSetLRUOrLFU(addRawKeyWithExpire("recent", expire), -1, 10);

    /* Evicts coldest and leaves persisted and recent in the pool. */
    evictOneKey();
    ASSERT_FALSE(keyExists("coldest"));

    /* As PERSIST does. */
    void *popped;
    ASSERT_TRUE(kvstoreHashtablePop(server.db[0]->expires, 0, objectGetKey(persisted), &popped));
    ASSERT_EQ(objectSetExpire(persisted, -1), persisted);

    evictOneKey();
    EXPECT_TRUE(keyExists("persisted"));
    EXPECT_FALSE(keyExists("recent"));
}

TEST_F(SpillSelectTest, ReportsTheDbOfTheChosenKey) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    server.dbnum = 3;
    server.db = (serverDb **)zrealloc(server.db, sizeof(serverDb *) * 3);
    for (int i = 1; i < 3; i++) {
        server.db[i] = (serverDb *)zcalloc(sizeof(serverDb));
        server.db[i]->id = i;
        server.db[i]->keys = kvstoreCreate(&kvstoreKeysHashtableType, 0, 0);
        server.db[i]->expires = kvstoreCreate(&kvstoreExpiresHashtableType, 0, 0);
    }
    objectSetLRUOrLFU(addKeyTo(server.db[0], 0, "recent", rawValue(), -1), -1, 100);
    objectSetLRUOrLFU(addKeyTo(server.db[1], 0, "warm", rawValue(), -1), -1, 200);
    robj *coldest = addKeyTo(server.db[2], 0, "coldest", rawValue(), -1);
    objectSetLRUOrLFU(coldest, -1, 5000);

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);
    EXPECT_EQ(dbid, 2);

    drainPool();
    for (int i = 1; i < 3; i++) {
        kvstoreRelease(server.db[i]->expires);
        kvstoreRelease(server.db[i]->keys);
        zfree(server.db[i]);
    }
    server.dbnum = 1;
}

/* Key names longer than the pool's cached buffer get their own copy, which the
 * pool must free when it pops the entry. */
TEST_F(SpillSelectTest, FreesPoolCopiesOfLongKeyNames) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    char long_name[300];
    memset(long_name, 'k', sizeof(long_name) - 1);
    long_name[sizeof(long_name) - 1] = '\0';
    robj *long_key = addRawKey(long_name);
    objectSetLRUOrLFU(long_key, -1, 100);
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, -1, 5000);

    size_t used = zmalloc_used_memory();
    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);

    /* With neither key spillable, the next selection pops the long name
     * without pooling it again. */
    setStorageState(coldest, STORAGE_STATE_COPYING_TO_FLASH);
    setStorageState(long_key, STORAGE_STATE_COPYING_TO_FLASH);
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), nullptr);
    EXPECT_EQ(zmalloc_used_memory(), used);
}

/* Keys sampled by an earlier selection stay in the pool, so a later selection
 * still finds them when its own sample misses them. */
TEST_F(SpillSelectTest, KeepsCandidatesFromEarlierSelections) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, -1, 5000);
    robj *second = addRawKey("second");
    objectSetLRUOrLFU(second, -1, 4000);

    int dbid = -1;
    ASSERT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);
    setStorageState(coldest, STORAGE_STATE_COPYING_TO_FLASH); /* submitted */

    /* One sample out of a thousand recent keys is unlikely to hit second. */
    char name[32];
    for (int i = 0; i < 1000; i++) {
        snprintf(name, sizeof(name), "recent:%d", i);
        addRawKey(name);
    }
    server.maxmemory_samples = 1;

    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), second);
}

/* Eviction and spill both score by idle time under allkeys-lru. Only the scale
 * decides whether the pool is cleared, so the keys eviction left in the pool
 * must stay there for spill to pick. */
TEST_F(SpillSelectTest, KeepsEvictionCandidatesScoredOnTheSameScale) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    objectSetLRUOrLFU(addRawKey("coldest"), -1, 5000);
    robj *second = addRawKey("second");
    objectSetLRUOrLFU(second, -1, 4000);
    objectSetLRUOrLFU(addRawKey("warm"), -1, 10);

    /* Evicts coldest and leaves second and warm in the pool. */
    evictOneKey();
    ASSERT_FALSE(keyExists("coldest"));

    /* One sample out of a thousand recent keys is unlikely to hit second. */
    char name[32];
    for (int i = 0; i < 1000; i++) {
        snprintf(name, sizeof(name), "recent:%d", i);
        addRawKey(name);
    }
    server.maxmemory_samples = 1;

    int dbid = -1;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), second);
}

/* LRU scores are idle times and LFU scores are at most 255, so entries scored
 * under LRU would outrank every key once the policy switches to LFU. */
TEST_F(SpillSelectTest, IgnoresLruScoresAfterSwitchingToLfu) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 64; /* sample every key in one pass */
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, -1, 5000);
    robj *frequent = addRawKey("frequent");
    objectSetLRUOrLFU(frequent, -1, 4000);

    int dbid = -1;
    ASSERT_EQ(extStorageSpillSelectCandidate(&dbid), coldest);
    setStorageState(coldest, STORAGE_STATE_COPYING_TO_FLASH); /* submitted */

    usePolicy(MAXMEMORY_ALLKEYS_LFU);
    objectSetLRUOrLFU(frequent, 200, -1);
    robj *rare = addRawKey("rare");
    objectSetLRUOrLFU(rare, 1, -1);

    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), rare);
}

/* In cluster mode keys live in per-slot tables. With one key per slot and a
 * sample size of two, every selection samples two different slots, and the
 * pool must look each key up in the slot it came from. */
TEST_F(SpillSelectTest, PicksKeysAcrossSlots) {
    usePolicy(MAXMEMORY_ALLKEYS_LRU);
    server.maxmemory_samples = 2;
    kvstoreRelease(server.db[0]->expires);
    kvstoreRelease(server.db[0]->keys);
    server.db[0]->keys = kvstoreCreate(&kvstoreKeysHashtableType, 14, KVSTORE_ALLOCATE_HASHTABLES_ON_DEMAND);
    server.db[0]->expires = kvstoreCreate(&kvstoreExpiresHashtableType, 14, KVSTORE_ALLOCATE_HASHTABLES_ON_DEMAND);

    /* Ten times the sample size, so sampling moves on to a second slot. */
    char name[32];
    for (int i = 0; i < 20; i++) {
        snprintf(name, sizeof(name), "key:%d", i);
        objectSetLRUOrLFU(addKeyTo(server.db[0], 100 + i * 800, name, rawValue(), -1), -1, 100 + i);
    }

    for (int i = 0; i < 10; i++) {
        int dbid = -1;
        EXPECT_NE(extStorageSpillSelectCandidate(&dbid), nullptr) << "selection " << i;
    }
}

/* ---------------------------------------------------------------------------
 * Spill submission
 * ---------------------------------------------------------------------------*/

class SpillSubmitTest : public SpillSelectTest {
  protected:
    void SetUp() override {
        SpillSelectTest::SetUp();
        storageUnregisterEngine();
        server.hz = CONFIG_DEFAULT_HZ;
        server.logfile = zstrdup("");
        crc64_init();
        server.ext_storage_enabled = 1;
        server.ext_storage_engine = zstrdup("mock");
        server.ext_storage_path = zstrdup("");
        extStorageInit();
    }

    void TearDown() override {
        finishSpills();
        extStorageDeinit();
        zfree(server.ext_storage_engine);
        zfree(server.ext_storage_path);
        zfree(server.logfile);
        SpillSelectTest::TearDown();
    }

    /* Runs every queued request and processes its completion. Returns how
     * many ran. */
    int finishSpills() {
        int n = storageMockRunIo(1000);
        extStorageBeforeSleep();
        return n;
    }

    /* Reads one ext_storage or storage_engine INFO field. The stats outlive
     * each test, so callers compare before and after. */
    unsigned long long infoField(const char *name) {
        sds info = extStorageEngineInfoString(extStorageInfoString(sdsempty()));
        sds field = sdscatfmt(sdsempty(), "%s:", name);
        const char *at = strstr(info, field);
        EXPECT_NE(at, nullptr) << name;
        unsigned long long v = at ? strtoull(at + sdslen(field), NULL, 10) : 0;
        sdsfree(field);
        sdsfree(info);
        return v;
    }
};

TEST_F(SpillSubmitTest, SubmitsTheValue) {
    robj *entry = addRawKey("key");

    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_FLASH);

    /* The engine writes the borrowed value and hands back our request. */
    ASSERT_EQ(storageMockRunIo(1), 1);
    storageCompletion comp = {};
    ASSERT_EQ(storageMockEngine()->poll_completions(&comp, 1), 1);
    EXPECT_EQ(comp.op_type, STORAGE_OP_PUT);
    EXPECT_EQ(comp.status, STORAGE_OK);
    EXPECT_NE(comp.request, nullptr);
    zfree(comp.request);
    decrRefCount(entry); /* The reference spillComplete() would release. */
}

/* Each type and encoding takes its own path through the serializer, which
 * fails the put if it can't serialize the value. */
TEST_F(SpillSubmitTest, SubmitsEveryTypeOfValue) {
    robj *objs[NUM_TEST_OBJECTS];
    int n = createOneOfEachObject(objs);
    for (int i = 0; i < n; i++) {
        int type = objs[i]->type;
        int encoding = objs[i]->encoding;
        if (encoding == OBJ_ENCODING_EMBSTR || encoding == OBJ_ENCODING_INT) {
            decrRefCount(objs[i]); /* not spill candidates */
            continue;
        }
        addOneElement(objs[i]);
        char name[32];
        snprintf(name, sizeof(name), "key:%d", i);
        robj *entry = addKey(name, objs[i]);

        ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK) << "type " << type << " encoding " << strEncoding(encoding);
        ASSERT_EQ(storageMockRunIo(1), 1);
        storageCompletion comp = {};
        ASSERT_EQ(storageMockEngine()->poll_completions(&comp, 1), 1);
        EXPECT_EQ(comp.status, STORAGE_OK) << "type " << type << " encoding " << strEncoding(encoding);
        zfree(comp.request);
        decrRefCount(entry); /* The reference spillComplete() would release. */
    }
}

TEST_F(SpillSubmitTest, WouldBlockChangesNothing) {
    /* Fill the engine's queue. */
    int queued = 0;
    for (; queued < 1000; queued++) {
        char key[32];
        snprintf(key, sizeof(key), "queued%d", queued);
        if (extStorageSpillItem(0, addRawKey(key)) != STORAGE_OK) break;
    }
    ASSERT_LT(queued, 1000) << "the engine's queue never filled";

    robj *entry = addRawKey("key");

    EXPECT_EQ(extStorageSpillItem(0, entry), STORAGE_WOULDBLOCK);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(objectGetRefcount(entry), 1);
}

TEST_F(SpillSubmitTest, ARejectedItemChangesNothing) {
    robj *entry = addRawKey("key");
    unsigned long long refused = infoField("ext_storage_total_num_spills_refused");

    /* The engine rejects a database it wasn't opened with. */
    EXPECT_EQ(extStorageSpillItem(server.dbnum, entry), STORAGE_ERR_REJECTED);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(objectGetRefcount(entry), 1);
    EXPECT_EQ(infoField("ext_storage_total_num_spills_refused"), refused + 1);
}

/* ---------------------------------------------------------------------------
 * Spill sizing
 * ---------------------------------------------------------------------------*/

class SpillSizingTest : public ::testing::Test {
  protected:
    /* Buffer for a string-ref hash field. The hash doesn't own it. */
    static constexpr char string_ref_buf[] = "a value owned outside the hash";

    MockValkey mock;
    RealValkey real;

    void SetUp() override {
        memset(&server, 0, sizeof(valkeyServer));
        server.hz = CONFIG_DEFAULT_HZ;
        server.logfile = zstrdup("");
        crc64_init();
        /* Default limits, so listpacks and intsets keep their encoding. */
        server.list_max_listpack_size = -2;
        server.set_max_intset_entries = 512;
        server.set_max_listpack_entries = 128;
        server.set_max_listpack_value = 64;
        server.zset_max_listpack_entries = 128;
        server.zset_max_listpack_value = 64;
        server.hash_max_listpack_entries = 128;
        server.hash_max_listpack_value = 64;
    }

    void TearDown() override {
        zfree(server.logfile);
        server.logfile = NULL;
    }

    /* Serializes 'o' like the storage engine does, sizing it if ram_bytes isn't
     * NULL. Returns the bytes. */
    sds serialize(robj *o, size_t *ram_bytes) {
        sds key = sdsnew("k");
        robj key_obj;
        initStaticStringObject(key_obj, key);
        rio payload;
        if (ram_bytes)
            createDumpPayloadSized(&payload, o, &key_obj, -1, ram_bytes);
        else
            createDumpPayload(&payload, o, &key_obj, -1);
        sdsfree(key);
        return payload.io.buffer.ptr;
    }

    /* Returns the size serializing 'o' measures. */
    size_t measure(robj *o) {
        size_t ram_bytes = 0;
        sdsfree(serialize(o, &ram_bytes));
        return ram_bytes;
    }

    /* Frees 'o' and returns the bytes freed, not counting 'o' itself. */
    size_t freeValue(robj *o) {
        size_t object_bytes = zmalloc_size(o);
        size_t used = zmalloc_used_memory();
        decrRefCount(o);
        return used - zmalloc_used_memory() - object_bytes;
    }

    /* A hashtable hash with 'ttl_fields' extra fields expiring 'ttl_step' ms
     * apart. */
    robj *createHashtableHash(int ttl_fields, long long ttl_step) {
        robj *hash = createHashObject();
        addOneElement(hash);
        hashTypeConvert(hash, OBJ_ENCODING_HASHTABLE);
        for (int i = 0; i < ttl_fields; i++) {
            sds field = sdscatprintf(sdsempty(), "field:%d", i);
            hashTypeSet(hash, field, field, 4000000000000LL + i * ttl_step, HASH_SET_COPY, NULL);
            sdsfree(field);
        }
        return hash;
    }

    /* Fills 'objs' with one non-empty value per type and encoding. Returns the
     * count. */
    int createValues(robj **objs) {
        int n = createOneOfEachObject(objs);
        for (int i = 0; i < n; i++) addOneElement(objs[i]);

        objs[n++] = createHashtableHash(0, 0);
        objs[n++] = createHashtableHash(1, 0);
        objs[n++] = createHashtableHash(2, 0);
        objs[n++] = createHashtableHash(100, 0);
        objs[n++] = createHashtableHash(100, 60000);

        /* A stream with an entry, a consumer group, a consumer and a pending entry. */
        robj *stream_obj = createStreamObject();
        stream *s = (stream *)objectGetVal(stream_obj);
        robj *fields[2] = {createStringObject("field", 5), createStringObject("value", 5)};
        streamID id;
        EXPECT_EQ(streamAppendItem(s, fields, 1, &id, NULL, 0), C_OK);
        decrRefCount(fields[0]);
        decrRefCount(fields[1]);
        streamCG *cg = streamCreateCG(s, (char *)"group", 5, &id, 0);
        sds consumer_name = sdsnew("consumer");
        streamConsumer *consumer = streamCreateConsumer(cg, consumer_name, NULL, 0, SCC_NO_NOTIFY | SCC_NO_DIRTIFY);
        sdsfree(consumer_name);
        unsigned char pel_key[sizeof(streamID)];
        streamEncodeID(pel_key, &id);
        streamNACK *nack = streamCreateNACK(consumer);
        raxInsert(cg->pel, pel_key, sizeof(pel_key), nack, NULL);
        raxInsert(consumer->pel, pel_key, sizeof(pel_key), nack, NULL);
        objs[n++] = stream_obj;

        /* A path hash with a listpack payload and a hashtable payload. */
        robj *path_hash_obj = createPathHashObject();
        pathHashObject *path_hash = (pathHashObject *)objectGetVal(path_hash_obj);
        const char *paths[] = {"listpack", "hashtable"};
        for (int p = 0; p < 2; p++) {
            robj *payload = createHashObject();
            addOneElement(payload);
            if (p == 1) hashTypeConvert(payload, OBJ_ENCODING_HASHTABLE);
            raxInsert(path_hash->index, (unsigned char *)paths[p], strlen(paths[p]), payload, NULL);
            path_hash->num_fields++;
        }
        objs[n++] = path_hash_obj;

        /* Hash values too big to embed, with and without TTLs. */
        objs[n++] = createHashWithBigValues(EXPIRY_NONE);
        objs[n++] = createHashWithBigValues(4000000000000LL);

        /* A listpack hash with a field TTL. */
        robj *listpack_ttl = createHashObject();
        addOneElement(listpack_ttl);
        hashTypeSet(listpack_ttl, sdsnew("ttl"), sdsnew("value"), 4000000000000LL,
                    HASH_SET_TAKE_FIELD | HASH_SET_TAKE_VALUE, NULL);
        EXPECT_EQ(listpack_ttl->encoding, OBJ_ENCODING_LISTPACK);
        objs[n++] = listpack_ttl;

        /* A hash field with a string-ref value. */
        robj *string_ref = createHashtableHash(0, 0);
        sds one = sdsnew("1");
        EXPECT_EQ(hashTypeUpdateAsStringRef(string_ref, one, string_ref_buf, sizeof(string_ref_buf) - 1), C_OK);
        sdsfree(one);
        objs[n++] = string_ref;

        /* A set in the middle of a rehash. */
        robj *rehashing = createSetObject();
        hashtable *ht = (hashtable *)objectGetVal(rehashing);
        for (int i = 0; i < 100000 && !hashtableIsRehashing(ht); i++) {
            sds ele = sdscatprintf(sdsempty(), "element:%d", i);
            setTypeAdd(rehashing, ele);
            sdsfree(ele);
        }
        EXPECT_TRUE(hashtableIsRehashing(ht));
        objs[n++] = rehashing;

        /* A list with compressed nodes, and one holding a defrag bookmark. */
        objs[n++] = createListOf1KValues(200, 1);
        robj *bookmarked = createListOf1KValues(40, 0);
        quicklist *ql = (quicklist *)objectGetVal(bookmarked);
        EXPECT_TRUE(quicklistBookmarkCreate(&ql, "_AD", ql->head->next));
        objectSetVal(bookmarked, ql);
        objs[n++] = bookmarked;

        /* A stream after XGROUP DESTROY of its only group, which leaves an empty
         * group tree. */
        robj *no_groups_obj = createStreamObject();
        stream *no_groups = (stream *)objectGetVal(no_groups_obj);
        robj *item[2] = {createStringObject("field", 5), createStringObject("value", 5)};
        EXPECT_EQ(streamAppendItem(no_groups, item, 1, &id, NULL, 0), C_OK);
        decrRefCount(item[0]);
        decrRefCount(item[1]);
        streamCG *destroyed = streamCreateCG(no_groups, (char *)"group", 5, &id, 0);
        raxRemove(no_groups->cgroups, (unsigned char *)"group", 5, NULL);
        streamFreeCG(destroyed);
        objs[n++] = no_groups_obj;
        return n;
    }

    /* A hashtable hash with values too big to embed. Fields expire from
     * 'expiry' on, unless it is EXPIRY_NONE. */
    robj *createHashWithBigValues(long long expiry) {
        robj *hash = createHashObject();
        std::string big(200, 'v');
        for (int i = 0; i < 50; i++) {
            long long field_expiry = expiry == EXPIRY_NONE ? EXPIRY_NONE : expiry + i * 60000;
            hashTypeSet(hash, sdscatprintf(sdsempty(), "field:%d", i), sdsnewlen(big.data(), big.size()), field_expiry,
                        HASH_SET_TAKE_FIELD | HASH_SET_TAKE_VALUE, NULL);
        }
        EXPECT_EQ(hash->encoding, OBJ_ENCODING_HASHTABLE);
        return hash;
    }

    /* A list of 'count' 1 KB values. 'compress' is the compress depth; 0 turns
     * compression off. */
    robj *createListOf1KValues(int count, int compress) {
        std::string val(1024, 'v');
        robj *list = createQuicklistObject(-2, compress);
        for (int i = 0; i < count; i++) {
            robj *ele = createStringObject(val.data(), val.size());
            listTypePush(list, ele, LIST_TAIL);
            decrRefCount(ele);
        }
        quicklist *ql = (quicklist *)objectGetVal(list);
        int compressed = 0;
        for (quicklistNode *node = ql->head; node; node = node->next) compressed += quicklistNodeIsCompressed(node);
        EXPECT_GT(ql->len, 1u);
        EXPECT_EQ(compressed > 0, compress > 0);
        return list;
    }
};

#define MAX_TEST_VALUES (NUM_TEST_OBJECTS + 16)

/* The measured size matches the bytes freed, for every type and encoding.
 * Embedded and INT strings measure 0. Btree sorted sets are checked below. */
TEST_F(SpillSizingTest, SerializingMeasuresWhatFreeingFrees) {
    robj *objs[MAX_TEST_VALUES];
    int n = createValues(objs);
    for (int i = 0; i < n; i++) {
        int type = objs[i]->type, encoding = objs[i]->encoding;
        size_t measured = measure(objs[i]);
        size_t freed = freeValue(objs[i]);
        if (encoding == OBJ_ENCODING_BTREE) continue;
        EXPECT_EQ(measured, freed) << "value " << i << " type " << type << " encoding " << strEncoding(encoding);
    }
}

/* Serializing with a counter produces the same bytes. */
TEST_F(SpillSizingTest, SizingLeavesTheBytesUnchanged) {
    robj *objs[MAX_TEST_VALUES];
    int n = createValues(objs);
    for (int i = 0; i < n; i++) {
        size_t ram_bytes = 0;
        sds plain = serialize(objs[i], NULL);
        sds sized = serialize(objs[i], &ram_bytes);
        ASSERT_GT(sdslen(plain), 0u);
        ASSERT_EQ(sdslen(plain), sdslen(sized)) << "value " << i;
        EXPECT_EQ(memcmp(plain, sized, sdslen(plain)), 0) << "value " << i;
        sdsfree(plain);
        sdsfree(sized);
        decrRefCount(objs[i]);
    }
}

/* MEMORY USAGE's 5-element sample can be far off when element sizes vary.
 * Serializing counts every element. */
TEST_F(SpillSizingTest, CountsEveryElementOfACollection) {
    /* The first nodes hold small elements, the rest one large element each. */
    static char small[100], large[100 * 1024];
    memset(small, 's', sizeof(small));
    memset(large, 'l', sizeof(large));
    robj *list = createQuicklistObject(-2, 0);
    for (int i = 0; i < 420; i++) {
        robj *ele = i < 400 ? createStringObject(small, sizeof(small)) : createStringObject(large, sizeof(large));
        listTypePush(list, ele, LIST_TAIL);
        decrRefCount(ele);
    }

    size_t sampled = objectComputeSize(NULL, list, 5, 0) - zmalloc_size(list);
    size_t measured = measure(list);
    size_t freed = freeValue(list);
    EXPECT_EQ(measured, freed);
    EXPECT_LT(sampled, freed / 2);
}

/* A btree sorted set's index nodes are estimated, as MEMORY USAGE does. */
TEST_F(SpillSizingTest, EstimatesTheIndexOfABtreeSortedSet) {
    robj *zset = createZsetObject();
    for (int i = 0; i < 1000; i++) {
        sds member = sdscatprintf(sdsempty(), "member:%d", i);
        int out_flags = 0;
        zsetAdd(zset, i, member, ZADD_IN_NONE, &out_flags, NULL);
        sdsfree(member);
    }
    ASSERT_EQ(zset->encoding, OBJ_ENCODING_BTREE);
    size_t measured = measure(zset);
    size_t freed = freeValue(zset);
    EXPECT_NEAR((double)measured, (double)freed, freed * 0.02);
}

/* ---------------------------------------------------------------------------
 * Spill accounting
 * ---------------------------------------------------------------------------*/

class SpillAccountTest : public SpillSubmitTest {
  protected:
    /* Submits a raw string of len bytes and returns how much memory spilling
     * it frees. */
    size_t submitValue(const char *name, size_t len) {
        char val[4096];
        memset(val, 'v', len);
        robj *entry = addKey(name, createStringObject(val, len));
        EXPECT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
        return sdsAllocSize((sds)objectGetVal(entry));
    }
};

/* A spill submitted after others complete counts as the mean. */
TEST_F(SpillAccountTest, ASpillAfterAFinishCountsAsTheMean) {
    size_t bytes = submitValue("first", 1000);
    ASSERT_EQ(finishSpills(), 1);

    submitValue("second", 1000);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_unsized"), 1u);
    EXPECT_EQ(infoField("ext_storage_spilling_sized_bytes"), 0u);
    EXPECT_EQ(infoField("ext_storage_spilling_bytes"), bytes);
}

/* The mean starts at the first size, then moves 1/16 toward each new one. */
TEST_F(SpillAccountTest, TheMeanMovesASixteenthTowardEachSize) {
    size_t first = submitValue("first", 1600);
    ASSERT_EQ(storageMockRunIo(1), 1);
    size_t mean = first;
    EXPECT_EQ(infoField("ext_storage_spilling_mean_bytes"), mean);

    size_t bigger = submitValue("bigger", 3200);
    ASSERT_EQ(storageMockRunIo(1), 1);
    mean += (bigger - mean) / 16;
    EXPECT_EQ(infoField("ext_storage_spilling_mean_bytes"), mean);

    size_t smaller = submitValue("smaller", 200);
    ASSERT_EQ(storageMockRunIo(1), 1);
    mean -= (mean - smaller) / 16;
    EXPECT_EQ(infoField("ext_storage_spilling_mean_bytes"), mean);
}

/* ---------------------------------------------------------------------------
 * Active defrag
 * ---------------------------------------------------------------------------*/

#ifdef HAVE_DEFRAG

extern "C" int defragLaterItem(robj *ob, unsigned long *cursor, monotime endtime, int dbid);

/* A big list deferred by defrag can be spilled before defrag gets back to it.
 * Defrag must then drop it without walking the value the engine is reading. */
TEST(DefragLaterTest, SkipsAValueThatIsNotOnlyInMemory) {
    robj *list = createQuicklistObject(0, 0);
    robj *ele = createStringObject("v", 1);
    for (int i = 0; i < 10; i++) listTypePush(list, ele, LIST_TAIL);
    decrRefCount(ele);

    for (int state = STORAGE_STATE_COPYING_TO_FLASH; state < STORAGE_STATE_NUM_STATES; state++) {
        setStorageState(list, (storageState)state);
        long long scanned = server.stat_active_defrag_scanned;
        unsigned long cursor = 0;

        EXPECT_EQ(defragLaterItem(list, &cursor, (monotime)-1, 0), 0) << "state " << state;
        EXPECT_EQ(server.stat_active_defrag_scanned, scanned) << "state " << state;
    }

    setStorageState(list, STORAGE_STATE_ONLY_MEMORY);
    decrRefCount(list);
}

#endif /* HAVE_DEFRAG */

/* ---------------------------------------------------------------------------
 * Spill completion
 * ---------------------------------------------------------------------------*/

TEST_F(SpillSubmitTest, ASpilledValueIsFreedAndOnlyTheKeyStays) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    EXPECT_EQ(objectGetRefcount(entry), 2); /* Held until the completion. */

    ASSERT_EQ(finishSpills(), 1);
    EXPECT_EQ(objectGetRefcount(entry), 1);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
    EXPECT_EQ(objectGetVal(entry), nullptr);
    EXPECT_STREQ(objectGetKey(entry), "key");
    EXPECT_FALSE(isSelected(entry));
}

/* One beforeSleep handles more finished spills than one poll returns. */
TEST_F(SpillSubmitTest, OneBeforeSleepHandlesEveryFinishedSpill) {
    std::vector<robj *> entries;
    for (int i = 0; i < 100; i++) {
        std::string key = "key" + std::to_string(i);
        entries.push_back(addRawKey(key.c_str()));
        ASSERT_EQ(extStorageSpillItem(0, entries.back()), STORAGE_OK);
    }

    ASSERT_EQ(finishSpills(), 100);

    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), 0u);
    for (robj *entry : entries) EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
}

/* The spill's reference keeps a key deleted while it is being spilled alive
 * until the completion. */
TEST_F(SpillSubmitTest, AKeyDeletedWhileSpillingIsFreedOnCompletion) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    ASSERT_TRUE(kvstoreHashtableDelete(server.db[0]->keys, 0, objectGetKey(entry)));
    EXPECT_EQ(objectGetRefcount(entry), 1);

    EXPECT_EQ(finishSpills(), 1);
}

/* A write the storage engine accepted must succeed. */
TEST_F(SpillSubmitTest, AFailedSpillCrashes) {
    extStorageDeinit();
    server.ext_storage_capacity = 1;
    extStorageInit();

    /* Submitted in the child only, so the parent has no failed write to drain. */
    robj *entry = addRawKey("key");
    EXPECT_DEATH(
        {
            extStorageSpillItem(0, entry);
            finishSpills();
        },
        "");
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
}

/* Each type's value is freed by its own free function. */
TEST_F(SpillSubmitTest, EverySpillableTypeCompletes) {
    server.maxmemory_samples = 64; /* sample every key in one pass */
    robj *objs[NUM_TEST_OBJECTS];
    int n = createOneOfEachObject(objs);
    robj *spilled[NUM_TEST_OBJECTS];
    int num_spilled = 0;
    for (int i = 0; i < n; i++) {
        addOneElement(objs[i]);

        char key[16];
        snprintf(key, sizeof(key), "key%d", i);
        robj *entry = addKey(key, objs[i]);
        /* Embedded and INT strings have no separate value to spill. */
        if (entry->hasembval || entry->encoding == OBJ_ENCODING_INT) continue;
        ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK) << "type " << entry->type;
        spilled[num_spilled++] = entry;
    }
    /* All but the embedded and INT strings. */
    ASSERT_EQ(num_spilled, n - 2);

    EXPECT_EQ(finishSpills(), num_spilled);
    for (int i = 0; i < num_spilled; i++) {
        EXPECT_EQ(getStorageState(spilled[i]), STORAGE_STATE_ONLY_FLASH)
            << "type " << spilled[i]->type << " encoding " << strEncoding(spilled[i]->encoding);
        EXPECT_EQ(objectGetVal(spilled[i]), nullptr);
    }
}

/* Deleting or overwriting a hash checks it for field expirations. */
TEST_F(SpillSubmitTest, ASpilledHashHasNoFieldExpirations) {
    robj *listpack = createHashObject();
    robj *hashtable = createHashObject();
    hashTypeConvert(hashtable, OBJ_ENCODING_HASHTABLE);
    robj *hashes[] = {addKey("listpack", listpack), addKey("hashtable", hashtable)};
    for (int i = 0; i < 2; i++) {
        sds field = sdsnew("field");
        hashTypeSet(hashes[i], field, field, EXPIRY_NONE, HASH_SET_COPY, NULL);
        sdsfree(field);
        ASSERT_EQ(extStorageSpillItem(0, hashes[i]), STORAGE_OK);
    }
    ASSERT_EQ(finishSpills(), 2);
    for (int i = 0; i < 2; i++) {
        ASSERT_EQ(objectGetVal(hashes[i]), nullptr);
        EXPECT_FALSE(hashTypeHasVolatileFields(hashes[i]));
    }
}

/* lazyfree-lazy-server-del is on by default, so large spilled values are
 * freed on the lazy free thread. */
TEST_F(SpillSubmitTest, ALargeSpilledValueIsFreedInTheBackground) {
    static bool bio_started = false;
    if (!bio_started) {
        bioInit();
        bio_started = true;
    }
    server.lazyfree_lazy_server_del = 1;

    /* One element per node, so freeing it takes more than LAZYFREE_THRESHOLD frees. */
    robj *list = createQuicklistObject(1, 0);
    robj *ele = createStringObject("v", 1);
    for (int i = 0; i < 100; i++) listTypePush(list, ele, LIST_TAIL);
    decrRefCount(ele);
    robj *entry = addKey("list", list);
    size_t freed = lazyfreeGetFreedObjectsCount();

    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    ASSERT_EQ(finishSpills(), 1);
    bioDrainWorker(BIO_LAZY_FREE);

    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
    EXPECT_EQ(objectGetVal(entry), nullptr);
    EXPECT_EQ(lazyfreeGetFreedObjectsCount(), freed + 1);
    server.lazyfree_lazy_server_del = 0;
}

/* Shutdown drains in-flight writes through the same completion path. */
TEST_F(SpillSubmitTest, ShutdownFinishesASpillInFlight) {
    robj *entry = addRawKey("key");
    unsigned long long spilling = infoField("ext_storage_num_items_spilling_to_storage");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    ASSERT_EQ(storageMockRunIo(1), 1);

    extStorageDeinit();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
    EXPECT_EQ(objectGetVal(entry), nullptr);

    extStorageInit();
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), spilling);
}

/* A write counts as spilling until it completes, then as spilled. Its bytes
 * match what the storage engine stored. */
TEST_F(SpillSubmitTest, ASpillIsCountedAsSpillingThenSpilled) {
    robj *entry = addRawKey("key");
    unsigned long long spilling = infoField("ext_storage_num_items_spilling_to_storage");
    unsigned long long spilled = infoField("ext_storage_total_num_items_spilled_to_storage");
    unsigned long long bytes = infoField("ext_storage_total_bytes_spilled_to_storage");
    unsigned long long stored = infoField("storage_engine_allocated_db_size_bytes");

    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), spilling + 1);
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage"), spilled);
    EXPECT_EQ(infoField("ext_storage_total_bytes_spilled_to_storage"), bytes);

    ASSERT_EQ(finishSpills(), 1);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), spilling);
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage"), spilled + 1);
    unsigned long long stored_delta = infoField("storage_engine_allocated_db_size_bytes") - stored;
    EXPECT_GT(stored_delta, 0u);
    EXPECT_EQ(infoField("ext_storage_total_bytes_spilled_to_storage"), bytes + stored_delta);
}

/* Counts from a previous open must not carry over. */
TEST_F(SpillSubmitTest, ReopeningTheStorageEngineResetsTheStats) {
    ASSERT_EQ(extStorageSpillItem(0, addRawKey("key")), STORAGE_OK);
    ASSERT_EQ(finishSpills(), 1);
    ASSERT_GT(infoField("ext_storage_total_num_items_spilled_to_storage"), 0u);

    extStorageDeinit();
    extStorageInit();
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), 0u);
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage"), 0u);
}

/* A client that blocked on a key being spilled must wake when it completes. */
TEST_F(SpillSubmitTest, ACompletedSpillUnblocksClientsOnTheKey) {
    MockValkey mock;
    EXPECT_CALL(mock, unblockClientsInUseOnKey(robjEqualsStr("key"))).Times(1);

    ASSERT_EQ(extStorageSpillItem(0, addRawKey("key")), STORAGE_OK);
    ASSERT_EQ(finishSpills(), 1);
}

/* Other DEBUG subcommands return 0 with no reply. Any EXT-STORAGE form returns
 * 1, a bad one with a syntax error. */
TEST_F(SpillSubmitTest, DebugDispatchClaimsOnlyExtStorage) {
    int handled = -1;
    const char *other[] = {"sleep", "0"};
    EXPECT_EQ(runDebug(2, other, &handled), "");
    EXPECT_EQ(handled, 0);

    const char *bare[] = {"ext-storage"};
    EXPECT_EQ(runDebug(1, bare, &handled), "");
    EXPECT_EQ(handled, 0);

    const char *unknown[] = {"EXT-STORAGE", "no-such", "1"};
    EXPECT_NE(runDebug(3, unknown, &handled).find("unknown subcommand"), std::string::npos);
    EXPECT_EQ(handled, 1);

    const char *upper[] = {"EXT-STORAGE", "PAUSE-FOREGROUND", "1"};
    EXPECT_EQ(runDebug(3, upper, &handled), "+OK\r\n");
    EXPECT_EQ(handled, 1);
    EXPECT_EQ(infoField("ext_storage_foreground_paused"), 1u);
    EXPECT_EQ(debugExtStorage("pause-foreground", "0"), "+OK\r\n");
}

/* Without pause_processing, PAUSE-BACKGROUND is refused. PAUSE-FOREGROUND
 * still works. */
TEST_F(SpillSubmitTest, PauseBackgroundIsRefusedWithoutStorageEngineSupport) {
    extStorageDeinit();
    static storageEngine no_pause;
    no_pause = *storageMockEngine();
    no_pause.name = "no-pause";
    no_pause.pause_processing = NULL;
    ASSERT_EQ(storageRegisterEngine(&no_pause), STORAGE_OK);
    zfree(server.ext_storage_engine);
    server.ext_storage_engine = zstrdup("no-pause");
    extStorageInit();

    EXPECT_NE(debugExtStorage("pause-background", "1").find("does not support pausing"), std::string::npos);
    EXPECT_EQ(infoField("ext_storage_background_paused"), 0u);
    robj *entry = addRawKey("key");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    EXPECT_EQ(finishSpills(), 1);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);

    EXPECT_EQ(debugExtStorage("pause-foreground", "1"), "+OK\r\n");
    EXPECT_EQ(infoField("ext_storage_foreground_paused"), 1u);
    EXPECT_EQ(debugExtStorage("pause-foreground", "0"), "+OK\r\n");
}

/* ---------------------------------------------------------------------------
 * Fetch completion
 * ---------------------------------------------------------------------------*/

class FetchCompletionTest : public SpillSelectTest {
  protected:
    const storageEngine *engine = storageMockEngine();

    void SetUp() override {
        SpillSelectTest::SetUp();
        storageUnregisterEngine();
        server.logfile = zstrdup("");
        crc64_init();
        server.ext_storage_enabled = 1;
        server.ext_storage_engine = zstrdup("mock");
        server.ext_storage_path = zstrdup("");
        extStorageInit();
    }

    void TearDown() override {
        extStorageDeinit();
        zfree(server.ext_storage_engine);
        zfree(server.ext_storage_path);
        zfree(server.logfile);
        SpillSelectTest::TearDown();
    }

    /* Spills the entry through the real write path, which frees its value. */
    void spill(robj *entry, int dbid = 0) {
        ASSERT_EQ(extStorageSpillItem(dbid, entry), STORAGE_OK);
        extStorageBeforeSleep();
        ASSERT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
    }

    /* Submits a fetch the way a blocked command does. */
    void startFetch(robj *entry, int dbid = 0) {
        submitFetchOrDefer(dbid, entry);
    }

    /* Queues spills until the storage engine refuses one, so the next request
     * gets STORAGE_WOULDBLOCK. Their completions are handled as usual. */
    void fillEngineQueue() {
        char name[32];
        storageStatus st;
        int i = 0;
        do {
            snprintf(name, sizeof(name), "filler:%d", i++);
            st = extStorageSpillItem(0, addRawKey(name));
        } while (st == STORAGE_OK);
        ASSERT_EQ(st, STORAGE_WOULDBLOCK);
    }

    /* Discards completions left unhandled in the parent of a death test, so
     * extStorageDeinit does not process them. */
    void discardCompletions() {
        storageCompletion comp;
        while (engine->poll_completions(&comp, 1) == 1) {
            if (comp.value) decrRefCount((robj *)comp.value);
            if (!comp.request) continue;               /* a filler delete */
            decrRefCount((robj *)comp.request->entry); /* the fetch's reference on the entry */
            zfree(comp.request);
        }
    }
};

TEST_F(FetchCompletionTest, AFetchedValueIsBackInMemory) {
    robj *entry = addRawKey("key");
    spill(entry);
    startFetch(entry);

    extStorageBeforeSleep();

    robj *expected = rawValue();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(sdscmp((sds)objectGetVal(entry), (sds)objectGetVal(expected)), 0);
    decrRefCount(expected);
}

/* Loading embeds a short string, so its bytes are copied out of the fetched shell. */
TEST_F(FetchCompletionTest, AShortStringComesBackAsACopy) {
    robj *entry = addKey("key", createRawStringObject("short", 5));
    ASSERT_EQ(entry->encoding, OBJ_ENCODING_RAW);
    ASSERT_FALSE(entry->hasembval);
    spill(entry);
    startFetch(entry);

    extStorageBeforeSleep();

    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(entry->encoding, OBJ_ENCODING_RAW);
    EXPECT_EQ(sdslen((sds)objectGetVal(entry)), 5u);
    EXPECT_EQ(memcmp(objectGetVal(entry), "short", 5), 0);
}

/* Loading encodes a digit string as an integer. */
TEST_F(FetchCompletionTest, ADigitStringComesBackAsAnInteger) {
    robj *entry = addKey("key", createRawStringObject("12345", 5));
    ASSERT_EQ(entry->encoding, OBJ_ENCODING_RAW);
    ASSERT_FALSE(entry->hasembval);
    spill(entry);
    startFetch(entry);

    extStorageBeforeSleep();

    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(entry->encoding, OBJ_ENCODING_INT);
    EXPECT_EQ((long)objectGetVal(entry), 12345);
}

/* Loading picks each value's encoding from the current config, so it may differ
 * from the spilled one. Each fetched entry must match what the serializer loads
 * from the same bytes: same type, same encoding, same DUMP payload. */
TEST_F(FetchCompletionTest, EverySpillableTypeComesBackAsLoaded) {
    const storageSerializer *serializer = extStorageSerializer();
    robj *objs[NUM_TEST_OBJECTS];
    int n = createOneOfEachObject(objs);
    robj *entries[NUM_TEST_OBJECTS];
    robj *loaded[NUM_TEST_OBJECTS];
    int num_spilled = 0;
    for (int i = 0; i < n; i++) {
        addOneElement(objs[i]);

        char key[16];
        snprintf(key, sizeof(key), "key%d", i);
        robj *entry = addKey(key, objs[i]);
        /* Embedded and INT strings have no separate value to spill. */
        if (entry->hasembval || entry->encoding == OBJ_ENCODING_INT) continue;

        char *bytes;
        int len = serializer->serialize(key, strlen(key), entry, NULL, &bytes);
        ASSERT_GT(len, 0);
        loaded[num_spilled] = (robj *)serializer->deserialize(key, strlen(key), bytes, len);
        serializer->free_serialized(bytes);
        ASSERT_NE(loaded[num_spilled], nullptr);

        spill(entry);
        entries[num_spilled++] = entry;
    }
    /* All but the embedded and INT strings. */
    ASSERT_EQ(num_spilled, n - 2);

    for (int i = 0; i < num_spilled; i++) startFetch(entries[i]);
    extStorageBeforeSleep();

    for (int i = 0; i < num_spilled; i++) {
        robj *entry = entries[i];
        sds key = objectGetKey(entry);
        EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY) << key;
        EXPECT_EQ(entry->type, loaded[i]->type) << key;
        /* An embedded value is copied out of the fetched shell as RAW. */
        int encoding = loaded[i]->encoding == OBJ_ENCODING_EMBSTR ? OBJ_ENCODING_RAW : loaded[i]->encoding;
        EXPECT_EQ(entry->encoding, encoding) << key;

        char *got, *want;
        int got_len = serializer->serialize(key, sdslen(key), entry, NULL, &got);
        int want_len = serializer->serialize(key, sdslen(key), loaded[i], NULL, &want);
        EXPECT_TRUE(got_len == want_len && memcmp(got, want, got_len) == 0)
            << key << " type " << entry->type << " encoding " << strEncoding(entry->encoding);
        serializer->free_serialized(got);
        serializer->free_serialized(want);
        decrRefCount(loaded[i]);
    }
}

/* A fetched key was just accessed, so it must look less idle than before the
 * spill, under LRU and LFU alike. */
TEST_F(FetchCompletionTest, AFetchedKeyIsTouched) {
    int policies[] = {MAXMEMORY_ALLKEYS_LRU, MAXMEMORY_ALLKEYS_LFU};
    for (int i = 0; i < 2; i++) {
        usePolicy(policies[i]);
        char key[16];
        snprintf(key, sizeof(key), "key%d", i);
        robj *entry = addRawKey(key);
        objectSetLRUOrLFU(entry, 0, 10000); /* LFU frequency 0, or LRU idle for 10000 seconds */
        uint32_t idle_before, idle_after;
        lrulfu_getIdleness(entry->lru, &idle_before);
        spill(entry);
        startFetch(entry);

        extStorageBeforeSleep();

        lrulfu_getIdleness(entry->lru, &idle_after);
        EXPECT_LT(idle_after, idle_before) << "policy " << policies[i];
    }
}

TEST_F(FetchCompletionTest, AFailedFetchPanics) {
    robj *entry = addRawKey("key");
    setStorageState(entry, STORAGE_STATE_ONLY_FLASH); /* never spilled, so the engine returns NOT_FOUND */
    startFetch(entry);
    EXPECT_DEATH(
        {
            /* The panic message goes to the server log, which is stdout by default. */
            server.logfile = (char *)"/dev/stderr";
            extStorageBeforeSleep();
        },
        "Fetch from flash failed");
    discardCompletions();
}

/* A spill frees the value, so a fetch that finds one would leak it. */
TEST_F(FetchCompletionTest, AFetchOntoAnEntryWithAValuePanics) {
    robj *entry = addRawKey("key");
    spill(entry);
    objectSetVal(entry, sdsnew("v")); /* A value that a real spill would have freed. */
    startFetch(entry);

    EXPECT_DEATH(
        {
            server.logfile = (char *)"/dev/stderr";
            extStorageBeforeSleep();
        },
        "objectGetVal\\(entry\\) == NULL");
    discardCompletions();
}

TEST_F(FetchCompletionTest, AFetchForADeletedKeyCompletesOnTheDetachedEntry) {
    robj *entry = addRawKey("key");
    spill(entry);
    startFetch(entry);
    kvstoreHashtableDelete(server.db[0]->keys, 0, objectGetKey(entry)); /* the fetch still holds the entry */

    /* Puts the value into the detached entry, then frees it. */
    extStorageBeforeSleep();
    sds key = sdsnew("key");
    EXPECT_EQ(dbFind(server.db[0], key), nullptr);
    sdsfree(key);
}

/* ---------------------------------------------------------------------------
 * Client blocking
 * ---------------------------------------------------------------------------*/

class BlockClientTest : public FetchCompletionTest {
  protected:
    static inline hashtable *commands = nullptr;
    static inline hashtable *orig_commands = nullptr;
    static inline ConnectionType conn_type = {0};
    client *clients[8];
    int num_clients = 0;

    static int setReadHandler(connection *conn, ConnectionCallbackFunc func) {
        conn->read_handler = func;
        return C_OK;
    }

    void SetUp() override {
        FetchCompletionTest::SetUp();
        if (!commands) {
            server.commands = hashtableCreate(&commandSetType);
            server.orig_commands = hashtableCreate(&commandSetType);
            populateCommandTable();
            commands = server.commands;
            orig_commands = server.orig_commands;
            conn_type.set_read_handler = setReadHandler;
        }
        server.commands = commands;
        server.orig_commands = orig_commands;
        server.unblocked_clients = listCreate();
    }

    void TearDown() override {
        for (int j = 0; j < num_clients; j++) {
            client *c = clients[j];
            for (int i = 0; i < c->argc; i++) decrRefCount(c->argv[i]);
            zfree(c->argv);
            freeClientBlockingState(c);
            zfree(c->conn);
            zfree(c);
        }
        listRelease(server.unblocked_clients);
        FetchCompletionTest::TearDown();
    }

    /* A client about to run 'cmdline', such as "mget a b", on db 0. */
    client *makeClient(const char *cmdline) {
        client *c = (client *)zcalloc(sizeof(client));
        sds *args = sdssplitargs(cmdline, &c->argc);
        c->argv = (robj **)zmalloc(sizeof(robj *) * c->argc);
        for (int i = 0; i < c->argc; i++) c->argv[i] = createObject(OBJ_STRING, args[i]);
        zfree(args);
        c->cmd = lookupCommandByCString((const char *)objectGetVal(c->argv[0]));
        c->db = server.db[0];
        c->conn = (connection *)zcalloc(sizeof(connection));
        c->conn->type = &conn_type;
        c->flag.pending_command = 1;
        clients[num_clients++] = c;
        return c;
    }

    robj *addFlashKey(const char *key) {
        robj *entry = addRawKey(key);
        spill(entry);
        return entry;
    }

    bool isBlocked(client *c) {
        return c->flag.blocked && c->bstate->btype == BLOCKED_INUSE;
    }

    /* Takes an unblocked client off the reprocessing queue, as
     * processUnblockedClients does before running its command again. */
    void resume(client *c) {
        listNode *ln = listSearchKey(server.unblocked_clients, c);
        ASSERT_NE(ln, nullptr);
        listDelNode(server.unblocked_clients, ln);
        c->flag.unblocked = 0;
    }

    uint64_t infoField(const char *field) {
        sds info = extStorageInfoString(sdsempty());
        const char *p = strstr(info, field);
        uint64_t n = p ? strtoull(p + strlen(field), nullptr, 10) : 0;
        sdsfree(info);
        return n;
    }

    uint64_t numFetched() {
        return infoField("ext_storage_total_num_items_fetched_from_storage:");
    }

    uint64_t numFetching() {
        return infoField("ext_storage_num_items_fetching_from_storage:");
    }

    uint64_t numDeferred() {
        return infoField("ext_storage_num_fetches_deferred:");
    }

    bool hasInfoField(const char *field) {
        sds info = extStorageInfoString(sdsempty());
        bool found = strstr(info, field) != NULL;
        sdsfree(info);
        return found;
    }

    /* Runs event loop passes until the client's fetches are done. The fetch may
     * sit behind a full queue of fillers, so one pass is not always enough. */
    void waitForFetches(client *c) {
        for (int i = 0; i < 32 && isBlocked(c); i++) extStorageBeforeSleep();
    }
};

TEST_F(BlockClientTest, NoKeysOnFlashDoesNotBlock) {
    addRawKey("a");
    addRawKey("b");
    client *c = makeClient("mget a b");

    EXPECT_FALSE(extStorageBlockClientIfRequired(c));
    EXPECT_FALSE(c->flag.blocked);
}

TEST_F(BlockClientTest, AKeylessCommandDoesNotBlock) {
    client *c = makeClient("ping");

    EXPECT_FALSE(extStorageBlockClientIfRequired(c));
    EXPECT_FALSE(c->flag.blocked);
}

TEST_F(BlockClientTest, AKeyOnFlashBlocksUntilFetched) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_TRUE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_COPYING_TO_MEMORY);

    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_TRUE(c->flag.unblocked);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
}

/* A fetch the storage engine finished is not handled while the foreground is
 * paused, so the client stays blocked. Resume wakes it with the value back. */
TEST_F(BlockClientTest, AClientStaysBlockedWhileTheForegroundIsPaused) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    ASSERT_TRUE(extStorageBlockClientIfRequired(c));
    ASSERT_EQ(storageMockRunIo(1), 1);

    ASSERT_EQ(debugExtStorage("pause-foreground", "1"), "+OK\r\n");
    extStorageBeforeSleep();
    EXPECT_TRUE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_COPYING_TO_MEMORY);
    EXPECT_EQ(numFetching(), 1u);

    ASSERT_EQ(debugExtStorage("pause-foreground", "0"), "+OK\r\n");
    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_TRUE(c->flag.unblocked);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    ASSERT_NE(objectGetVal(a), nullptr);
    EXPECT_EQ(sdslen((sds)objectGetVal(a)), 200u);
}

/* A fetch does not run while the background is paused, so the client stays
 * blocked. Resume runs it and wakes the client. */
TEST_F(BlockClientTest, AClientStaysBlockedWhileTheBackgroundIsPaused) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    uint64_t fetched = numFetched();

    ASSERT_EQ(debugExtStorage("pause-background", "1"), "+OK\r\n");
    ASSERT_TRUE(extStorageBlockClientIfRequired(c));
    extStorageBeforeSleep();
    EXPECT_TRUE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_COPYING_TO_MEMORY);
    EXPECT_EQ(numFetched(), fetched);

    ASSERT_EQ(debugExtStorage("pause-background", "0"), "+OK\r\n");
    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(numFetched(), fetched + 1);
    ASSERT_NE(objectGetVal(a), nullptr);
    EXPECT_EQ(sdslen((sds)objectGetVal(a)), 200u);
}

TEST_F(BlockClientTest, MultipleKeysOnFlashBlockUntilAllAreFetched) {
    robj *a = addFlashKey("a");
    robj *b = addFlashKey("b");
    client *c = makeClient("mget a b");

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_TRUE(isBlocked(c));

    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(getStorageState(b), STORAGE_STATE_ONLY_MEMORY);
}

TEST_F(BlockClientTest, OnlyTheKeysOnFlashBlock) {
    addRawKey("a");
    addFlashKey("b");
    client *c = makeClient("mget a b");

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(dictSize(c->bstate->keys), 1u);

    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
}

/* A command can name new keys alongside keys on flash, like an MSET that
 * creates one key and overwrites another. A new key has no entry, which must
 * not crash or block, and must not stop the keys after it from being checked. */
TEST_F(BlockClientTest, ANewKeyNextToAKeyOnFlashOnlyBlocksOnTheFlashKey) {
    robj *a = addFlashKey("a");
    client *c = makeClient("mset new 1 a 2");

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(dictSize(c->bstate->keys), 1u);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_COPYING_TO_MEMORY);

    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
}

TEST_F(BlockClientTest, StaysBlockedUntilTheLastKeyIsFetched) {
    addFlashKey("a");
    robj *b = addFlashKey("b");
    setStorageState(b, STORAGE_STATE_COPYING_TO_MEMORY); /* its fetch hasn't been submitted yet */
    client *c = makeClient("mget a b");

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    extStorageBeforeSleep();
    EXPECT_TRUE(isBlocked(c)); /* a is back, b is not */

    setStorageState(b, STORAGE_STATE_ONLY_FLASH); /* now submit its fetch */
    startFetch(b);
    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
}

TEST_F(BlockClientTest, AKeyBeingCopiedToMemoryBlocksWithoutASecondFetch) {
    robj *a = addFlashKey("a");
    uint64_t fetched_before = numFetched();
    startFetch(a);
    client *c = makeClient("get a");

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_TRUE(isBlocked(c));

    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(numFetched() - fetched_before, 1u);
}

TEST_F(BlockClientTest, AFetchInFlightIsCounted) {
    addFlashKey("a");
    client *c = makeClient("get a");
    uint64_t fetching_before = numFetching();
    uint64_t fetched_before = numFetched();

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(numFetching() - fetching_before, 1u);

    extStorageBeforeSleep();
    EXPECT_EQ(numFetching(), fetching_before);
    EXPECT_EQ(numFetched() - fetched_before, 1u);
}

/* The value is still in memory, but a write would race the spill, so the
 * client waits for the spill to complete without fetching. Run again, it
 * finds the key on flash and fetches it. */
TEST_F(BlockClientTest, AKeyBeingCopiedToFlashBlocksUntilTheSpillCompletes) {
    robj *a = addRawKey("a");
    ASSERT_EQ(extStorageSpillItem(0, a), STORAGE_OK);
    client *c = makeClient("get a");
    uint64_t fetching_before = numFetching();

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_TRUE(isBlocked(c));
    EXPECT_EQ(numFetching(), fetching_before);

    extStorageBeforeSleep(); /* the spill completes and wakes the client */
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_FLASH);

    resume(c);
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(numFetching(), fetching_before + 1);

    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
}

/* freeClient unblocks a blocked client without queueing it to run again. The
 * fetch it started still completes. */
TEST_F(BlockClientTest, AFetchCompletesAfterItsClientIsFreed) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));

    unblockClient(c, 0); /* as freeClient does */
    EXPECT_FALSE(isBlocked(c));

    extStorageBeforeSleep();
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_FALSE(c->flag.unblocked);
}

/* Clients block on the key name, whatever the db. A fetch of the same name in
 * another db wakes the client early, and the gate blocks it again. */
TEST_F(BlockClientTest, AFetchInAnotherDbWakesTheClientToBlockAgain) {
    server.dbnum = 2;
    server.db = (serverDb **)zrealloc(server.db, sizeof(serverDb *) * 2);
    server.db[1] = (serverDb *)zcalloc(sizeof(serverDb));
    server.db[1]->id = 1;
    server.db[1]->keys = kvstoreCreate(&kvstoreKeysHashtableType, 0, 0);
    server.db[1]->expires = kvstoreCreate(&kvstoreExpiresHashtableType, 0, 0);
    /* Reopened so the storage engine accepts db 1. */
    extStorageDeinit();
    extStorageInit();

    robj *a0 = addFlashKey("a");
    setStorageState(a0, STORAGE_STATE_COPYING_TO_MEMORY); /* its fetch hasn't been submitted yet */
    robj *a1 = addKeyTo(server.db[1], 0, "a", rawValue(), -1);
    spill(a1, 1);
    client *c = makeClient("get a"); /* on db 0 */
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));

    startFetch(a1, 1);
    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a0), STORAGE_STATE_COPYING_TO_MEMORY);

    resume(c);
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));

    /* Fetch db 0's key so the client is released before teardown. */
    setStorageState(a0, STORAGE_STATE_ONLY_FLASH);
    startFetch(a0);
    extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(c));

    drainPool();
    kvstoreRelease(server.db[1]->expires);
    kvstoreRelease(server.db[1]->keys);
    zfree(server.db[1]);
    server.dbnum = 1;
}

/* A fetch refused for lack of a queue slot is deferred, not submitted. The
 * client stays blocked and the main thread does not wait. The fetch goes in on
 * a later pass, once completions have freed a slot. */
TEST_F(BlockClientTest, AFetchIsDeferredWhenTheQueueIsFullAndRunsLater) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    fillEngineQueue();

    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_TRUE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_COPYING_TO_MEMORY);
    EXPECT_EQ(numDeferred(), 1u);
    EXPECT_EQ(numFetching(), 0u);

    /* The first pass frees slots and submits the fetch. The next completes it. */
    extStorageBeforeSleep();
    EXPECT_EQ(numDeferred(), 0u);
    EXPECT_EQ(numFetching(), 1u);
    EXPECT_TRUE(isBlocked(c));

    waitForFetches(c);
    EXPECT_FALSE(isBlocked(c));
    EXPECT_TRUE(c->flag.unblocked);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(numFetched(), 1u);
}

/* A second client on the same deferred key adds no second entry. Both wake
 * when the one fetch completes. */
TEST_F(BlockClientTest, TwoClientsOnOneDeferredKeyShareOneEntry) {
    addFlashKey("a");
    client *c1 = makeClient("get a");
    client *c2 = makeClient("get a");
    fillEngineQueue();

    EXPECT_TRUE(extStorageBlockClientIfRequired(c1));
    EXPECT_TRUE(extStorageBlockClientIfRequired(c2));
    EXPECT_EQ(numDeferred(), 1u);
    EXPECT_EQ(infoField("ext_storage_total_num_fetches_deferred:"), 1u);

    waitForFetches(c1);
    EXPECT_FALSE(isBlocked(c1));
    EXPECT_FALSE(isBlocked(c2));
    EXPECT_EQ(numFetched(), 1u);
}

/* A key removed while its fetch is deferred is not fetched. The client wakes
 * so its command runs again and finds the key gone. */
TEST_F(BlockClientTest, ADeferredFetchOfARemovedKeyIsDroppedAndWakesTheClient) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(numDeferred(), 1u);

    kvstoreHashtableDelete(server.db[0]->keys, 0, objectGetKey(a)); /* the deferred fetch still holds the entry */

    extStorageBeforeSleep();
    EXPECT_EQ(numDeferred(), 0u);
    EXPECT_EQ(numFetching(), 0u);
    EXPECT_FALSE(isBlocked(c));
    EXPECT_TRUE(c->flag.unblocked);
    EXPECT_EQ(numFetched(), 0u);
}

/* Deferred fetches get the room completions free before spills do, so a spill
 * storm cannot starve a waiting client. */
TEST_F(BlockClientTest, DeferredFetchesRunBeforeSpills) {
    robj *a = addFlashKey("a");
    for (int i = 0; i < 200; i++) {
        char key[16];
        snprintf(key, sizeof(key), "cold%d", i);
        addRawKey(key);
    }
    client *c = makeClient("get a");
    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(numDeferred(), 1u);

    /* With the foreground paused and one request run by hand, the pass has room
     * for one request. The fetch takes it, so the spills that follow are refused. */
    debugExtStorage("pause-foreground", "1");
    ASSERT_EQ(storageMockRunIo(1), 1);
    server.maxmemory = 1;
    extStorageBeforeSleep();
    server.maxmemory = 0;
    EXPECT_EQ(numDeferred(), 0u);
    EXPECT_EQ(numFetching(), 1u);
    EXPECT_GT(infoField("ext_storage_total_num_spills_refused:"), 0u);

    debugExtStorage("pause-foreground", "0");
    waitForFetches(c);
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    extStorageDrain();
}

/* Deferred fetches go in by age, and only as far as the free slots reach. The
 * foreground is paused so the pass cannot free more than the one slot made by
 * hand. */
TEST_F(BlockClientTest, DeferredFetchesRetryInArrivalOrderUntilTheQueueIsFullAgain) {
    robj *a = addFlashKey("a");
    robj *b = addFlashKey("b");
    client *ca = makeClient("get a");
    client *cb = makeClient("get b");
    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(ca));
    EXPECT_TRUE(extStorageBlockClientIfRequired(cb));
    EXPECT_EQ(numDeferred(), 2u);

    debugExtStorage("pause-foreground", "1");
    ASSERT_EQ(storageMockRunIo(1), 1); /* one slot */
    extStorageBeforeSleep();
    EXPECT_EQ(numDeferred(), 1u);
    EXPECT_EQ(numFetching(), 1u);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_COPYING_TO_MEMORY);
    EXPECT_EQ(getStorageState(b), STORAGE_STATE_COPYING_TO_MEMORY); /* still waiting */
    EXPECT_TRUE(isBlocked(ca));
    EXPECT_TRUE(isBlocked(cb));

    debugExtStorage("pause-foreground", "0");
    waitForFetches(cb);
    EXPECT_FALSE(isBlocked(ca));
    EXPECT_FALSE(isBlocked(cb));
    EXPECT_EQ(numDeferred(), 0u);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(getStorageState(b), STORAGE_STATE_ONLY_MEMORY);
}

/* A deferred fetch whose client went away is dropped at shutdown. Nothing is
 * left to wake and nothing was handed to the storage engine. Its key goes back
 * to ONLY_FLASH. */
TEST_F(BlockClientTest, ShutdownDropsADeferredFetchAfterItsClientIsFreed) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(numDeferred(), 1u);

    unblockClient(c, 0); /* as freeClient does */
    EXPECT_FALSE(isBlocked(c));

    extStorageDeinit(); /* TearDown's call is then a no-op */
    EXPECT_FALSE(c->flag.unblocked);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_FLASH);
}

/* The age of the oldest deferred fetch is 0 with none waiting. */
TEST_F(BlockClientTest, OldestDeferredFetchAgeFollowsTheList) {
    robj *a = addFlashKey("a");
    client *c = makeClient("get a");
    EXPECT_TRUE(hasInfoField("ext_storage_deferred_fetch_oldest_ms:"));
    EXPECT_EQ(infoField("ext_storage_deferred_fetch_oldest_ms:"), 0u);

    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_LT(infoField("ext_storage_deferred_fetch_oldest_ms:"), 60000u); /* just deferred */

    waitForFetches(c);
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(infoField("ext_storage_deferred_fetch_oldest_ms:"), 0u);
}

/* The retry looks the key up in the db the fetch was deferred for. */
TEST_F(BlockClientTest, ADeferredFetchInAnotherDbRunsAgainstThatDb) {
    server.dbnum = 2;
    server.db = (serverDb **)zrealloc(server.db, sizeof(serverDb *) * 2);
    server.db[1] = (serverDb *)zcalloc(sizeof(serverDb));
    server.db[1]->id = 1;
    server.db[1]->keys = kvstoreCreate(&kvstoreKeysHashtableType, 0, 0);
    server.db[1]->expires = kvstoreCreate(&kvstoreExpiresHashtableType, 0, 0);
    /* Reopened so the storage engine accepts db 1. */
    extStorageDeinit();
    extStorageInit();

    robj *b1 = addKeyTo(server.db[1], 0, "b", rawValue(), -1);
    spill(b1, 1);
    client *c = makeClient("get b");
    c->db = server.db[1];
    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(c));
    EXPECT_EQ(numDeferred(), 1u);

    waitForFetches(c);
    EXPECT_FALSE(isBlocked(c));
    EXPECT_EQ(numDeferred(), 0u);
    EXPECT_EQ(getStorageState(b1), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(numFetched(), 1u);

    drainPool();
    kvstoreRelease(server.db[1]->expires);
    kvstoreRelease(server.db[1]->keys);
    zfree(server.db[1]);
    server.dbnum = 1;
}

/* A DEL of a key whose fetch waits for a queue slot blocks behind the fetch
 * and starts no delete. Both clients wake once the value is back in memory. */
TEST_F(BlockClientTest, ADelOfAKeyWithADeferredFetchWaitsForTheFetch) {
    server.clients_index = raxNew();
    robj *a = addFlashKey("a");
    client *get = makeClient("get a");
    fillEngineQueue();
    EXPECT_TRUE(extStorageBlockClientIfRequired(get));
    EXPECT_EQ(numDeferred(), 1u);

    client *del = makeClient("del a");
    EXPECT_TRUE(extStorageBlockClientIfRequired(del));
    EXPECT_TRUE(isBlocked(del));
    EXPECT_EQ(infoField("ext_storage_num_items_deleting_from_storage:"), 0u);

    waitForFetches(get);
    EXPECT_FALSE(isBlocked(get));
    EXPECT_FALSE(isBlocked(del));
    EXPECT_EQ(getStorageState(a), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(numFetched(), 1u);
    EXPECT_EQ(infoField("ext_storage_total_num_items_deleted_from_storage:"), 0u);
    raxFree(server.clients_index);
    server.clients_index = NULL;
}

/* The flash delete can complete while expiry is paused. The key stays linked
 * until it may be removed, and a command on it waits for that. */
TEST_F(BlockClientTest, ACommandWaitsUntilActiveExpiryRemovesTheKey) {
    server.cmd_time_snapshot = mstime() - 2000;
    robj *entry = addRawKeyWithExpire("a", server.cmd_time_snapshot + 1000);
    spill(entry);
    server.cmd_time_snapshot = mstime();
    client *get = makeClient("get a");
    ASSERT_EQ(extStorageStartActiveExpiry(get->db, entry), EXT_STORAGE_EXPIRE_STARTED);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_MEMORY);
    ASSERT_TRUE(extStorageBlockClientIfRequired(get));
    EXPECT_EQ(numFetching(), 0u);

    startKeyDeletes();
    server.postponed_clients = listCreate();
    pauseActions(PAUSE_BY_CLIENT_COMMAND, LLONG_MAX, PAUSE_ACTIONS_CLIENT_WRITE_SET);
    extStorageBeforeSleep();

    EXPECT_EQ(infoField("ext_storage_total_num_items_deleted_from_storage:"), 1u);
    EXPECT_TRUE(keyExists("a"));
    EXPECT_TRUE(isBlocked(get));

    unpauseActions(PAUSE_BY_CLIENT_COMMAND);
    extStorageBeforeSleep();

    EXPECT_FALSE(keyExists("a"));
    EXPECT_EQ(dbFindExpires(get->db, (sds)objectGetVal(get->argv[1])), nullptr);
    EXPECT_FALSE(isBlocked(get));

    listRelease(server.postponed_clients);
    server.postponed_clients = NULL;
    endKeyDeletes();
}

TEST_F(BlockClientTest, GetAndSetWaitForOnePassiveExpiryDeleteWhenTheQueueIsFull) {
    server.cmd_time_snapshot = mstime() - 2000;
    robj *entry = addRawKeyWithExpire("a", server.cmd_time_snapshot + 1000);
    spill(entry);
    server.cmd_time_snapshot = mstime();
    fillEngineQueue();
    client *set = makeClient("set a replacement");
    client *get = makeClient("get a");
    startKeyDeletes();

    EXPECT_TRUE(extStorageBlockClientIfRequired(set));
    EXPECT_TRUE(extStorageBlockClientIfRequired(get));
    EXPECT_TRUE(isBlocked(set));
    EXPECT_TRUE(isBlocked(get));
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_MEMORY);
    EXPECT_EQ(infoField("ext_storage_num_keys_pending_deletion:"), 1u);
    EXPECT_EQ(infoField("ext_storage_num_items_deleting_from_storage:"), 0u);
    EXPECT_EQ(numDeferred(), 0u);

    for (int i = 0; i < 32 && isBlocked(set); i++) extStorageBeforeSleep();
    EXPECT_FALSE(isBlocked(set));
    EXPECT_FALSE(isBlocked(get));
    EXPECT_FALSE(keyExists("a"));
    EXPECT_EQ(dbFindExpires(get->db, (sds)objectGetVal(get->argv[1])), nullptr);
    EXPECT_EQ(infoField("ext_storage_total_num_items_deleted_from_storage:"), 1u);
    EXPECT_EQ(infoField("ext_storage_num_keys_pending_deletion:"), 0u);
    EXPECT_EQ(numFetched(), 0u);
    endKeyDeletes();
}

TEST_F(BlockClientTest, ADetachedDeleteReservesTheNameUntilItsCompletionIsPolled) {
    addFlashKey("a");
    client *del = makeClient("del a");
    ASSERT_FALSE(extStorageBlockClientIfRequired(del));
    ASSERT_EQ(dbSyncDelete(del->db, del->argv[1]), 1);
    EXPECT_FALSE(keyExists("a"));
    EXPECT_EQ(infoField("ext_storage_num_keys_pending_deletion:"), 1u);

    robj *replacement = addRawKey("a");
    ASSERT_EQ(storageMockRunIo(1), 1); /* The delete completed and is waiting to be polled. */
    int dbid;
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), nullptr);
    EXPECT_EQ(extStorageSpillItem(0, replacement), STORAGE_WOULDBLOCK);

    extStorageBeforeSleep();
    EXPECT_EQ(infoField("ext_storage_num_keys_pending_deletion:"), 0u);
    EXPECT_EQ(extStorageSpillSelectCandidate(&dbid), replacement);
    spill(replacement);
}

TEST_F(BlockClientTest, ADrainCompletesADeferredDelete) {
    addFlashKey("a");
    fillEngineQueue();

    client *del = makeClient("del a");
    ASSERT_EQ(dbSyncDelete(del->db, del->argv[1]), 1);
    ASSERT_EQ(infoField("ext_storage_num_keys_pending_deletion:"), 1u);

    extStorageDrain();

    EXPECT_EQ(infoField("ext_storage_total_num_items_deleted_from_storage:"), 1u);
    EXPECT_EQ(extStorageSpillItem(0, addRawKey("a")), STORAGE_OK);
}

/* ---------------------------------------------------------------------------
 * DEBUG EXT-STORAGE SPILL on keys in flight
 * ---------------------------------------------------------------------------*/

/* The mock storage engine runs nothing until extStorageBeforeSleep(), so a
 * spill or a fetch stays in flight while DEBUG EXT-STORAGE SPILL runs. */
class DebugSpillTest : public BlockClientTest {
  protected:
    void SetUp() override {
        BlockClientTest::SetUp();
        if (!server.errors) server.errors = raxNew();
        /* The replies use the shared objects. */
        if (!shared.ok) createSharedObjects();
    }

    /* Runs 'cmdline' through 'proc' and returns its reply. The caller frees it. */
    sds run(const char *cmdline, void (*proc)(client *c)) {
        client *c = makeClient(cmdline);
        c->buf = (char *)zmalloc_usable(PROTO_REPLY_CHUNK_BYTES, &c->buf_usable_size);
        c->reply = listCreate();
        c->deferred_reply_bytes = ULLONG_MAX; /* replies go straight to c->buf */
        c->flag.pending_write = 1;            /* keeps it off the write queue */

        proc(c);
        sds reply = sdsnewlen(c->buf, c->bufpos);
        EXPECT_EQ(listLength(c->reply), 0u);
        zfree(c->buf);
        listRelease(c->reply);
        c->buf = NULL;
        c->reply = NULL;
        return reply;
    }

    sds debugSpill(const char *keys) {
        sds cmdline = sdscatfmt(sdsempty(), "debug ext-storage spill %s", keys);
        sds reply = run(cmdline, debugCommand);
        sdsfree(cmdline);
        return reply;
    }
};

TEST_F(DebugSpillTest, LeavesAKeyBeingSpilledAsItIs) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    uint64_t spilled = infoField("ext_storage_total_num_items_spilled_to_storage:");

    sds reply = debugSpill("key");
    EXPECT_STREQ(reply, "+OK\r\n");
    sdsfree(reply);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_FLASH);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage:"), 1u);

    /* Only the first submit completes. */
    extStorageBeforeSleep();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage:"), spilled + 1);
}

TEST_F(DebugSpillTest, RefusesAKeyBeingFetched) {
    robj *entry = addFlashKey("key");
    startFetch(entry);
    ASSERT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_MEMORY);

    sds reply = debugSpill("key");
    EXPECT_STREQ(reply, "-ERR The key 'key' can't be spilled\r\n");
    sdsfree(reply);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage:"), 0u);

    /* The fetch completes and the value is back in memory. */
    extStorageBeforeSleep();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_NE(objectGetVal(entry), nullptr);
}

/* DEBUG doesn't read a value the storage engine is still writing. */
TEST_F(DebugSpillTest, ADebugReadOfAKeyBeingSpilledFails) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);

    sds reply = run("debug sdslen key", debugCommand);
    EXPECT_STREQ(reply, "-ERR The value of 'key' isn't in memory\r\n");
    sdsfree(reply);
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_FLASH);

    extStorageBeforeSleep();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
}

/* ---------------------------------------------------------------------------
 * Spilling over maxmemory
 * ---------------------------------------------------------------------------*/

/* Bytes over maxmemory at the spill OOM cap. */
static size_t oomCapBytesOverMaxmemory() {
    return server.maxmemory / 100 * (EXT_STORAGE_OOM_PERCENT - 100);
}

/* While spills are in flight, writes are allowed: the spills free memory once
 * they complete. */
TEST_F(SpillSubmitTest, AllowsWritesWhileSpillsAreInFlight) {
    server.maxmemory = 100000000;
    robj *coldest = addRawKey("coldest");
    objectSetLRUOrLFU(coldest, -1, 1000);
    objectSetLRUOrLFU(addRawKey("hot"), -1, 10);

    EXPECT_TRUE(extStorageSpillOverMaxmemory(1));
    EXPECT_EQ(getStorageState(coldest), STORAGE_STATE_COPYING_TO_FLASH);
    ASSERT_EQ(finishSpills(), 2);
    server.maxmemory = 0;
}

/* Below the 120% line, writes go on when no key can be spilled and nothing is in flight. */
TEST_F(SpillSubmitTest, AllowsWritesBelowTheCapWhenNothingCanBeSpilled) {
    server.maxmemory = 100000000;
    addKey("embedded", createStringObject("short", 5));
    unsigned long long misses = infoField("ext_storage_total_num_spill_candidate_misses");
    unsigned long long over_limit = infoField("ext_storage_total_num_spill_rounds_over_oom_limit");
    EXPECT_TRUE(extStorageSpillOverMaxmemory(1));
    EXPECT_EQ(infoField("ext_storage_total_num_spill_candidate_misses"), misses + 1);
    EXPECT_EQ(infoField("ext_storage_total_num_spill_rounds_over_oom_limit"), over_limit);
    server.maxmemory = 0;
}

/* Over the 120% line, writes are rejected when no key can be spilled. */
TEST_F(SpillSubmitTest, RejectsWritesOverTheCapWhenNothingCanBeSpilled) {
    server.maxmemory = 100000000;
    addKey("embedded", createStringObject("short", 5));
    unsigned long long over_limit = infoField("ext_storage_total_num_spill_rounds_over_oom_limit");
    EXPECT_FALSE(extStorageSpillOverMaxmemory(oomCapBytesOverMaxmemory() + 1));
    EXPECT_EQ(infoField("ext_storage_total_num_spill_rounds_over_oom_limit"), over_limit + 1);
    server.maxmemory = 0;
}

/* More than 20% over maxmemory, writes are rejected even with spills in flight,
 * but the keys are still spilled. */
TEST_F(SpillSubmitTest, RejectsWritesOverTheCapWhileStillSpilling) {
    server.maxmemory = 100000000;
    addRawKey("key");
    EXPECT_TRUE(extStorageSpillOverMaxmemory(oomCapBytesOverMaxmemory())); /* Exactly at the cap. */
    ASSERT_EQ(finishSpills(), 1);

    robj *second = addRawKey("second");
    EXPECT_FALSE(extStorageSpillOverMaxmemory(oomCapBytesOverMaxmemory() + 1));
    EXPECT_EQ(getStorageState(second), STORAGE_STATE_COPYING_TO_FLASH);
    ASSERT_EQ(finishSpills(), 1);
    server.maxmemory = 0;
}

/* Replica buffers count neither toward the cap nor toward what to spill, the
 * same as for eviction. */
TEST_F(SpillSubmitTest, ReplicaBuffersDontCount) {
    robj *entry = addRawKey("key");
    startKeyDeletes();
    server.repl_buffer_mem = zmalloc_used_memory() / 2;
    server.maxmemory = zmalloc_used_memory() - freeMemoryGetNotCountedMemory() - 1; /* Raw memory is 2x maxmemory. */
    EXPECT_EQ(performEvictions(), EVICT_OK);
    endKeyDeletes();
    server.repl_buffer_mem = 0;
    server.maxmemory = 0;
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_FLASH);
    ASSERT_EQ(finishSpills(), 1);
}

/* A call spills a bounded number of keys and leaves the rest for the next. */
TEST_F(SpillSubmitTest, SpillsAtMostTheLimitPerCall) {
    server.maxmemory_samples = 128; /* sample every key, so only the limit stops the loop */
    for (int i = 0; i < 80; i++) {
        char key[16];
        snprintf(key, sizeof(key), "key%d", i);
        addRawKey(key);
    }
    server.maxmemory = 100000000;
    EXPECT_TRUE(extStorageSpillOverMaxmemory(1000000));
    EXPECT_EQ(finishSpills(), 64);
    server.maxmemory = 0;
}

/* The first spill sets the mean, so the next call spills only what covers the
 * deficit. */
TEST_F(SpillSubmitTest, SpillsOnlyWhatTheDeficitNeeds) {
    server.maxmemory_samples = 128;
    server.maxmemory = 100000000;
    robj *first = addRawKey("first");
    size_t bytes = sdsAllocSize((sds)objectGetVal(first));
    ASSERT_EQ(extStorageSpillItem(0, first), STORAGE_OK);
    finishSpills();

    for (int i = 0; i < 10; i++) {
        char key[16];
        snprintf(key, sizeof(key), "key%d", i);
        addRawKey(key);
    }
    EXPECT_TRUE(extStorageSpillOverMaxmemory(bytes + bytes / 2)); /* 1.5 values. */
    server.maxmemory = 0;
    EXPECT_EQ(finishSpills(), 2);
}

/* A spill that is sized but not completed counts as its measured size. */
TEST_F(SpillSubmitTest, ASizedSpillCoversTheDeficit) {
    server.maxmemory_samples = 128;
    server.maxmemory = 100000000;
    robj *first = addRawKey("first");
    size_t bytes = sdsAllocSize((sds)objectGetVal(first));
    ASSERT_EQ(extStorageSpillItem(0, first), STORAGE_OK);
    ASSERT_EQ(storageMockRunIo(1), 1); /* Sized, completion not polled. */

    robj *second = addRawKey("second");
    EXPECT_TRUE(extStorageSpillOverMaxmemory(bytes / 2));
    server.maxmemory = 0;
    EXPECT_EQ(getStorageState(second), STORAGE_STATE_ONLY_MEMORY);
    EXPECT_EQ(getStorageState(first), STORAGE_STATE_COPYING_TO_FLASH);
}

/* INFO shows a sized spill at its size and an unsized one at the mean. */
TEST_F(SpillSubmitTest, InfoReportsSpillsInFlight) {
    robj *first = addRawKey("first");
    size_t bytes = sdsAllocSize((sds)objectGetVal(first));
    ASSERT_EQ(extStorageSpillItem(0, first), STORAGE_OK);
    ASSERT_EQ(storageMockRunIo(1), 1); /* Sized, completion not polled. */
    ASSERT_EQ(extStorageSpillItem(0, addRawKey("second")), STORAGE_OK);

    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), 2u);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_unsized"), 1u);
    EXPECT_EQ(infoField("ext_storage_spilling_sized_bytes"), bytes);
    EXPECT_EQ(infoField("ext_storage_spilling_mean_bytes"), bytes);
    EXPECT_EQ(infoField("ext_storage_spilling_bytes"), 2 * bytes);
    ASSERT_EQ(finishSpills(), 1);
    EXPECT_EQ(infoField("ext_storage_spilling_bytes"), 0u);
}

TEST_F(SpillSubmitTest, SpillsNothingUnlessTheEngineIsOpen) {
    robj *entry = addRawKey("key");
    extStorageDeinit();
    EXPECT_TRUE(extStorageSpillOverMaxmemory(100));
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
}

/* beforeSleep() spills without a command. The replica case is in ext-storage.tcl.
 * beforeSleep() polls before it spills, so the spill completes in the next one. */
TEST_F(SpillSubmitTest, BeforeSleepSpillsOverMaxmemory) {
    robj *entry = addRawKey("key");
    extStorageBeforeSleep();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY); /* No maxmemory. */

    server.maxmemory = zmalloc_used_memory() - 1;
    extStorageBeforeSleep();
    server.maxmemory = 0;
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_FLASH);
    extStorageBeforeSleep();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
}

/* A flush waits for spills in flight, since the storage engine is still reading
 * the values it would free. */
TEST_F(SpillSubmitTest, AFlushWaitsForSpillsInFlight) {
    robj *entry = addRawKey("key");
    server.maxmemory = 100000000;
    ASSERT_TRUE(extStorageSpillOverMaxmemory(1));
    server.maxmemory = 0;
    ASSERT_EQ(getStorageState(entry), STORAGE_STATE_COPYING_TO_FLASH);
    uint64_t spilled = infoField("ext_storage_total_num_items_spilled_to_storage");

    startKeyDeletes();
    server.db[0]->keys_with_volatile_items = kvstoreCreate(&kvstoreKeysHashtableType, 0, 0);
    emptyData(0, EMPTYDB_NOFUNCTIONS, NULL); /* FLUSHDB. FLUSHALL also needs bgIteration */
    kvstoreRelease(server.db[0]->keys_with_volatile_items);
    server.db[0]->keys_with_volatile_items = NULL;
    endKeyDeletes();

    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), 0u);
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage"), spilled + 1);
    EXPECT_FALSE(keyExists("key"));
}

/* ---------------------------------------------------------------------------
 * DEBUG EXT-STORAGE pauses, on every built-in storage engine
 * ---------------------------------------------------------------------------*/

#define PAUSE_WAIT_STEP_US 1000
#define PAUSE_WAIT_RETRIES 5000
/* A paused test keeps polling this long to show nothing moves. */
#define PAUSE_HOLD_US 50000

class ExtStoragePauseTest : public SpillSelectTest, public ::testing::WithParamInterface<const char *> {
  protected:
    /* Per-test FlashCache directory, pid-unique for parallel runs. */
    char data_dir[256];
    char data_file[300];

    void SetUp() override {
        SpillSelectTest::SetUp();
        storageUnregisterEngine();
        server.hz = CONFIG_DEFAULT_HZ;
        server.logfile = zstrdup("");
        crc64_init();
        monotonicInit();

        static int test_counter = 0;
        snprintf(data_dir, sizeof(data_dir), "/tmp/ext-pause-unit-%d-%d", (int)getpid(), test_counter++);
        snprintf(data_file, sizeof(data_file), "%s/%s", data_dir, STORAGE_FLASHCACHE_DB_FILE);
        removeDataDir();

        server.ext_storage_enabled = 1;
        server.ext_storage_engine = zstrdup(GetParam());
        server.ext_storage_path = zstrdup(isMock() ? "" : data_dir);
        server.ext_storage_capacity = 64 * 1024 * 1024;
        extStorageInit();
    }

    void TearDown() override {
        extStorageDeinit();
        zfree(server.ext_storage_engine);
        zfree(server.ext_storage_path);
        zfree(server.logfile);
        removeDataDir();
        SpillSelectTest::TearDown();
    }

    bool isMock() {
        return strcmp(GetParam(), "mock") == 0;
    }

    void removeDataDir() {
        unlink(data_file);
        rmdir(data_dir);
    }

    /* Lets the storage engine run. The mock runs only when told to. */
    void runStorageEngine() {
        if (isMock()) storageMockRunIo(1000);
    }

    /* One event loop pass. Runs the storage engine, then handles completions. */
    void pump() {
        runStorageEngine();
        extStorageBeforeSleep();
    }

    /* Pumps until the entry reaches the state. Returns false at the deadline. */
    bool waitForState(robj *entry, storageState state) {
        for (int retry = 0; retry < PAUSE_WAIT_RETRIES; retry++) {
            pump();
            if (getStorageState(entry) == state) return true;
            usleep(PAUSE_WAIT_STEP_US);
        }
        return false;
    }

    /* Pumps for PAUSE_HOLD_US. Returns false if the entry left the state. */
    bool staysInState(robj *entry, storageState state) {
        for (int waited = 0; waited < PAUSE_HOLD_US; waited += PAUSE_WAIT_STEP_US) {
            pump();
            if (getStorageState(entry) != state) return false;
            usleep(PAUSE_WAIT_STEP_US);
        }
        return true;
    }

    /* Number of records the storage engine holds, read from its INFO fields. */
    unsigned long long storageEngineItems() {
        sds info = extStorageEngineInfoString(sdsempty());
        const char *field = "storage_engine_total_num_items:";
        const char *at = strstr(info, field);
        unsigned long long n = at ? strtoull(at + strlen(field), NULL, 10) : 0;
        sdsfree(info);
        return n;
    }

    /* Lets the storage engine run, without handling completions, until it
     * holds the given number of records. Returns false at the deadline. */
    bool waitForStorageEngineItems(unsigned long long want) {
        for (int retry = 0; retry < PAUSE_WAIT_RETRIES; retry++) {
            runStorageEngine();
            if (storageEngineItems() == want) return true;
            usleep(PAUSE_WAIT_STEP_US);
        }
        return false;
    }

    unsigned long long infoField(const char *name) {
        sds info = extStorageInfoString(sdsempty());
        sds field = sdscatfmt(sdsempty(), "%s:", name);
        const char *at = strstr(info, field);
        EXPECT_NE(at, nullptr) << name;
        unsigned long long v = at ? strtoull(at + sdslen(field), NULL, 10) : 0;
        sdsfree(field);
        sdsfree(info);
        return v;
    }

    /* Spills the entry and waits until only the key is left in memory. */
    void spill(robj *entry) {
        ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
        ASSERT_TRUE(waitForState(entry, STORAGE_STATE_ONLY_FLASH));
    }

    /* Submits a fetch the way a blocked command does. */
    void startFetch(robj *entry) {
        submitFetchOrDefer(0, entry);
    }

    /* Checks the 200-byte value from addRawKey is back in memory. */
    void expectValueBack(robj *entry) {
        ASSERT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_MEMORY);
        ASSERT_NE(objectGetVal(entry), nullptr);
        EXPECT_EQ(sdslen((sds)objectGetVal(entry)), 200u);
    }
};

/* A spill the storage engine finished is not handled while the foreground is
 * paused. The key keeps its value until resume. */
TEST_P(ExtStoragePauseTest, AFinishedSpillWaitsWhileTheForegroundIsPaused) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(debugExtStorage("pause-foreground", "1"), "+OK\r\n");
    EXPECT_EQ(infoField("ext_storage_foreground_paused"), 1u);
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    ASSERT_TRUE(waitForStorageEngineItems(1));

    EXPECT_TRUE(staysInState(entry, STORAGE_STATE_COPYING_TO_FLASH));
    EXPECT_NE(objectGetVal(entry), nullptr);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), 1u);

    ASSERT_EQ(debugExtStorage("pause-foreground", "0"), "+OK\r\n");
    EXPECT_EQ(infoField("ext_storage_foreground_paused"), 0u);
    ASSERT_TRUE(waitForState(entry, STORAGE_STATE_ONLY_FLASH));
    EXPECT_EQ(objectGetVal(entry), nullptr);
    EXPECT_EQ(infoField("ext_storage_num_items_spilling_to_storage"), 0u);
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage"), 1u);
}

/* A spill does not run while the background is paused. It runs once resumed. */
TEST_P(ExtStoragePauseTest, ASpillDoesNotRunWhileTheBackgroundIsPaused) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(debugExtStorage("pause-background", "1"), "+OK\r\n");
    EXPECT_EQ(infoField("ext_storage_background_paused"), 1u);
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);

    EXPECT_TRUE(staysInState(entry, STORAGE_STATE_COPYING_TO_FLASH));
    EXPECT_EQ(storageEngineItems(), 0u);
    EXPECT_NE(objectGetVal(entry), nullptr);

    ASSERT_EQ(debugExtStorage("pause-background", "0"), "+OK\r\n");
    EXPECT_EQ(infoField("ext_storage_background_paused"), 0u);
    ASSERT_TRUE(waitForState(entry, STORAGE_STATE_ONLY_FLASH));
    EXPECT_EQ(infoField("ext_storage_total_num_items_spilled_to_storage"), 1u);
}

/* A fetch the storage engine finished is not handled while the foreground is
 * paused. Resume puts the value back. */
TEST_P(ExtStoragePauseTest, AFinishedFetchWaitsWhileTheForegroundIsPaused) {
    robj *entry = addRawKey("key");
    spill(entry);
    ASSERT_EQ(debugExtStorage("pause-foreground", "1"), "+OK\r\n");
    startFetch(entry);
    /* A get consumes the record, so zero means the fetch ran. */
    ASSERT_TRUE(waitForStorageEngineItems(0));

    EXPECT_TRUE(staysInState(entry, STORAGE_STATE_COPYING_TO_MEMORY));
    EXPECT_EQ(objectGetVal(entry), nullptr);
    EXPECT_EQ(infoField("ext_storage_num_items_fetching_from_storage"), 1u);

    ASSERT_EQ(debugExtStorage("pause-foreground", "0"), "+OK\r\n");
    ASSERT_TRUE(waitForState(entry, STORAGE_STATE_ONLY_MEMORY));
    expectValueBack(entry);
    EXPECT_EQ(infoField("ext_storage_total_num_items_fetched_from_storage"), 1u);
}

/* A fetch does not run while the background is paused. Resume runs it. */
TEST_P(ExtStoragePauseTest, AFetchDoesNotRunWhileTheBackgroundIsPaused) {
    robj *entry = addRawKey("key");
    spill(entry);
    /* FlashCache refreshes its INFO counters on its own clock. */
    ASSERT_TRUE(waitForStorageEngineItems(1));
    ASSERT_EQ(debugExtStorage("pause-background", "1"), "+OK\r\n");
    startFetch(entry);

    EXPECT_TRUE(staysInState(entry, STORAGE_STATE_COPYING_TO_MEMORY));
    EXPECT_EQ(storageEngineItems(), 1u);

    ASSERT_EQ(debugExtStorage("pause-background", "0"), "+OK\r\n");
    ASSERT_TRUE(waitForState(entry, STORAGE_STATE_ONLY_MEMORY));
    expectValueBack(entry);
}

/* Pausing twice and resuming twice leaves the storage engine running. */
TEST_P(ExtStoragePauseTest, PausingTwiceThenResumingTwiceRunsAgain) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(debugExtStorage("pause-background", "1"), "+OK\r\n");
    ASSERT_EQ(debugExtStorage("pause-background", "1"), "+OK\r\n");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);
    EXPECT_TRUE(staysInState(entry, STORAGE_STATE_COPYING_TO_FLASH));

    ASSERT_EQ(debugExtStorage("pause-background", "0"), "+OK\r\n");
    ASSERT_EQ(debugExtStorage("pause-background", "0"), "+OK\r\n");
    EXPECT_EQ(infoField("ext_storage_background_paused"), 0u);
    ASSERT_TRUE(waitForState(entry, STORAGE_STATE_ONLY_FLASH));
}

/* Shutdown lifts both pauses, so the drain finishes a spill instead of hanging.
 * A reopened storage engine starts unpaused. */
TEST_P(ExtStoragePauseTest, ShutdownLiftsBothPausesAndFinishesASpill) {
    robj *entry = addRawKey("key");
    ASSERT_EQ(debugExtStorage("pause-foreground", "1"), "+OK\r\n");
    ASSERT_EQ(debugExtStorage("pause-background", "1"), "+OK\r\n");
    ASSERT_EQ(extStorageSpillItem(0, entry), STORAGE_OK);

    extStorageDeinit();
    EXPECT_EQ(getStorageState(entry), STORAGE_STATE_ONLY_FLASH);
    EXPECT_EQ(objectGetVal(entry), nullptr);

    extStorageInit();
    EXPECT_EQ(infoField("ext_storage_foreground_paused"), 0u);
    EXPECT_EQ(infoField("ext_storage_background_paused"), 0u);
    robj *other = addRawKey("other");
    spill(other);
}

INSTANTIATE_TEST_SUITE_P(StorageEngines, ExtStoragePauseTest, ::testing::Values("mock", "flashcache"));

#endif /* USE_EXT_STORAGE */
