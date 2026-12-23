/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Data tiering storage-engine-side entry points. Present only in a build with
 * BUILD_EXT_STORAGE, which defines USE_EXT_STORAGE. Without it, the hooks the
 * rest of the server calls are stubs. */

#ifndef VALKEY_EXT_STORAGE_H
#define VALKEY_EXT_STORAGE_H

#include "server.h"

/* Used memory, as a percent of maxmemory, over which writes are refused while
 * spilling. TODO(#151): make it a config. */
#define EXT_STORAGE_OOM_PERCENT 120

/* Whether the throttle is off, or its percents keep measure <= start < max. */
static inline bool extStorageThrottleBandIsValid(void) {
    return !server.ext_storage_throttle_enabled ||
           (server.ext_storage_throttle_measure_percent <= server.ext_storage_throttle_start_percent &&
            server.ext_storage_throttle_start_percent < server.ext_storage_throttle_max_percent);
}

typedef enum {
    EXT_STORAGE_EXPIRE_NOW,     /* The entry can be unlinked. */
    EXT_STORAGE_EXPIRE_STARTED, /* A flash delete was submitted. */
    EXT_STORAGE_EXPIRE_LATER,   /* Retry on a later active expiry scan. */
} extStorageExpireResult;

#ifdef USE_EXT_STORAGE

#include "storage/storage.h"

/* Opens the configured storage engine. */
void extStorageInit(void);

/* Closes the storage engine. Outstanding requests are handled first. */
void extStorageDeinit(void);

/* Handles finished requests. */
void extStorageBeforeSleep(void);

/* Crash handler only. Stops the storage engine threads with no cleanup. */
void extStorageKillThreads(void);

/* Returns 1 while a storage engine is open and ready. */
int extStorageIsActive(void);

/* Appends the Ext_storage INFO fields, the ones the valkey server counts. */
sds extStorageInfoString(sds info);

/* Returns 1 while an open storage engine has INFO fields to report. The
 * Storage_engine section is printed only then. */
int extStorageEngineHasInfo(void);

/* Appends the Storage_engine INFO fields, the ones the storage engine reports. */
sds extStorageEngineInfoString(sds info);

/* The serialization callbacks. */
const storageSerializer *extStorageSerializer(void);

/* Returns the coldest key that can be spilled and sets *dbid, or NULL. */
robj *extStorageSpillSelectCandidate(int *dbid);

/* Submits a key's value to the storage engine. Nothing changes unless it
 * returns STORAGE_OK. */
storageStatus extStorageSpillItem(int dbid, robj *entry);

/* Handles DEBUG EXT-STORAGE. Returns 0, without replying, for any other DEBUG
 * subcommand.
 * SPILL <key> [<key> ...] submits each key's value to the storage engine, in
 * order. A key already being spilled or on flash is left as it is. Replies
 * with an error at the first key that is missing, can't be spilled, or the
 * storage engine doesn't accept.
 * PAUSE-FOREGROUND and PAUSE-BACKGROUND take <0|1> and pause either side. */
int extStorageDebugCommand(client *c);

/* Whether the value is only in DRAM, so it can be moved or freed. */
static inline bool extStorageIsMemoryOnly(const robj *o) {
    return o->storage_state == STORAGE_STATE_ONLY_MEMORY;
}

static inline bool extStorageIsFlashDeleteComplete(const robj *o) {
    return o->storage_state == STORAGE_STATE_PENDING_DELETION;
}

/* An ordinary lookup cannot unlink an expiry-owned entry before completion. */
static inline bool extStorageIsInTransit(const robj *o) {
    return o->storage_state == STORAGE_STATE_COPYING_TO_FLASH || o->storage_state == STORAGE_STATE_COPYING_TO_MEMORY;
}

/* Submit a flash delete from active expiry or let the scanner unlink directly. */
extStorageExpireResult extStorageStartActiveExpiry(serverDb *db, robj *entry);

/* Starts fetches for spilled keys and blocks the client. Returns true if blocked. */
bool extStorageBlockClientIfRequired(client *c);

/* Spills cold keys to free mem_tofree. Returns false when writes must be rejected. */
bool extStorageSpillOverMaxmemory(size_t mem_tofree);

/* Waits for every spill and delete in flight to finish. Any DEBUG pause is
 * lifted first. */
void extStorageDrain(void);

/* Schedules a flash delete for an unlinked key. */
void extStorageKeyRemoved(serverDb *db, robj *val);

/* Whether ext-storage-spill-policy and an LRU or LFU maxmemory-policy disagree. */
bool extStorageSpillPolicyConflicts(void);

#else

static inline int extStorageIsActive(void) {
    return 0;
}
static inline bool extStorageSpillPolicyConflicts(void) {
    return false;
}
static inline bool extStorageIsMemoryOnly(const robj *o) {
    UNUSED(o);
    return true;
}
static inline bool extStorageIsFlashDeleteComplete(const robj *o) {
    UNUSED(o);
    return false;
}
static inline bool extStorageIsInTransit(const robj *o) {
    UNUSED(o);
    return false;
}
static inline extStorageExpireResult extStorageStartActiveExpiry(serverDb *db, robj *entry) {
    UNUSED(db);
    UNUSED(entry);
    return EXT_STORAGE_EXPIRE_NOW;
}
static inline bool extStorageSpillOverMaxmemory(size_t mem_tofree) {
    UNUSED(mem_tofree);
    return true;
}
static inline void extStorageDrain(void) {
}
static inline void extStorageKeyRemoved(serverDb *db, robj *val) {
    UNUSED(db);
    UNUSED(val);
}

#endif /* USE_EXT_STORAGE */

#endif /* VALKEY_EXT_STORAGE_H */
