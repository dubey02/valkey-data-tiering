# Stays 0 when a tag filter skips the block that checks.
set tiering_built 0
start_server {tags {"ext-storage"}} {
    # INFO ext_storage is empty on a server built without data tiering.
    set tiering_built [string match {*ext_storage_enabled:*} [r info ext_storage]]
    if {$tiering_built} {
        test {DEBUG OBJECT reports storage_state for in-memory keys} {
            r flushdb
            r set str v
            r rpush list a b
            r hset hash f v
            foreach key {str list hash} {
                assert_match {* storage_state:0 *} [r debug object $key]
            }
        } {} {needs:debug}

        test {DEBUG EXT-STORAGE SPILL needs data tiering enabled} {
            r set big [string repeat x 1000]
            assert_error {*not enabled*} {r debug ext-storage spill big}
        } {} {needs:debug external:skip}
        test {DEBUG EXT-STORAGE is refused while data tiering is off} {
            assert_error {*ext-storage is not enabled*} {r debug ext-storage pause-foreground 1}
        } {} {needs:debug}

        # FlashCache keeps its file in each test valkey server's own directory.
        set engines {
            mock {ext-storage-enabled yes ext-storage-engine mock}
            flashcache {ext-storage-enabled yes ext-storage-engine flashcache ext-storage-path fc ext-storage-capacity 64mb}
        }
        foreach {engine overrides} $engines {
            start_server [list overrides $overrides] {
                test "DEBUG EXT-STORAGE PAUSE-FOREGROUND sets and clears the pause on $engine" {
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
                    assert_equal OK [r debug ext-storage pause-foreground 1]
                    assert_equal 1 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
                    assert_equal OK [r debug ext-storage pause-foreground 0]
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
                } {} {needs:debug}

                test "DEBUG EXT-STORAGE PAUSE-BACKGROUND sets and clears the pause on $engine" {
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
                    assert_equal OK [r debug ext-storage pause-background 1]
                    assert_equal 1 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
                    assert_equal OK [r debug ext-storage pause-background 0]
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
                } {} {needs:debug}

                test "DEBUG EXT-STORAGE rejects bad arguments and keeps the state on $engine" {
                    assert_error {*Value must be 0 or 1*} {r debug ext-storage pause-foreground 2}
                    assert_error {*not an integer*} {r debug ext-storage pause-background yes}
                    assert_error {*unknown subcommand*} {r debug ext-storage pause-everything 1}
                    assert_error {*unknown subcommand*} {r debug ext-storage pause-foreground}
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
                } {} {needs:debug}

                test "Commands on in-memory keys still run while both sides are paused on $engine" {
                    r debug ext-storage pause-foreground 1
                    r debug ext-storage pause-background 1
                    r set k v
                    set got [r get k]
                    r debug ext-storage pause-foreground 0
                    r debug ext-storage pause-background 0
                    assert_equal v $got
                } {} {needs:debug}

                test "A restart while paused shuts down cleanly and comes back unpaused on $engine" {
                    r debug ext-storage pause-foreground 1
                    r debug ext-storage pause-background 1
                    restart_server 0 true false
                    verify_log_message 0 "*Background processing*paused by DEBUG*" 0
                    verify_log_message 0 "*ready to exit, bye bye*" 0
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
                    assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
                } {} {needs:debug external:skip}
            }
        }
    }
}

# A storage engine may finish a spill after DEBUG EXT-STORAGE SPILL returns, so
# this waits until each key's value is on flash.
proc wait_for_flash {args} {
    foreach key $args {
        wait_for_condition 100 50 {
            [string match {* storage_state:2 *} [r debug object $key fast]]
        } else {
            puts [r info ext_storage]
            puts [exec tail -n 20 < [srv 0 stdout]]
            fail "$key didn't reach flash"
        }
    }
}

proc sync_waits {} {
    return [getInfoProperty [r info ext_storage] ext_storage_total_num_sync_waits]
}

proc sync_wait_us {} {
    return [getInfoProperty [r info ext_storage] ext_storage_total_sync_wait_us]
}

proc flash_items {} {
    return [getInfoProperty [r info storage_engine] storage_engine_total_num_items]
}

proc items_fetched {} {
    return [getInfoProperty [r info ext_storage] ext_storage_total_num_items_fetched_from_storage]
}

# Waits until the storage engine holds at most $n records. FLUSHALL leaves
# records behind (#51), so callers pass the count taken before their spills.
proc wait_for_flash_items_at_most {n} {
    wait_for_condition 100 50 {
        [flash_items] <= $n
    } else {
        puts [r info storage_engine]
        puts [exec tail -n 20 < [srv 0 stdout]]
        fail "[flash_items] records are on flash, expected at most $n"
    }
}

# Waits up to $ms for a reply on a deferring client. Returns 1 when one arrived.
proc wait_for_reply {rd ms} {
    set fd [$rd channel]
    set ::wait_for_reply_state waiting
    fileevent $fd readable {set ::wait_for_reply_state ready}
    set timer [after $ms {set ::wait_for_reply_state timeout}]
    vwait ::wait_for_reply_state
    after cancel $timer
    fileevent $fd readable {}
    return [expr {$::wait_for_reply_state eq "ready"}]
}

# Reads one reply from a deferring client. Fails with the valkey server log
# when none arrives within 10 seconds, so the test of a wait that never ends
# fails instead of blocking on the read. The stuck script is ended first, so
# the tests that follow don't fail on BUSY. A valkey server that answers
# nothing is stopped.
proc read_bounded {rd} {
    if {![wait_for_reply $rd 10000]} {
        puts [exec tail -n 20 < [srv 0 stdout]]
        set killer [valkey [srv 0 host] [srv 0 port] 1 $::tls]
        $killer script kill
        if {![wait_for_reply $killer 1000]} { catch {exec kill -9 [srv 0 pid]} }
        $killer close
        $rd close
        fail "no reply within 10 seconds"
    }
    return [$rd read]
}

# Runs EVAL from its own client and returns its reply, read with a deadline.
proc eval_bounded {args} {
    set rd [valkey_deferring_client]
    $rd eval {*}$args
    catch {read_bounded $rd} result opts
    catch {$rd close}
    dict incr opts -level
    return -options $opts $result
}

proc keys_held {} {
    return [getInfoProperty [r info ext_storage] ext_storage_num_keys_held]
}

proc wait_for_keys_held {n} {
    wait_for_condition 50 100 {
        [keys_held] == $n
    } else {
        puts [r info ext_storage]
        puts [exec tail -n 20 < [srv 0 stdout]]
        fail "keys held is [keys_held], expected $n"
    }
}

# Pauses the storage engine and submits spills until the queue refuses one, so
# the next fetch has no slot. The pause stays on until the caller lifts it.
proc fill_storage_queue {} {
    r debug ext-storage pause-background 1
    set batch 0
    while {1} {
        set keys {}
        for {set i 0} {$i < 256} {incr i} {
            set k "fill:$batch:$i"
            r set $k [string repeat y 1000]
            lappend keys $k
        }
        if {[catch {r debug ext-storage spill {*}$keys} err]} {
            assert_match {*Spilling the key*failed*} $err
            break
        }
        incr batch
        assert {$batch < 100}
    }
}

# Runs a command in database $db, then selects db 9 again. Returns the reply.
proc in_db {db args} {
    r select $db
    catch {r {*}$args} reply opts
    r select 9
    return -options $opts $reply
}

# Sends GET $key from a new deferring client and waits until its fetch is on the
# deferred list. Returns the client.
proc start_deferred_get {key} {
    set rd [valkey_deferring_client]
    $rd get $key
    wait_for_condition 50 100 {
        [getInfoProperty [r info ext_storage] ext_storage_num_fetches_deferred] >= 1
    } else {
        fail "the fetch was not deferred"
    }
    return $rd
}

# A valkey server built without data tiering refuses to start with it enabled.
if {$tiering_built} {
  foreach engine {mock flashcache} {
    # The valkey server runs in its own directory, so the path is absolute.
    set path [file normalize [tmpdir ext-storage-$engine]]
    start_server [list tags {"ext-storage external:skip"} overrides [list ext-storage-enabled yes ext-storage-engine $engine ext-storage-path $path ext-storage-capacity 128mb save ""]] {
        test "The throttle is on by default ($engine)" {
            assert_equal yes [lindex [r config get ext-storage-throttle-enabled] 1]
        }

        if {$engine eq "flashcache"} {
            test "INFO storage_engine reports every FlashCache metric" {
                set info [r info storage_engine]
                foreach field {
                    total_num_items allocated_db_size_bytes total_num_requests_throttled
                    total_num_items_evicted total_num_disk_reads total_num_disk_writes
                    db_size_bytes active_db_size_bytes free_allocatable_db_size_bytes
                    db_used_over_allocatable_bytes pending_flush_bytes fc_used_memory_bytes
                    total_disk_read_bytes total_disk_write_bytes num_reads_in_flight
                    total_num_read_requests total_num_write_requests total_num_delete_requests
                    total_num_retryable_disk_errors total_num_unused_disk_reads
                    total_unused_disk_read_bytes total_num_partial_item_reads
                    total_partial_item_read_bytes total_num_optimized_deletes index_growing
                    total_num_index_growths total_evicted_bytes evicting_under_max_log_size
                    total_num_items_evicted_under_max_log_size gc_rate_bytes_per_sec
                    min_gc_rate_bytes_per_sec total_gc_num_disk_reads total_gc_read_bytes
                    total_gc_write_bytes total_gc_num_items_moved num_requests_queued
                } {
                    assert_match "*storage_engine_$field:*" $info
                }
                # Each latency histogram is one line with nine buckets.
                foreach histogram {disk_read_latency_usec disk_write_latency_usec} {
                    assert_match "*storage_engine_$histogram:0-100=*,100000-inf=*" $info
                    set line [lsearch -inline [split $info "\r\n"] "storage_engine_$histogram:*"]
                    assert_equal 9 [llength [split [lindex [split $line :] 1] ,]]
                }
            }
        }

        test "DEBUG EXT-STORAGE SPILL submits a key and refuses keys it can't spill ($engine)" {
            r set big [string repeat x 1000]
            r set small v
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            # A key already on flash stays there.
            assert_equal OK [r debug ext-storage spill big]
            assert_match {* storage_state:2 *} [r debug object big fast]
            # A short value is embedded in the key, so it can't be spilled.
            assert_error {*key 'small' can't be spilled*} {r debug ext-storage spill small}
            # No key, or a subcommand that doesn't exist.
            assert_error {*unknown subcommand*} {r debug ext-storage spill}
            assert_error {*unknown subcommand*} {r debug ext-storage nosuch}
        } {} {needs:debug}

        test "FLUSHALL with a held spill lifts the pauses and finishes ($engine)" {
            r flushall
            r set held [string repeat x 1000]
            r debug ext-storage pause-foreground 1
            r debug ext-storage pause-background 1
            assert_equal OK [r debug ext-storage spill held]
            assert_equal OK [r flushall]
            assert_equal 0 [r dbsize]
            assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
            assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
            verify_log_message 0 "*Lifting the DEBUG pause*to drain spills in flight*" 0
        } {} {needs:debug}

        test "A fetch that finds the queue full is deferred and the valkey server keeps serving ($engine)" {
            r flushall
            r set onflash [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill onflash]
            wait_for_flash onflash
            fill_storage_queue

            # A fetch now has no slot. The client waits, the main thread does not.
            set rd [start_deferred_get onflash]
            assert_equal PONG [r ping]
            assert_equal 1 [getInfoProperty [r info] blocked_clients]

            # Once the storage engine runs again, the fetch goes in and the client gets its value.
            r debug ext-storage pause-background 0
            assert_equal [string repeat x 1000] [$rd read]
            $rd close
            wait_for_condition 50 100 {
                [getInfoProperty [r info ext_storage] ext_storage_num_fetches_deferred] == 0
            } else {
                fail "the deferred fetch was not retried"
            }
            assert {[getInfoProperty [r info ext_storage] ext_storage_total_num_fetches_deferred] >= 1}
        } {} {needs:debug}

        test "FLUSHALL drops a deferred fetch and the client sees the key gone ($engine)" {
            r flushall
            r set onflash [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill onflash]
            wait_for_flash onflash
            fill_storage_queue
            set rd [start_deferred_get onflash]
            set fetched [getInfoProperty [r info ext_storage] ext_storage_total_num_items_fetched_from_storage]

            # The flush lifts the pause and empties the keyspace. The deferred fetch
            # finds its key gone, so it is dropped and the GET runs again on nothing.
            assert_equal OK [r flushall]
            assert_equal {} [$rd read]
            $rd close
            wait_for_condition 50 100 {
                [getInfoProperty [r info ext_storage] ext_storage_num_fetches_deferred] == 0
            } else {
                fail "the deferred fetch was not dropped"
            }
            assert_equal $fetched [getInfoProperty [r info ext_storage] ext_storage_total_num_items_fetched_from_storage]
            assert_equal 0 [getInfoProperty [r info] blocked_clients]
        } {} {needs:debug}

        test "DEBUG EXT-STORAGE SPILL submits several keys and stops at the first one that fails ($engine)" {
            r flushall
            r set a [string repeat x 1000]
            r set b [string repeat x 1000]
            r set c [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill a b]
            wait_for_flash a b
            # c is submitted before the missing key stops the command.
            assert_error {*No such key 'missing'*} {r debug ext-storage spill c missing}
            wait_for_flash c
        } {} {needs:debug}

        test "DEBUG EXT-STORAGE SPILL refuses more than 256 keys and submits none ($engine)" {
            r flushall
            set keys {}
            for {set i 0} {$i < 257} {incr i} {
                r set key:$i [string repeat x 1000]
                lappend keys key:$i
            }
            assert_error {*at most 256 keys*} {r debug ext-storage spill {*}$keys}
            assert_match {* storage_state:0 *} [r debug object key:0 fast]
            assert_equal OK [r debug ext-storage spill {*}[lrange $keys 0 255]]
            wait_for_condition 100 50 {
                [getInfoProperty [r info ext_storage] ext_storage_num_items_spilling_to_storage] == 0
            } else {
                puts [r info ext_storage]
                puts [exec tail -n 20 < [srv 0 stdout]]
                fail "spills didn't complete"
            }
            assert_match {* storage_state:2 *} [r debug object key:255 fast]
        } {} {needs:debug}

        # The mock storage engine finishes requests when they are polled, so only
        # FlashCache can leave a completion waiting while the event loop sleeps.
        if {$engine eq "flashcache"} {
            test "Spills and fetches on an idle server don't wait for serverCron, and the keep-awake timer stops" {
                r flushall
                set keys {}
                for {set i 0} {$i < 5} {incr i} {
                    r set key:$i [string repeat x 1000]
                    lappend keys key:$i
                }
                # At hz 1, a request that waits for serverCron takes about half a second.
                set hz [lindex [r config get hz] 1]
                r config set hz 1
                set wakeups [getInfoProperty [r info ext_storage] ext_storage_total_num_keep_awake_wakeups]
                assert_equal OK [r debug ext-storage spill {*}$keys]
                # Read once, since each command wakes the event loop and collects what finished.
                after 100
                set spilling [getInfoProperty [r info ext_storage] ext_storage_num_items_spilling_to_storage]
                set start [clock milliseconds]
                foreach key $keys {
                    assert_equal [string repeat x 1000] [r get $key]
                }
                set elapsed [expr {[clock milliseconds] - $start}]
                # With nothing in flight, a running timer would add about 500 cycles.
                set cycles [s eventloop_cycles]
                after 500
                set idle_cycles [expr {[s eventloop_cycles] - $cycles}]
                r config set hz $hz
                assert_equal 0 $spilling
                assert_lessthan $elapsed 500
                assert_morethan [getInfoProperty [r info ext_storage] ext_storage_total_num_keep_awake_wakeups] $wakeups
                assert_lessthan $idle_cycles 50
            } {} {needs:debug}
        }

        test "DEBUG commands that read a value fail on a key on flash ($engine)" {
            r flushall
            set str [string repeat x 1000]
            set elem [string repeat y 10000]
            set field [string repeat z 1000]
            r set str $str
            # Over list-max-listpack-size, so it's a quicklist.
            r rpush list $elem
            assert_encoding quicklist list
            # Over hash-max-listpack-value, so it's a hashtable.
            r hset hash f $field
            assert_encoding hashtable hash
            r set mem v
            set mem_digest [lindex [r debug digest-value mem] 0]
            assert_equal OK [r debug ext-storage spill str list hash]
            wait_for_flash str list hash

            assert_error {*value of 'str' isn't in memory*} {r debug sdslen str}
            assert_error {*value of 'str' isn't in memory*} {r debug listpack str}
            assert_error {*value of 'list' isn't in memory*} {r debug quicklist list}
            assert_error {*value of 'hash' isn't in memory*} {r debug htstats-key hash}
            assert_error {*value of 'list' isn't in memory*} {r debug digest-value mem list}
            assert_error {*value isn't in memory*} {r debug digest}
            # A key in memory still works.
            assert_equal $mem_digest [lindex [r debug digest-value mem] 0]
            assert_match {*val_sds_len:1*} [r debug sdslen mem]
            # The refused commands left the values intact.
            assert_equal $str [r get str]
            assert_equal [list $elem] [r lrange list 0 -1]
            assert_equal $field [r hget hash f]
        } {} {needs:debug}

        test "DEBUG OBJECT reports a key on flash without reading its value ($engine)" {
            r flushall
            # Over list-max-listpack-size, so it's a quicklist.
            r rpush list [string repeat x 10000]
            assert_encoding quicklist list
            assert_equal OK [r debug ext-storage spill list]
            wait_for_flash list
            set info [r debug object list]
            assert_match {* storage_state:2 *} $info
            assert_no_match {*serializedlength*} $info
            assert_no_match {*ql_nodes*} $info
        } {} {needs:debug}

        test "A command on a key on flash fetches it back into memory ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            r set mem v

            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            assert_equal $val [r get big]
            assert_match {* storage_state:0 *} [r debug object big fast]

            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            assert_equal 1001 [r append big y]
            assert_equal ${val}y [r get big]

            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            assert_equal [list v ${val}y] [r mget mem big]

            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            assert_equal 1 [r del big]
            assert_equal 0 [r exists big]
        } {} {needs:debug}

        test "EXEC fetches a queued key that spilled after it was queued ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            $rd append big y
            assert_equal QUEUED [$rd read]
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            $rd exec
            assert_equal 1001 [$rd read]
            assert_equal ${val}y [r get big]
            $rd close
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "A command queued in MULTI does not fetch its key ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            $rd get big
            assert_equal QUEUED [$rd read]
            assert_match {* storage_state:2 *} [r debug object big fast]
            $rd exec
            set got [$rd read]
            $rd close
            assert_equal [list $val] $got
        } {} {needs:debug}

        test "EXEC fetches keys from every database a queued SELECT uses ($engine)" {
            r flushall
            set va [string repeat a 1000]
            set vb [string repeat b 1000]
            r select 9
            r set a $va
            assert_equal OK [r debug ext-storage spill a]
            wait_for_flash a
            r select 10
            r set b $vb
            assert_equal OK [r debug ext-storage spill b]
            wait_for_flash b
            r select 9
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            foreach cmd {{get a} {select 10} {get b}} {
                $rd {*}$cmd
                assert_equal QUEUED [$rd read]
            }
            $rd exec
            set got [$rd read]
            $rd close
            assert_equal [list $va OK $vb] $got
        } {} {needs:debug singledb:skip}

        test "EXEC fetches a key from the database a queued SWAPDB moves it to ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r select 10
            r set k $val
            assert_equal OK [r debug ext-storage spill k]
            wait_for_flash k
            r select 9
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            foreach cmd {{swapdb 9 10} {get k}} {
                $rd {*}$cmd
                assert_equal QUEUED [$rd read]
            }
            $rd exec
            set got [$rd read]
            $rd close
            r swapdb 9 10
            assert_equal [list OK $val] $got
        } {} {needs:debug singledb:skip}

        # Invariant: a keyspace keeps its flash records through any chain of swaps.
        test "Keys on flash keep their values through a chain of SWAPDB ($engine)" {
            r flushall
            foreach db {9 10 11} {
                r select $db
                r set k [string repeat $db 500]
                assert_equal OK [r debug ext-storage spill k]
                wait_for_flash k
            }
            r swapdb 9 10
            r swapdb 10 11
            # db 9 now holds the old db 10, db 10 the old db 11, db 11 the old db 9.
            foreach {db from} {9 10 10 11 11 9} {
                assert_equal [string repeat $from 500] [in_db $db get k]
            }
        } {} {needs:debug singledb:skip}

        # Invariant: a spill goes to the keyspace the key is in when it spills.
        test "A key spilled after SWAPDB comes back after swapping back ($engine)" {
            r flushall
            r swapdb 9 10
            r set k [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill k]
            wait_for_flash k
            r swapdb 9 10
            assert_equal [string repeat x 1000] [in_db 10 get k]
        } {} {needs:debug singledb:skip}

        # Invariant: a spill in flight across SWAPDB lands with the keyspace it left.
        test "A spill in flight across SWAPDB is read back from the other database ($engine)" {
            r flushall
            r debug ext-storage pause-background 1
            r set k [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill k]
            r swapdb 9 10
            r debug ext-storage pause-background 0
            r select 10
            wait_for_flash k
            r select 9
            assert_equal [string repeat x 1000] [in_db 10 get k]
        } {} {needs:debug singledb:skip}

        # Invariant: a fetch waiting for a queue slot follows its key to the other database.
        test "A deferred fetch follows its key across SWAPDB ($engine)" {
            r flushall
            r set k [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill k]
            wait_for_flash k
            fill_storage_queue
            set rd [start_deferred_get k]
            r swapdb 9 10
            r debug ext-storage pause-background 0
            # The GET runs again in db 9, which no longer has k.
            assert_equal {} [$rd read]
            $rd close
            # The fetch was not dropped, so k is back in memory in db 10.
            assert_match {* storage_state:0 *} [in_db 10 debug object k fast]
            assert_equal [string repeat x 1000] [in_db 10 get k]
            assert_equal 0 [getInfoProperty [r info] blocked_clients]
        } {} {needs:debug singledb:skip}

        # Invariant: SWAPDB wakes no client. A client blocked across it wakes when
        # its fetch completes, then runs in its own database.
        test "A GET blocked on a fetch across SWAPDB reads the swapped-in key ($engine)" {
            r flushall
            r set k [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill k]
            wait_for_flash k
            in_db 10 set k new
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd get k
            wait_for_blocked_clients_count 1
            r swapdb 9 10
            # db 9 now has k in memory, but the client still waits for its fetch.
            assert_equal 1 [getInfoProperty [r info] blocked_clients]
            r debug ext-storage pause-foreground 0
            assert_equal new [$rd read]
            $rd close
            assert_equal [string repeat x 1000] [in_db 10 get k]
        } {} {needs:debug singledb:skip}

        # Invariant: a list client that SWAPDB wakes runs through the gate, so it fetches a
        # list on flash before it pops.
        test "BLPOP wakes on a list on flash that SWAPDB brings in ($engine)" {
            r flushall
            set val [string repeat x 1000]
            in_db 10 rpush l $val
            r select 10
            assert_equal OK [r debug ext-storage spill l]
            wait_for_flash l
            r select 9
            set rd [valkey_deferring_client]
            $rd blpop l 0
            wait_for_blocked_clients_count 1
            set fetched [items_fetched]
            r swapdb 9 10
            assert_equal [list l $val] [$rd read]
            $rd close
            assert {[items_fetched] > $fetched}
            assert_equal 0 [r exists l]
        } {} {needs:debug singledb:skip}

        # Invariant: MOVE and COPY fetch a destination on flash in the database they write
        # to before replacing it. COPY writes to its last DB clause.
        test "MOVE and COPY to another database fetch a destination on flash first ($engine)" {
            r flushall
            set base [flash_items]
            foreach {db cmd} {10 {move k 10 replace} 11 {copy k k db 11 replace} 12 {copy k k db 10 db 12 replace}} {
                in_db $db set k [string repeat d 1000]
                r select $db
                assert_equal OK [r debug ext-storage spill k]
                wait_for_flash k
                r select 9
                r set k [string repeat s 1000]
                set fetched [items_fetched]
                assert_equal 1 [r {*}$cmd]
                assert {[items_fetched] > $fetched}
                assert_match {* storage_state:0 *} [in_db $db debug object k fast]
                assert_equal [string repeat s 1000] [in_db $db get k]
            }
            # The replaced values left no record behind.
            wait_for_flash_items_at_most $base
        } {} {needs:debug singledb:skip}

        # Invariant: EXEC checks a MOVE destination in the database a queued SWAPDB moves it to.
        test "EXEC fetches a MOVE destination that a queued SWAPDB moves ($engine)" {
            r flushall
            set base [flash_items]
            in_db 10 set k [string repeat d 1000]
            r select 10
            assert_equal OK [r debug ext-storage spill k]
            wait_for_flash k
            r select 9
            r set k [string repeat s 1000]
            set fetched [items_fetched]
            r multi
            r swapdb 10 11
            r move k 11 replace
            assert_equal {OK 1} [r exec]
            assert {[items_fetched] > $fetched}
            assert_equal [string repeat s 1000] [in_db 11 get k]
            wait_for_flash_items_at_most $base
        } {} {needs:debug singledb:skip}

        test "A client waiting on a fetch holds all its keys in memory ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set mem $val
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd mget mem big
            wait_for_blocked_clients_count 1
            assert_equal 2 [keys_held]
            assert_error {*key 'mem' can't be spilled*} {r debug ext-storage spill mem}
            r debug ext-storage pause-foreground 0
            assert_equal [list $val $val] [$rd read]
            assert_equal 0 [keys_held]
            $rd close
            assert_equal OK [r debug ext-storage spill mem]
        } {} {needs:debug}

        test "A key two clients hold stays held until both let go ($engine)" {
            r flushall
            set val [string repeat x 1000]
            foreach k {mem b c} { r set $k $val }
            assert_equal OK [r debug ext-storage spill b c]
            wait_for_flash b c
            r debug ext-storage pause-foreground 1
            set rd1 [valkey_deferring_client]
            set rd2 [valkey_deferring_client]
            $rd1 mget mem b
            $rd2 mget mem c
            wait_for_blocked_clients_count 2
            assert_equal 3 [keys_held]
            $rd1 close
            wait_for_keys_held 2
            assert_error {*key 'mem' can't be spilled*} {r debug ext-storage spill mem}
            r debug ext-storage pause-foreground 0
            assert_equal [list $val $val] [$rd2 read]
            $rd2 close
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "EXEC returns nil when a watched key changes while it waits ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            r set w 1
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd watch w
            $rd read
            $rd multi
            $rd read
            $rd get big
            assert_equal QUEUED [$rd read]
            $rd exec
            wait_for_blocked_clients_count 1
            r set w 2
            r debug ext-storage pause-foreground 0
            assert_equal {} [$rd read]
            $rd close
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "A held key can be deleted while EXEC waits ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set mem $val
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            foreach cmd {{get mem} {get big}} {
                $rd {*}$cmd
                assert_equal QUEUED [$rd read]
            }
            $rd exec
            wait_for_blocked_clients_count 1
            assert_equal 1 [r del mem]
            r debug ext-storage pause-foreground 0
            assert_equal [list {} $val] [$rd read]
            $rd close
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "EXEC on keys in memory runs at once and holds nothing ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set mem $val
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            $rd get mem
            assert_equal QUEUED [$rd read]
            $rd exec
            set got [$rd read]
            $rd close
            r debug ext-storage pause-foreground 0
            assert_equal [list $val] $got
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "DISCARD does not fetch the queued keys ($engine)" {
            r flushall
            r set big [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            $rd get big
            assert_equal QUEUED [$rd read]
            $rd discard
            assert_equal OK [$rd read]
            $rd close
            assert_match {* storage_state:2 *} [r debug object big fast]
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "EVAL holds its declared keys alone and inside MULTI ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            set script {return server.call('get', KEYS[1])}
            foreach in_multi {0 1} {
                assert_equal OK [r debug ext-storage spill big]
                wait_for_flash big
                r debug ext-storage pause-foreground 1
                set rd [valkey_deferring_client]
                if {$in_multi} {
                    $rd multi
                    $rd read
                    $rd eval $script 1 big
                    assert_equal QUEUED [$rd read]
                    $rd exec
                } else {
                    $rd eval $script 1 big
                }
                wait_for_blocked_clients_count 1
                assert_equal 1 [keys_held]
                r debug ext-storage pause-foreground 0
                set got [$rd read]
                $rd close
                if {$in_multi} { assert_equal [list $val] $got } else { assert_equal $val $got }
                assert_equal 0 [keys_held]
            }
        } {} {needs:debug}

        test "A client paused after its fetch keeps its hold until it runs or goes away ($engine)" {
            r flushall
            r set big [string repeat x 1000]
            foreach close_client {0 1} {
                assert_equal OK [r debug ext-storage spill big]
                wait_for_flash big
                r debug ext-storage pause-foreground 1
                set rd [valkey_deferring_client]
                $rd append big y
                wait_for_blocked_clients_count 1
                # The pause holds the write back once the fetch finishes.
                r client pause 100000 WRITE
                set rc [catch {
                    r debug ext-storage pause-foreground 0
                    wait_for_condition 50 100 {
                        [string match {* storage_state:0 *} [r debug object big fast]]
                    } else {
                        puts [r info ext_storage]
                        puts [exec tail -n 20 < [srv 0 stdout]]
                        fail "big wasn't fetched"
                    }
                    assert_equal 1 [s blocked_clients]
                    assert_equal 1 [keys_held]
                    assert_error {*key 'big' can't be spilled*} {r debug ext-storage spill big}
                    set len [r strlen big]
                    if {$close_client} {
                        $rd close
                        wait_for_keys_held 0
                    }
                } err opts]
                # Unpaused before any failure is raised, so later tests are not stalled.
                r client unpause
                if {$rc} { return -options $opts $err }
                if {!$close_client} {
                    assert_equal [expr {$len + 1}] [$rd read]
                    $rd close
                }
                assert_equal 0 [keys_held]
            }
        } {} {needs:debug}

        test "A command that names a key twice holds and releases it cleanly ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd mget big big
            wait_for_blocked_clients_count 1
            assert_equal 1 [keys_held]
            r debug ext-storage pause-foreground 0
            set got [$rd read]
            $rd close
            assert_equal [list $val $val] $got
            assert_equal 0 [keys_held]
            assert_equal OK [r debug ext-storage spill big]
        } {} {needs:debug}

        test "EXEC holds more keys than fit the stack buffer ($engine)" {
            r flushall
            set val [string repeat x 1000]
            set keys {}
            for {set i 0} {$i < 40} {incr i} {
                r set k:$i $val
                lappend keys k:$i
            }
            assert_equal OK [r debug ext-storage spill {*}$keys]
            wait_for_flash {*}$keys
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd multi
            $rd read
            foreach k $keys {
                $rd get $k
                assert_equal QUEUED [$rd read]
            }
            $rd exec
            wait_for_blocked_clients_count 1
            assert_equal 40 [keys_held]
            r debug ext-storage pause-foreground 0
            set got [$rd read]
            $rd close
            assert_equal 40 [llength $got]
            assert_equal $val [lindex $got 39]
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        test "A client waiting for stream data after its fetch holds nothing ($engine)" {
            r flushall
            r xadd s 1-1 f [string repeat x 1000]
            foreach block {0 100} {
                assert_equal OK [r debug ext-storage spill s]
                wait_for_flash s
                set rd [valkey_deferring_client]
                $rd xread block $block streams s $
                wait_for_condition 50 100 {
                    [string match {* storage_state:0 *} [r debug object s fast]]
                } else {
                    puts [r info ext_storage]
                    puts [exec tail -n 20 < [srv 0 stdout]]
                    fail "s wasn't fetched"
                }
                if {$block == 0} {
                    wait_for_blocked_clients_count 1
                    assert_equal 0 [keys_held]
                    r xadd s * f v
                    assert_equal 1 [llength [$rd read]]
                } else {
                    assert_equal {} [$rd read]
                }
                $rd close
                assert_equal 0 [keys_held]
            }
        } {} {needs:debug}

        test "EXEC rejected by ACL after its fetch releases its keys ($engine)" {
            r flushall
            r set big [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            r acl setuser holder on >pass +@all ~*
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd auth holder pass
            $rd read
            $rd multi
            $rd read
            $rd get big
            assert_equal QUEUED [$rd read]
            $rd exec
            wait_for_blocked_clients_count 1
            r acl setuser holder -exec
            r debug ext-storage pause-foreground 0
            catch {$rd read} err
            $rd close
            r acl deluser holder
            assert_match {*NOPERM*} $err
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        # Invariant: a script command on an undeclared key on flash runs on its fetched
        # value, and a DEL or SET leaves no record behind.
        test "A script reads, changes, deletes and overwrites undeclared keys on flash ($engine)" {
            r flushall
            set base [flash_items]
            set val [string repeat x 1000]
            r set big $val
            r hset h f $val
            r set a $val
            r set b $val
            assert_equal OK [r debug ext-storage spill big h a b]
            wait_for_flash big h a b
            set before [sync_waits]
            set script {
                local got = server.call('get', 'big')
                local len = server.call('append', 'big', 'y')
                local field = server.call('hget', 'h', 'f')
                local deleted = server.call('del', 'a')
                server.call('set', 'b', 'new')
                return {got, len, field, deleted}
            }
            assert_equal [list $val 1001 $val 1] [r eval $script 0]
            assert_equal ${val}y [r get big]
            assert_equal 0 [r exists a]
            assert_equal new [r get b]
            # One wait per command on a key not in memory. The APPEND finds big in memory.
            assert_equal [expr {$before + 4}] [sync_waits]
            wait_for_flash_items_at_most $base
        } {} {needs:debug}

        # Invariant: a script waits for a fetch another client started, and both get the
        # value. A script that can turn busy keeps a DEBUG pause until it is busy. With
        # no busy threshold the pause is lifted at once.
        test "A script waits for an undeclared key whose fetch is in flight ($engine)" {
            set val [string repeat x 1000]
            foreach threshold {0 50} {
                r flushall
                r set big $val
                assert_equal OK [r debug ext-storage spill big]
                wait_for_flash big
                r debug ext-storage pause-foreground 1
                set rd [valkey_deferring_client]
                $rd get big
                wait_for_blocked_clients_count 1
                set waited [sync_wait_us]
                with_config busy-reply-threshold $threshold {
                    assert_equal 1001 [eval_bounded {return server.call('append', 'big', 'y')} 0]
                }
                assert_equal ${val}y [$rd read]
                $rd close
                assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_foreground_paused]
                # The wait lasts at least about the busy threshold.
                assert {[sync_wait_us] - $waited >= $threshold * 900}
            }
            verify_log_message 0 "*Lifting the DEBUG pause*to finish a sync wait*" 0
        } {} {needs:debug}

        # Invariant: a script waits for a spill in flight to finish, then fetches the key
        # back, rather than using the copy still in memory. A DEL does the same, so no
        # record is left behind.
        test "A script waits for undeclared keys that are spilling ($engine)" {
            r flushall
            set base [flash_items]
            set val [string repeat x 1000]
            r set big $val
            r set gone $val
            r debug ext-storage pause-background 1
            assert_equal OK [r debug ext-storage spill big gone]
            assert_match {* storage_state:1 *} [r debug object gone fast]
            set fetched [getInfoProperty [r info ext_storage] ext_storage_total_num_items_fetched_from_storage]
            with_config busy-reply-threshold 50 {
                assert_equal [list 1 $val] \
                    [eval_bounded {return {server.call('del', 'gone'), server.call('get', 'big')}} 0]
            }
            assert_equal [expr {$fetched + 2}] \
                [getInfoProperty [r info ext_storage] ext_storage_total_num_items_fetched_from_storage]
            assert_equal 0 [r exists gone]
            assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
            assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_num_items_spilling_to_storage]
            wait_for_flash_items_at_most $base
        } {} {needs:debug}

        # Invariant: a script whose fetch finds the queue full waits until it is submitted.
        test "A script waits for an undeclared key whose fetch is deferred ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            fill_storage_queue
            set deferred [getInfoProperty [r info ext_storage] ext_storage_total_num_fetches_deferred]
            with_config busy-reply-threshold 50 {
                assert_equal $val [eval_bounded {return server.call('get', 'big')} 0]
            }
            assert {[getInfoProperty [r info ext_storage] ext_storage_total_num_fetches_deferred] > $deferred}
            assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_num_fetches_deferred]
        } {} {needs:debug}

        # Invariant: a sync wait handles every completion it polls, including other keys',
        # so nothing is parked for later. The mock completes in submission order, so a's
        # fetch is done once b's is.
        if {$engine eq "mock"} {
            test "A script's wait handles the completions of other keys ($engine)" {
                r flushall
                set val [string repeat x 1000]
                r set a $val
                r set b $val
                assert_equal OK [r debug ext-storage spill a b]
                wait_for_flash a b
                r debug ext-storage pause-foreground 1
                set rd [valkey_deferring_client]
                $rd get a
                wait_for_blocked_clients_count 1
                set script {
                    local got = server.call('get', 'b')
                    return {got, server.call('info', 'ext_storage')}
                }
                set res [with_config busy-reply-threshold 50 {eval_bounded $script 0}]
                set got [$rd read]
                $rd close
                assert_equal $val [lindex $res 0]
                assert_equal 0 [getInfoProperty [lindex $res 1] ext_storage_num_items_fetching_from_storage]
                assert_equal $val $got
            } {} {needs:debug}
        }

        # Invariant: a script stalled on the storage engine turns busy like any slow
        # script, so other clients get BUSY instead of hanging.
        test "A script stalled on the storage engine answers BUSY to other clients ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            with_config busy-reply-threshold 500 {
                r debug ext-storage pause-background 1
                set rd [valkey_deferring_client]
                $rd eval {return server.call('get', 'big')} 0
                # PONG means the script has not started yet.
                wait_for_condition 100 10 {
                    [catch {r ping} err] && [string match {*BUSY*} $err]
                } else {
                    fail "no BUSY reply while the script waited"
                }
                set got [$rd read]
                $rd close
            }
            assert_equal $val $got
            assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
        } {} {needs:debug}

        # Invariant: a kill ends a script stalled on the storage engine. A script whose
        # first write is still waiting has written nothing, so it can be killed too. A
        # killed script that catches the error with pcall still ends with the kill
        # error, and one that catches it twice runs no later command.
        test "SCRIPT KILL and FUNCTION KILL end a script stalled on the storage engine ($engine)" {
            set val [string repeat x 1000]
            r function load replace {#!lua name=dtlib
                server.register_function('dtappend', function(keys, args)
                    return server.call('append', args[1], 'y') end)
            }
            set cases {
                script {pcall(server.call, 'get', 'big') return 'continued'}
                script {pcall(function() pcall(server.call, 'get', 'big') end) server.call('set', 'after', '1') return 'done'}
                script {return server.call('append', 'big', 'y')}
                function {}
            }
            with_cleanup {
                foreach {how script} $cases {
                    r flushall
                    r set big $val
                    assert_equal OK [r debug ext-storage spill big]
                    wait_for_flash big
                    r config resetstat
                    with_config busy-reply-threshold 500 {
                        r debug ext-storage pause-background 1
                        set rd [valkey_deferring_client]
                        if {$how eq "function"} {
                            $rd fcall dtappend 0 big
                        } else {
                            $rd eval $script 0
                        }
                        # NOTBUSY means the script has not started yet.
                        wait_for_condition 100 10 {
                            ![catch {r $how kill}]
                        } else {
                            fail "$how kill never reached the script"
                        }
                        catch {$rd read} err
                        $rd close
                    }
                    r debug ext-storage pause-background 0
                    assert_match "*Script killed by user with [string toupper $how] KILL*" $err
                    assert_equal 0 [r exists after]
                    assert_equal $val [r get big]
                    # The kill is not counted as a rejected GET.
                    assert_match {*rejected_calls=0,*} [cmdrstat get r]
                }
            } {
                catch {r debug ext-storage pause-background 0}
                catch {r function delete dtlib}
            }
        } {} {needs:debug}

        # Invariant: the wait comes after the ACL check and before the script-mode
        # checks. A command refused by ACL fetches nothing. A write refused in a
        # read-only script is fetched first and then refused.
        test "A script command refused by ACL leaves its key on flash ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            r acl setuser noget on >pass +@all -get ~*
            set rd [valkey_client]
            $rd auth noget pass
            catch {$rd eval {return server.call('get', 'big')} 0} err
            $rd close
            r acl deluser noget
            assert_match {*ACL failure in script*no permissions to run the 'get' command*} $err
            assert_match {* storage_state:2 *} [r debug object big fast]
            assert_error {*Write commands are not allowed from read-only scripts*} {
                r eval_ro {return server.call('append', 'big', 'y')} 0
            }
            assert_match {* storage_state:0 *} [r debug object big fast]
            assert_equal $val [r get big]
        } {} {needs:debug}

        # Invariant: a forked debug session has no storage engine threads, so a command
        # on an undeclared key on flash gets an error there instead of waiting forever.
        test "A forked debug session gets an error for an undeclared key on flash ($engine)" {
            r flushall
            r set big [string repeat x 1000]
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            set rd [valkey_deferring_client]
            $rd script debug yes
            assert_equal OK [$rd read]
            $rd eval {return server.pcall('get', 'big')} 0
            read_bounded $rd
            $rd c
            assert_match {*endsession*} [read_bounded $rd]
            # The reply of the script itself follows the session.
            catch {read_bounded $rd} err
            catch {$rd close}
            assert_match {*can't be read in a forked process*} $err
        } {} {needs:debug}

        # Invariant: a script reaches an undeclared key on flash in the database it
        # selected, and when it runs inside MULTI.
        test "A script fetches undeclared keys after SELECT and inside MULTI ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            r select 10
            r set big10 $val
            assert_equal OK [r debug ext-storage spill big10]
            r select 9
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            assert_equal $val [r eval {server.call('select', 10) return server.call('get', 'big10')} 0]
            r select 10
            set state [r debug object big10 fast]
            r select 9
            assert_match {* storage_state:0 *} $state
            r multi
            r eval {return server.call('append', 'big', 'y')} 0
            assert_equal [list 1001] [r exec]
        } {} {needs:debug}

        # Invariant: a script's sync wait reads keys through the SWAPDB map and
        # fetches a MOVE destination on flash in the other database.
        test "A script reads and moves keys on flash after its own SWAPDB ($engine)" {
            r flushall
            set base [flash_items]
            set ten [string repeat t 1000]
            set jval [string repeat j 1000]
            in_db 10 set k $ten
            in_db 10 set j $jval
            in_db 11 set j [string repeat o 1000]
            r select 10
            assert_equal OK [r debug ext-storage spill k]
            wait_for_flash k
            r select 11
            assert_equal OK [r debug ext-storage spill j]
            wait_for_flash j
            r select 9
            set script {
                server.call('swapdb', 9, 10)
                local got = server.call('get', 'k')
                local moved = server.call('move', 'j', 11, 'replace')
                server.call('swapdb', 9, 10)
                return {got, moved}
            }
            assert_equal [list $ten 1] [r eval $script 0]
            assert_match {* storage_state:0 *} [in_db 11 debug object j fast]
            assert_equal $jval [in_db 11 get j]
            assert_equal $ten [in_db 10 get k]
            # The replaced value on flash left no record behind.
            wait_for_flash_items_at_most $base
        } {} {needs:debug singledb:skip}

        # Invariant: a script waits only for keys not in memory. Declared keys are fetched by
        # the gate before it runs.
        test "A script does not wait for declared keys or keys in memory ($engine)" {
            r flushall
            set val [string repeat x 1000]
            r set big $val
            r set mem $val
            assert_equal OK [r debug ext-storage spill big]
            wait_for_flash big
            set before [sync_waits]
            assert_equal $val [r eval {return server.call('get', KEYS[1])} 1 big]
            assert_equal $val [r eval {return server.call('get', 'mem')} 0]
            assert_equal {} [r eval {return server.call('get', 'missing')} 0]
            assert_equal $before [sync_waits]
        } {} {needs:debug}

        # Active defrag needs the jemalloc the source distribution ships, as in memefficiency.tcl.
        if {[string match {*jemalloc*} [s mem_allocator]] && [r debug mallctl arenas.page] <= 8192} {
            test "Active defrag skips keys on flash ($engine)" {
                r flushall
                for {set i 0} {$i < 100} {incr i} {
                    r set key:$i [string repeat x 1000]
                    r rpush list:$i [string repeat x 1000]
                    assert_equal OK [r debug ext-storage spill key:$i]
                    assert_equal OK [r debug ext-storage spill list:$i]
                    # Keys in memory, so the scan visibly makes progress.
                    r set mem:$i [string repeat x 1000]
                }
                for {set i 0} {$i < 100} {incr i} {
                    wait_for_flash key:$i list:$i
                }
                set visited [expr {[s active_defrag_key_hits] + [s active_defrag_key_misses]}]
                r config set active-defrag-ignore-bytes 1
                r config set active-defrag-threshold-lower 0
                r config set activedefrag yes
                # Wait for a full pass, which visits every key in memory. Keys on
                # flash are skipped and not counted.
                wait_for_condition 100 50 {
                    [s active_defrag_key_hits] + [s active_defrag_key_misses] - $visited >= 100
                } else {
                    r config set activedefrag no
                    puts [r info ext_storage]
                    puts [exec tail -n 20 < [srv 0 stdout]]
                    fail "active defrag didn't run"
                }
                r config set activedefrag no
                assert_equal PONG [r ping]
                assert_match {* storage_state:2 *} [r debug object list:0 fast]
                # Defrag left the values intact, on flash and in memory.
                assert_equal [string repeat x 1000] [r get key:0]
                assert_equal [string repeat x 1000] [r get mem:0]
            } {} {needs:debug}
        }
    }
    file delete -force $path
  }
}

proc spilled_keys {{level 0}} {
    return [getInfoProperty [r $level info ext_storage] ext_storage_total_num_items_spilled_to_storage]
}

# The memory spilling compares with maxmemory: used memory without replica and
# AOF buffers. A full INFO counts its own partly built reply, so this reads
# INFO memory, whose section comes first.
proc counted_memory {{level 0}} {
    set info [r $level info memory]
    return [expr {[getInfoProperty $info used_memory] - [getInfoProperty $info mem_not_counted_for_evict]}]
}

# Prints the storage state and the end of the log of valkey server 'level',
# then fails.
proc fail_with_state {msg {level 0}} {
    puts [r $level info ext_storage]
    puts [exec tail -n 20 < [srv $level stdout]]
    fail $msg
}

# Waits until no spill is in flight on valkey server 'level'.
proc wait_for_no_spills {{level 0}} {
    wait_for_condition 100 50 {
        [getInfoProperty [r $level info ext_storage] ext_storage_num_items_spilling_to_storage] == 0
    } else {
        fail_with_state "spills are still in flight" $level
    }
}

proc throttle_info {field} {
    return [getInfoProperty [r info throttling] ext_storage_throttle_$field]
}

# Puts 300 keys on flash and leaves 100 in memory, with nothing left to spill.
proc mostly_on_flash {} {
    r flushall
    r config set maxmemory 0
    set val [string repeat x 1000]
    for {set i 0} {$i < 300} {incr i} {
        r set flash:$i $val
    }
    # A hash with a field TTL can't be spilled.
    for {set i 0} {$i < 100} {incr i} {
        r hset mem:$i f $val
        r hexpire mem:$i 100000 FIELDS 1 f
    }
    # Far below what is in use, so every spillable key spills, and
    # noeviction keeps eviction from taking any. Sampling every key
    # keeps the last few from waiting on unlucky samples.
    set before [spilled_keys]
    r config set maxmemory-samples 64
    r config set maxmemory-policy noeviction
    r config set maxmemory 1
    wait_for_condition 100 100 {
        [spilled_keys] - $before >= 300 &&
        [getInfoProperty [r info ext_storage] ext_storage_num_items_spilling_to_storage] == 0
    } else {
        fail_with_state "the strings weren't all spilled"
    }
    r config set maxmemory 0
    r config set maxmemory-samples 5
    r config resetstat
}

# A server built without data tiering refuses to start with it enabled.
if {$tiering_built} {
  foreach engine {mock flashcache} {
    # The valkey server runs in its own directory, so the paths are absolute.
    # The throttle starts off here, since its tests change one percent at a time.
    set path [file normalize [tmpdir ext-storage-$engine]]
    start_server [list tags {"ext-storage external:skip"} overrides [list ext-storage-enabled yes ext-storage-engine $engine ext-storage-path $path ext-storage-capacity 128mb ext-storage-throttle-enabled no save ""]] {
        test "Keys over maxmemory are spilled instead of evicted ($engine)" {
            r config set maxmemory-policy allkeys-lru
            set val [string repeat x 1000]
            for {set i 0} {$i < 2000} {incr i} {
                r set key:$i $val
            }
            r config set maxmemory [expr {[s used_memory] * 19 / 20}]
            for {set i 0} {$i < 200} {incr i} {
                r set new:$i $val
            }
            wait_for_condition 50 100 {
                [counted_memory] <= [s maxmemory]
            } else {
                fail_with_state "used_memory didn't drop below maxmemory"
            }
            assert_morethan [spilled_keys] 0
            assert_equal 0 [s evicted_keys]
            r config set maxmemory 0
            # A batch of keys waits for its fetches once. TODO(#136): over 256
            # fetches at once fill the storage engine's queue.
            set keys {}
            for {set i 0} {$i < 2000} {incr i} {
                lappend keys key:$i
            }
            for {set i 0} {$i < 200} {incr i} {
                lappend keys new:$i
            }
            for {set i 0} {$i < [llength $keys]} {incr i 200} {
                foreach value [r mget {*}[lrange $keys $i [expr {$i + 199}]]] {
                    assert_equal $val $value
                }
            }
        }

        # Eviction skips keys on flash, so it gives up rather than resample
        # forever once nothing in memory can be evicted.
        test "Writes fail with OOM once nothing can be spilled or evicted ($engine)" {
            r config set maxmemory 1
            set err {}
            for {set i 0} {$i < 1000} {incr i} {
                if {[catch {r set small:$i v} err]} break
            }
            assert_match {OOM*} $err
            r config set maxmemory 0
        }

        test "Spilled hashes and lists can be deleted and overwritten ($engine)" {
            r flushall
            r config set maxmemory 0
            set val [string repeat x 100]
            for {set i 0} {$i < 100} {incr i} {
                r hset small_hash:$i f $val
                r rpush list:$i $val $val
                # Over hash-max-listpack-entries, so it's a hashtable.
                for {set f 0} {$f < 130} {incr f} {
                    lappend fields f$f $val
                }
                r hset big_hash:$i {*}$fields
                unset fields
            }
            r config set maxmemory [expr {[s used_memory] * 19 / 20}]
            r set trigger $val
            wait_for_condition 50 100 {
                [counted_memory] <= [s maxmemory]
            } else {
                fail_with_state "used_memory didn't drop below maxmemory"
            }
            r config set maxmemory 0
            set on_flash 0
            for {set i 0} {$i < 100} {incr i} {
                foreach key [list small_hash:$i big_hash:$i list:$i] {
                    if {![string match {* storage_state:0 *} [r debug object $key fast]]} {
                        incr on_flash
                    }
                }
            }
            assert_morethan $on_flash 0
            for {set i 0} {$i < 100} {incr i} {
                r del small_hash:$i big_hash:$i
                r set list:$i v
            }
            assert_equal 101 [r dbsize]
            assert_equal 0 [r exists small_hash:0 big_hash:0]
            assert_equal v [r get list:0]
        } {} {needs:debug}

        test "Keys over maxmemory are spilled under noeviction ($engine)" {
            r flushall
            r config set maxmemory 0
            r config set maxmemory-policy noeviction
            r config resetstat
            set val [string repeat x 1000]
            for {set i 0} {$i < 1000} {incr i} {
                r set key:$i $val
            }
            set before [spilled_keys]
            r config set maxmemory [expr {[s used_memory] * 19 / 20}]
            catch {r set trigger v}
            wait_for_condition 50 100 {
                [spilled_keys] > $before
            } else {
                fail_with_state "no key was spilled"
            }
            assert_equal 0 [s evicted_keys]
            r config set maxmemory 0
            r config set maxmemory-policy allkeys-lru
        }

        # Once the mean is known, a small deficit spills a few keys, not 64.
        test "Spills only what the deficit needs ($engine)" {
            r flushall
            r config set maxmemory 0
            set val [string repeat x 1000]
            for {set i 0} {$i < 2000} {incr i} {
                r set key:$i $val
            }
            # The first spills size the mean.
            r config set maxmemory [expr {[s used_memory] - 50000}]
            r set trigger v
            wait_for_no_spills
            wait_for_condition 50 100 {
                [counted_memory] <= [s maxmemory]
            } else {
                fail_with_state "used_memory didn't drop below maxmemory"
            }
            # About 10 values cover a 10 KB deficit. The bound leaves room for
            # values freed in the background.
            set before [spilled_keys]
            r config set maxmemory [expr {[s used_memory] - 10000}]
            r set trigger v
            wait_for_no_spills
            set spilled [expr {[spilled_keys] - $before}]
            assert_morethan $spilled 0
            assert_lessthan_equal $spilled 30
            r config set maxmemory 0
        }

        # One sample can land only on keys already on flash. Selection samples
        # again, so writes go on while spillable keys remain.
        test "Writes don't fail with OOM while most keys are on flash ($engine)" {
            r flushall
            r config set maxmemory 0
            set val [string repeat x 1000]
            set keys {}
            for {set i 0} {$i < 2000} {incr i} {
                r set key:$i $val
                if {$i < 1500} { lappend keys key:$i }
            }
            for {set i 0} {$i < 1500} {incr i 200} {
                r debug ext-storage spill {*}[lrange $keys $i [expr {$i + 199}]]
                wait_for_no_spills
            }
            r config set maxmemory [expr {[s used_memory] - 20000}]
            for {set i 0} {$i < 300} {incr i} {
                r set new:$i $val
            }
            r config set maxmemory 0
            assert_equal 0 [s evicted_keys]
        } {} {needs:debug}

        test "MGET of many keys on flash finishes while memory is over maxmemory ($engine)" {
            set policy [lindex [r config get maxmemory-policy] 1]
            mostly_on_flash
            set keys {}
            for {set i 0} {$i < 300} {incr i} { lappend keys flash:$i }
            # Every fetched value pushes memory further over maxmemory, so the
            # spill rounds look for keys to spill while MGET waits.
            r config set maxmemory [expr {[s used_memory] - 20000}]
            set got [r mget {*}$keys]
            r config set maxmemory 0
            r config set maxmemory-policy $policy
            assert_equal 300 [llength $got]
            assert_equal [string repeat x 1000] [lindex $got 299]
            assert_equal 0 [keys_held]
        } {} {needs:debug}

        # Invariant: no spill starts while a script runs, so a key it fetched stays in memory
        # until it returns, even far over maxmemory.
        test "A script reading many keys on flash over maxmemory spills nothing until it returns ($engine)" {
            set policy [lindex [r config get maxmemory-policy] 1]
            mostly_on_flash
            r config set maxmemory [expr {[s used_memory] - 20000}]
            set script {
                local first = server.call('info', 'ext_storage')
                local len = 0
                for i = 0, 299 do
                    len = len + string.len(server.call('get', 'flash:' .. i))
                end
                return {first, server.call('info', 'ext_storage'), len}
            }
            set res [r eval $script 0]
            r config set maxmemory 0
            r config set maxmemory-policy $policy
            # Spills started = spilled + still spilling. A spill already in flight may finish
            # during the script, which moves one count to the other.
            set started {}
            foreach info [lrange $res 0 1] {
                lappend started [expr {[getInfoProperty $info ext_storage_total_num_items_spilled_to_storage] +
                                       [getInfoProperty $info ext_storage_num_items_spilling_to_storage]}]
            }
            assert_equal [lindex $started 0] [lindex $started 1]
            assert_equal 300000 [lindex $res 2]
        } {} {needs:debug}

        # TODO(#143): test that a sustained write load keeps spilling without
        # OOM once writes are throttled. Without throttling, writes can outpace
        # spills under load and reach the OOM cap.

        # The mean of 200 byte and 50 KB values fits neither, but used memory
        # still comes back under maxmemory and no write is refused.
        test "Values of mixed sizes are spilled under maxmemory without OOM ($engine)" {
            r flushall
            r config set maxmemory 0
            set small [string repeat x 200]
            set big [string repeat x 50000]
            for {set i 0} {$i < 500} {incr i} {
                r set key:$i [expr {$i % 10 == 0 ? $big : $small}]
            }
            r config set maxmemory [expr {[s used_memory] * 9 / 10}]
            for {set i 0} {$i < 300} {incr i} {
                r set new:$i [expr {$i % 10 == 0 ? $big : $small}]
            }
            wait_for_no_spills
            wait_for_condition 50 100 {
                [counted_memory] <= [s maxmemory]
            } else {
                fail_with_state "used_memory didn't drop below maxmemory"
            }
            assert_equal 0 [s evicted_keys]
            r config set maxmemory 0
        }

        test "Keys on flash can be flushed ($engine)" {
            mostly_on_flash
            r flushall
            assert_equal 0 [r dbsize]
            r set key v
            assert_equal v [r get key]
            # Saving a key on flash crashes, so this also shows none is left.
            assert_equal OK [r save]
        } {} {needs:save}

        test "ext-storage-spill-policy must agree with an LRU or LFU maxmemory-policy ($engine)" {
            r config set maxmemory-policy allkeys-lru
            assert_error {*must match*} {r config set ext-storage-spill-policy allkeys-lfu}
            assert_error {*must match*} {r config set maxmemory-policy allkeys-lfu}
            r config set maxmemory-policy allkeys-lfu ext-storage-spill-policy allkeys-lfu
            r config set maxmemory-policy noeviction
            r config set ext-storage-spill-policy allkeys-lru
            r config set maxmemory-policy allkeys-lru
        }

        test "OBJECT FREQ and RDB follow an LFU spill policy under noeviction ($engine)" {
            r flushall
            r config set maxmemory-policy noeviction ext-storage-spill-policy allkeys-lfu
            r config set lfu-log-factor 0
            r set key v
            for {set i 0} {$i < 20} {incr i} { r get key }
            set freq [r object freq key]
            assert_morethan $freq 20
            assert_error {*idle time not tracked*} {r object idletime key}
            r debug reload
            assert_equal $freq [r object freq key]
            r config set lfu-log-factor 10
            r config set maxmemory-policy allkeys-lru ext-storage-spill-policy allkeys-lru
        } {OK} {needs:debug}

        foreach policy {allkeys-random allkeys-lru allkeys-lfu} {
            test "Writes fail with OOM instead of evicting under $policy ($engine)" {
                mostly_on_flash
                # An LFU maxmemory-policy needs spilling to rank by LFU too.
                set spill_policy [expr {$policy eq "allkeys-lfu" ? "allkeys-lfu" : "allkeys-lru"}]
                r config set maxmemory-policy $policy ext-storage-spill-policy $spill_policy
                # Nothing is left to spill, and memory is 130% of maxmemory, so the write is refused.
                r config set maxmemory [expr {[s used_memory] * 100 / 130}]
                assert_error {OOM*} {r set trigger v}
                r config set maxmemory 0
                r config set maxmemory-policy allkeys-lru ext-storage-spill-policy allkeys-lru
                assert_equal 0 [s evicted_keys]
                assert_equal 400 [r dbsize]
                assert_equal [string repeat x 1000] [r get flash:0]
            }
        }

        test "Writes succeed below 120% of maxmemory while nothing is left to spill ($engine)" {
            mostly_on_flash
            r config set maxmemory-policy allkeys-lru ext-storage-spill-policy allkeys-lru
            set misses [getInfoProperty [r info ext_storage] ext_storage_total_num_spill_candidate_misses]
            set keys [r dbsize]
            r config set maxmemory [expr {[s used_memory] * 100 / 110}]
            assert_equal OK [r set trigger v]
            assert_morethan [getInfoProperty [r info ext_storage] ext_storage_total_num_spill_candidate_misses] $misses
            r config set maxmemory 0
            assert_equal 0 [s evicted_keys]
            assert_equal [expr {$keys + 1}] [r dbsize]
        }

        test "The throttle slows commands in proportion to used memory past maxmemory ($engine)" {
            r flushall
            # A hash with a field TTL can't be spilled, so used memory stays put.
            set val [string repeat x 1000]
            for {set i 0} {$i < 2000} {incr i} {
                r hset mem:$i f $val
                r hexpire mem:$i 100000 FIELDS 1 f
            }
            r set flashed $val
            r set deleted $val
            r debug ext-storage spill flashed deleted
            wait_for_flash flashed deleted
            set used [s used_memory]
            # The percents must keep measure <= start < max while the throttle is on.
            r config set ext-storage-throttle-max-percent 104
            assert_error {*must keep*} {r config set ext-storage-throttle-enabled yes}
            r config set ext-storage-throttle-max-percent 120
            r config set ext-storage-throttle-enabled yes
            assert_error {*must keep*} {r config set ext-storage-throttle-measure-percent 110}
            # By default throttling starts at 105% and is full at 120%.
            foreach {percent min max} {112 0.3 0.7 125 1 1 50 0 0} {
                r config set maxmemory [expr {$used * 100 / $percent}]
                wait_for_condition 50 100 {
                    [throttle_info fraction] >= $min && [throttle_info fraction] <= $max
                } else {
                    fail_with_state "the throttle fraction at $percent% wasn't between $min and $max"
                }
            }

            # Past the max percent a read of a value on flash is held until
            # memory falls back. A read of a value in memory isn't.
            r config set maxmemory [expr {$used * 100 / 125}]
            wait_for_condition 50 100 {
                [throttle_info fraction] == 1
            } else {
                fail_with_state "the throttle didn't reach a full stop"
            }
            assert_equal $val [r hget mem:0 f]
            # Deleting a value on flash frees memory, so it isn't held.
            set rd [valkey_deferring_client]
            $rd del deleted
            after 300
            assert_equal 0 [throttle_info queued_clients]
            assert_equal 1 [$rd read]
            $rd get flashed
            wait_for_condition 50 100 {
                [throttle_info queued_clients] == 1
            } else {
                fail_with_state "the read wasn't held"
            }
            r config set maxmemory [expr {$used * 2}]
            assert_equal $val [$rd read]

            # Disabling the throttle releases held clients.
            r debug ext-storage spill flashed
            wait_for_flash flashed
            r config set maxmemory [expr {$used * 100 / 125}]
            wait_for_condition 50 100 {
                [throttle_info fraction] == 1
            } else {
                fail_with_state "the throttle didn't reach a full stop again"
            }
            $rd get flashed
            wait_for_condition 50 100 {
                [throttle_info queued_clients] == 1
            } else {
                fail_with_state "the read wasn't held again"
            }
            r config set ext-storage-throttle-enabled no
            assert_equal $val [$rd read]
            $rd close
            r config set maxmemory 0
            r flushall
        } {OK} {needs:debug}

        test "A write is held at a full stop and runs once memory falls back ($engine)" {
            r flushall
            set val [string repeat x 1000]
            for {set i 0} {$i < 2000} {incr i} {
                r hset mem:$i f $val
                r hexpire mem:$i 100000 FIELDS 1 f
            }
            # Nothing else can be spilled, and this spill never completes, so memory stays put.
            r set inflight $val
            r debug ext-storage pause-background 1
            r debug ext-storage pause-foreground 1
            r debug ext-storage spill inflight
            set used [s used_memory]
            r config set ext-storage-throttle-max-percent 110 ext-storage-throttle-enabled yes
            r config set maxmemory [expr {$used * 100 / 112}]
            wait_for_condition 50 100 {
                [throttle_info fraction] == 1
            } else {
                fail_with_state "the throttle didn't reach a full stop"
            }
            set rd [valkey_deferring_client]
            $rd set written v
            wait_for_condition 50 100 {
                [throttle_info queued_clients] == 1
            } else {
                fail_with_state "the write wasn't held"
            }
            assert_equal 0 [r exists written]
            r config set maxmemory [expr {$used * 2}]
            assert_equal OK [$rd read]
            assert_equal v [r get written]
            $rd close
            r debug ext-storage pause-foreground 0
            r debug ext-storage pause-background 0
            wait_for_no_spills
            r config set ext-storage-throttle-enabled no ext-storage-throttle-max-percent 120 maxmemory 0
            r flushall
        } {OK} {needs:debug}
    }
    file delete -force $path

    # Each replica decides what to spill from its own reads.
    set primary_path [file normalize [tmpdir ext-storage-primary-$engine]]
    set replica_path [file normalize [tmpdir ext-storage-replica-$engine]]
    start_server [list tags {"ext-storage repl external:skip"} overrides [list ext-storage-enabled yes ext-storage-engine $engine ext-storage-path $primary_path ext-storage-capacity 128mb save ""]] {
    start_server [list overrides [list ext-storage-enabled yes ext-storage-engine $engine ext-storage-path $replica_path ext-storage-capacity 128mb save ""]] {
        set primary [srv -1 client]
        set replica [srv 0 client]

        test "A replica spills on its own and never evicts ($engine)" {
            set val [string repeat x 1000]
            for {set i 0} {$i < 1000} {incr i} {
                $primary set key:$i $val
            }
            $replica replicaof [srv -1 host] [srv -1 port]
            wait_for_condition 50 100 {
                [s 0 master_link_status] eq {up} && [$replica dbsize] == 1000
            } else {
                fail_with_state "replica didn't sync"
            }
            $replica config set maxmemory-policy allkeys-lru
            $replica config set maxmemory [expr {[s 0 used_memory] - 200000}]
            $replica ping
            wait_for_condition 50 100 {
                [spilled_keys] > 0
            } else {
                fail_with_state "replica didn't spill"
            }
            assert_equal 0 [s 0 evicted_keys]
            assert_equal 1000 [$replica dbsize]
            assert_equal 0 [spilled_keys -1]
            $replica config set maxmemory 0
            assert_equal $val [$replica get key:0]
            assert_equal $val [$replica get key:999]
        }

        test "A replica applies its primary's writes while its throttle allows nothing ($engine)" {
            $primary flushall
            set val [string repeat x 1000]
            # Keys with a TTL can't be spilled, so the replica's memory stays put.
            for {set i 0} {$i < 1000} {incr i} {
                $primary set ttl:$i $val EX 100000
            }
            wait_for_condition 50 100 {
                [$replica dbsize] == 1000
            } else {
                fail_with_state "replica didn't sync"
            }
            $replica config set ext-storage-throttle-start-percent 100 ext-storage-throttle-max-percent 101 ext-storage-throttle-enabled yes
            $replica config set maxmemory [expr {[s 0 used_memory] * 100 / 110}]
            wait_for_condition 50 100 {
                [getInfoProperty [$replica info throttling] ext_storage_throttle_fraction] == 1
            } else {
                fail_with_state "the replica's throttle didn't reach a full stop"
            }
            for {set i 0} {$i < 100} {incr i} {
                $primary set new:$i $val EX 100000
            }
            wait_for_condition 50 100 {
                [$replica dbsize] == 1100
            } else {
                fail_with_state "the primary's writes didn't reach the replica"
            }
            assert_equal 0 [getInfoProperty [$replica info throttling] ext_storage_throttle_queued_clients]
            $replica config set ext-storage-throttle-enabled no maxmemory 0
            $replica config set ext-storage-throttle-start-percent 105 ext-storage-throttle-max-percent 120
        }

        # The primary's writes don't count toward the baseline, so a replica
        # relies on ext-storage-throttle-min-baseline to keep serving.
        test "A replica just past the start still serves reads of values on flash ($engine)" {
            $primary set flashed [string repeat x 1000]
            wait_for_condition 50 100 {
                [$replica exists flashed] == 1
            } else {
                fail_with_state "the key didn't reach the replica"
            }
            $replica debug ext-storage spill flashed
            wait_for_flash flashed
            $replica config set ext-storage-throttle-enabled yes
            $replica config set maxmemory [expr {[s 0 used_memory] * 100 / 106}]
            wait_for_condition 50 100 {
                [getInfoProperty [$replica info throttling] ext_storage_throttle_fraction] > 0
            } else {
                fail_with_state "the replica's throttle didn't start"
            }
            set rd [valkey_deferring_client]
            $rd get flashed
            after 300
            assert_equal 0 [getInfoProperty [$replica info throttling] ext_storage_throttle_queued_clients]
            assert_equal [string repeat x 1000] [$rd read]
            $rd close
            $replica config set ext-storage-throttle-enabled no maxmemory 0
        } {OK} {needs:debug}

        # Invariant: a replica swaps its own map when it applies its primary's SWAPDB.
        test "A replica reads its values on flash after its primary's SWAPDB ($engine)" {
            $primary flushall
            set nine [string repeat 9 1000]
            set ten [string repeat t 1000]
            $primary set k $nine
            $primary select 10
            $primary set k $ten
            $primary select 9
            wait_for_ofs_sync $primary $replica
            foreach db {9 10} {
                $replica select $db
                assert_equal OK [$replica debug ext-storage spill k]
                wait_for_flash k
            }
            $replica select 9
            $primary swapdb 9 10
            wait_for_ofs_sync $primary $replica
            assert_equal $ten [in_db 9 get k]
            assert_equal $nine [in_db 10 get k]
        } {} {needs:debug singledb:skip}
    }
    }
    file delete -force $primary_path $replica_path
  }
}
