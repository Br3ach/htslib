/* test/test_sam_close_failure.c -- threaded SAM close failure regression

   Copyright (C) 2026 Alexander Ivantchev

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL
THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE. */

/* A private thread_pool.o redirects malloc/free to the hooks below.  The
 * production library has no test fault hook. */
#include <config.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "../htslib/bgzf.h"
#include "../htslib/sam.h"
#include "../htslib/kstring.h"
#include "../htslib/hfile.h"
#include "../thread_pool_internal.h"
#include "../hts_internal.h"

enum { MAX_TRACKED = 4096, TRACK_JOB = 1, TRACK_QUEUE = 2,
       TRACK_RESULT = 3, TRACK_POOL = 4 };
static pthread_mutex_t test_m = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t observed_c = PTHREAD_COND_INITIALIZER;
static pthread_cond_t *observed_wait;
static hts_tpool_process *observed_queue;
static int zero_processing_broadcasts;
static pthread_t observed_threads[2];
static int observed_count[2], observed_n;

// Only the private thread_pool object redirects pthread_cond_wait here.
int sam_close_test_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mutex)
{
    pthread_mutex_lock(&test_m);
    if (cond == observed_wait) {
        int i;
        for (i = 0; i < observed_n; i++)
            if (pthread_equal(observed_threads[i], pthread_self())) break;
        if (i == observed_n && observed_n < 2) {
            observed_threads[observed_n] = pthread_self();
            observed_count[observed_n++] = 0;
        }
        if (i < 2) observed_count[i]++;
        pthread_cond_broadcast(&observed_c);
    }
    pthread_mutex_unlock(&test_m);
    return pthread_cond_wait(cond, mutex);
}

// Count only notifications published after the failed job has completed.
int sam_close_test_cond_broadcast(pthread_cond_t *cond)
{
    pthread_mutex_lock(&test_m);
    if (cond == observed_wait && observed_queue &&
        observed_queue->n_processing == 0)
        zero_processing_broadcasts++;
    pthread_mutex_unlock(&test_m);
    return pthread_cond_broadcast(cond);
}
static struct { void *p; int kind; } tracked[MAX_TRACKED];
static int fail_result, fail_pool, fail_queue_after, fault_hits;
static int cleanup_calls, track_error, result_frees;

void *sam_close_test_malloc(size_t size)
{
    int fail = 0;
    pthread_mutex_lock(&test_m);
    if (size == sizeof(hts_tpool_result) && fail_result > 0) {
        fail_result--;
        fault_hits++;
        fail = 1;
    } else if (size == sizeof(hts_tpool) && fail_pool) {
        fail_pool = 0;
        fault_hits++;
        fail = 1;
    } else if (size == sizeof(hts_tpool_process) && fail_queue_after > 0 &&
               --fail_queue_after == 0) {
        fault_hits++;
        fail = 1;
    }
    pthread_mutex_unlock(&test_m);
    if (fail) { errno = ENOMEM; return NULL; }

    void *p = malloc(size);
    if (p && (size == sizeof(hts_tpool_job) ||
              size == sizeof(hts_tpool_process) ||
              size == sizeof(hts_tpool_result) ||
              size == sizeof(hts_tpool))) {
        pthread_mutex_lock(&test_m);
        int i;
        for (i = 0; i < MAX_TRACKED && tracked[i].p; i++);
        if (i == MAX_TRACKED) track_error = 1;
        else {
            tracked[i].p = p;
            tracked[i].kind = size == sizeof(hts_tpool_job) ? TRACK_JOB
                            : size == sizeof(hts_tpool_process)
                            ? TRACK_QUEUE
                            : size == sizeof(hts_tpool_result)
                            ? TRACK_RESULT : TRACK_POOL;
        }
        pthread_mutex_unlock(&test_m);
    }
    return p;
}

void sam_close_test_free(void *p)
{
    pthread_mutex_lock(&test_m);
    for (int i = 0; i < MAX_TRACKED; i++)
        if (tracked[i].p == p) {
            if (tracked[i].kind == TRACK_RESULT) result_frees++;
            tracked[i].p = NULL;
            tracked[i].kind = 0;
            break;
        }
    pthread_mutex_unlock(&test_m);
    free(p);
}

static int live_allocations(void)
{
    int live = 0;
    pthread_mutex_lock(&test_m);
    for (int i = 0; i < MAX_TRACKED; i++)
        if (tracked[i].p) live++;
    live += track_error;
    pthread_mutex_unlock(&test_m);
    return live;
}

static int faults(void)
{
    int n;
    pthread_mutex_lock(&test_m);
    n = fault_hits;
    pthread_mutex_unlock(&test_m);
    return n;
}

static int freed_results(void)
{
    int n;
    pthread_mutex_lock(&test_m);
    n = result_frees;
    pthread_mutex_unlock(&test_m);
    return n;
}

static int wait_for_result_free(int target)
{
    for (int i = 0; i < 10000; i++) {
        if (freed_results() >= target) return 0;
        hts_usleep(1000);
    }
    return -1;
}

static void arm_fault(void)
{
    pthread_mutex_lock(&test_m);
    fail_result = 1;
    pthread_mutex_unlock(&test_m);
}

static void arm_setup_fault(int queue)
{
    pthread_mutex_lock(&test_m);
    if (queue) fail_queue_after = 2;
    else fail_pool = 1;
    pthread_mutex_unlock(&test_m);
}

static void *pool_job(void *arg)
{
    free(arg);
    return malloc(32);
}

static void pool_result_cleanup(void *data)
{
    pthread_mutex_lock(&test_m);
    cleanup_calls++;
    pthread_mutex_unlock(&test_m);
    free(data);
}

static pthread_cond_t reentry_c = PTHREAD_COND_INITIALIZER;
static hts_tpool_process *reentry_q;
static int reentry_started, reentry_release, reentry_entered;
static int reentry_target, reentry_done, reentry_destroy, reentry_bad;
static int reentry_watchdog_done;

static void *reentry_watchdog(void *arg)
{
    (void)arg;
    for (int i = 0; i < 10000; i++) {
        pthread_mutex_lock(&test_m);
        int done = reentry_watchdog_done;
        pthread_mutex_unlock(&test_m);
        if (done) return NULL;
        hts_usleep(1000);
    }
    pthread_mutex_lock(&test_m);
    fprintf(stderr, "same-queue cleanup timed out: target=%d destroy=%d started=%d released=%d entered=%d done=%d\n",
            reentry_target, reentry_destroy, reentry_started, reentry_release,
            reentry_entered, reentry_done);
    pthread_mutex_unlock(&test_m);
    fflush(stderr);
    _Exit(1);
}

static void *reentry_job(void *arg)
{
    free(arg);
    pthread_mutex_lock(&test_m);
    reentry_started++;
    pthread_cond_broadcast(&reentry_c);
    while (!reentry_release) pthread_cond_wait(&reentry_c, &test_m);
    pthread_mutex_unlock(&test_m);
    return malloc(32);
}

static void reentry_result_cleanup(void *data)
{
    pthread_mutex_lock(&test_m);
    reentry_entered++;
    pthread_cond_broadcast(&reentry_c);
    while (reentry_entered < reentry_target)
        pthread_cond_wait(&reentry_c, &test_m);
    int destroy = reentry_destroy;
    pthread_mutex_unlock(&test_m);

    if (destroy)
        hts_tpool_process_destroy(reentry_q);
    else if (hts_tpool_process_flush(reentry_q) != 0) {
        pthread_mutex_lock(&test_m);
        reentry_bad = 1;
        pthread_mutex_unlock(&test_m);
    }

    free(data);
    pthread_mutex_lock(&test_m);
    reentry_done++;
    pthread_cond_broadcast(&reentry_c);
    pthread_mutex_unlock(&test_m);
}

static int test_same_queue_cleanup(int jobs, int destroy)
{
    hts_tpool *pool = hts_tpool_init(jobs);
    hts_tpool_process *q = pool ? hts_tpool_process_init(pool, jobs+2, 0) : NULL;
    pthread_t watchdog;
    int armed_watchdog = 0, ok = pool && q, before = faults();
    pthread_mutex_lock(&test_m);
    reentry_q = q;
    reentry_started = reentry_release = reentry_entered = reentry_done = 0;
    reentry_target = jobs;
    reentry_destroy = destroy;
    reentry_bad = reentry_watchdog_done = 0;
    pthread_mutex_unlock(&test_m);
    if (ok && pthread_create(&watchdog, NULL, reentry_watchdog, NULL) == 0)
        armed_watchdog = 1;
    else ok = 0;
    // The scheduler starts a second worker only when more than one job
    // remains queued.  Leave one extra job pending in the two-worker case.
    int submitted = jobs > 1 ? jobs+1 : jobs;
    for (int i = 0; ok && i < submitted; i++) {
        void *arg = malloc(1);
        if (!arg || hts_tpool_dispatch3(pool, q, reentry_job, arg, free,
                                       reentry_result_cleanup, 0) < 0) {
            free(arg);
            ok = 0;
        }
        if (ok && jobs > 1 && i == 0) {
            pthread_mutex_lock(&test_m);
            while (reentry_started == 0)
                pthread_cond_wait(&reentry_c, &test_m);
            pthread_mutex_unlock(&test_m);
            // Ensure the other worker has gone idle before queuing enough
            // work to make the scheduler wake it.
            int waiting = 0;
            for (int attempt = 0; attempt < 10000; attempt++) {
                pthread_mutex_lock(&pool->pool_m);
                waiting = pool->nwaiting;
                pthread_mutex_unlock(&pool->pool_m);
                if (waiting) break;
                hts_usleep(1000);
            }
            if (!waiting) ok = 0;
        }
    }
    if (ok) {
        pthread_mutex_lock(&test_m);
        while (reentry_started < jobs)
            pthread_cond_wait(&reentry_c, &test_m);
        fail_result = jobs;
        reentry_release = 1;
        pthread_cond_broadcast(&reentry_c);
        pthread_mutex_unlock(&test_m);
    }
    if (ok && !destroy && hts_tpool_process_flush(q) != 0) ok = 0;
    if (ok && destroy) {
        pthread_mutex_lock(&test_m);
        while (reentry_done < jobs)
            pthread_cond_wait(&reentry_c, &test_m);
        pthread_mutex_unlock(&test_m);
    }
    if (!ok) {
        pthread_mutex_lock(&test_m);
        reentry_release = 1;
        pthread_cond_broadcast(&reentry_c);
        pthread_mutex_unlock(&test_m);
    }
    if ((!destroy || !ok) && q) hts_tpool_process_destroy(q);
    if (pool) hts_tpool_destroy(pool);
    pthread_mutex_lock(&test_m);
    if (reentry_done != jobs || reentry_bad) ok = 0;
    reentry_watchdog_done = 1;
    pthread_mutex_unlock(&test_m);
    if (armed_watchdog) pthread_join(watchdog, NULL);
    if (faults() != before+jobs || live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "same-queue cleanup test failed: jobs=%d destroy=%d\n",
                     jobs, destroy);
    return ok ? 0 : -1;
}

static pthread_cond_t mixed_c = PTHREAD_COND_INITIALIZER;
static hts_tpool_process *mixed_q;
static int mixed_started, mixed_release_failure, mixed_release_success;
static int mixed_cleanup_entered, mixed_cleanup_done;

static void *mixed_job(void *arg)
{
    int id = (int)(intptr_t)arg;
    pthread_mutex_lock(&test_m);
    if (id < 3) {
        mixed_started++;
        pthread_cond_broadcast(&mixed_c);
        while (!(id == 1 ? mixed_release_failure : mixed_release_success))
            pthread_cond_wait(&mixed_c, &test_m);
    }
    pthread_mutex_unlock(&test_m);
    return malloc(32);
}

static void mixed_result_cleanup(void *data)
{
    pthread_mutex_lock(&test_m);
    mixed_cleanup_entered = 1;
    pthread_cond_broadcast(&mixed_c);
    pthread_mutex_unlock(&test_m);
    int ret = hts_tpool_process_flush(mixed_q);
    free(data);
    pthread_mutex_lock(&test_m);
    if (ret != 0) reentry_bad = 1;
    mixed_cleanup_done = 1;
    pthread_cond_broadcast(&mixed_c);
    pthread_mutex_unlock(&test_m);
}

static int test_cleanup_waits_for_successful_peer(void)
{
    hts_tpool *pool = hts_tpool_init(2);
    hts_tpool_process *q = pool ? hts_tpool_process_init(pool, 4, 0) : NULL;
    pthread_t watchdog;
    int armed_watchdog = 0, ok = pool && q, before = faults();
    pthread_mutex_lock(&test_m);
    mixed_q = q;
    mixed_started = mixed_release_failure = mixed_release_success = 0;
    mixed_cleanup_entered = mixed_cleanup_done = 0;
    reentry_bad = reentry_watchdog_done = 0;
    observed_wait = q ? &q->none_processing_c : NULL;
    observed_queue = q;
    observed_n = 0;
    pthread_mutex_unlock(&test_m);
    if (ok && pthread_create(&watchdog, NULL, reentry_watchdog, NULL) == 0)
        armed_watchdog = 1;
    else ok = 0;
    if (ok && hts_tpool_dispatch3(pool, q, mixed_job, (void *)(intptr_t)1,
                                   NULL, mixed_result_cleanup, 0) < 0) ok = 0;
    if (ok) {
        pthread_mutex_lock(&test_m);
        while (mixed_started < 1) pthread_cond_wait(&mixed_c, &test_m);
        pthread_mutex_unlock(&test_m);
        int waiting = 0;
        for (int attempt = 0; attempt < 10000; attempt++) {
            pthread_mutex_lock(&pool->pool_m);
            waiting = pool->nwaiting;
            pthread_mutex_unlock(&pool->pool_m);
            if (waiting) break;
            hts_usleep(1000);
        }
        if (!waiting) ok = 0;
    }
    if (ok && hts_tpool_dispatch3(pool, q, mixed_job, (void *)(intptr_t)2,
                                   NULL, pool_result_cleanup, 0) < 0) ok = 0;
    if (ok && hts_tpool_dispatch3(pool, q, mixed_job, (void *)(intptr_t)3,
                                   NULL, pool_result_cleanup, 0) < 0) ok = 0;
    if (ok) {
        pthread_mutex_lock(&test_m);
        while (mixed_started < 2) pthread_cond_wait(&mixed_c, &test_m);
        fail_result = 1;
        mixed_release_failure = 1;
        pthread_cond_broadcast(&mixed_c);
        while (!mixed_cleanup_entered) pthread_cond_wait(&mixed_c, &test_m);
        pthread_mutex_unlock(&test_m);
        int observed = 0;
        for (int attempt = 0; attempt < 10000; attempt++) {
            pthread_mutex_lock(&test_m);
            observed = observed_n;
            pthread_mutex_unlock(&test_m);
            if (observed) break;
            hts_usleep(1000);
        }
        if (!observed) ok = 0;
    }
    pthread_mutex_lock(&test_m);
    mixed_release_failure = mixed_release_success = 1;
    pthread_cond_broadcast(&mixed_c);
    pthread_mutex_unlock(&test_m);
    if (ok && hts_tpool_process_flush(q) != 0) ok = 0;
    pthread_mutex_lock(&test_m);
    if (!mixed_cleanup_done || reentry_bad) ok = 0;
    observed_wait = NULL;
    observed_queue = NULL;
    pthread_mutex_unlock(&test_m);
    if (q) hts_tpool_process_destroy(q);
    if (pool) hts_tpool_destroy(pool);
    pthread_mutex_lock(&test_m);
    reentry_watchdog_done = 1;
    pthread_mutex_unlock(&test_m);
    if (armed_watchdog) pthread_join(watchdog, NULL);
    if (faults() != before+1 || live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "mixed success and cleanup test failed\n");
    return ok ? 0 : -1;
}

static int test_pool_cleanup(void)
{
    hts_tpool *pool = hts_tpool_init(2);
    hts_tpool_process *q = pool ? hts_tpool_process_init(pool, 2, 0) : NULL;
    void *arg = malloc(1);
    int ok = pool && q && arg;
    int before = faults();
    if (ok) {
        arm_fault();
        if (hts_tpool_dispatch3(pool, q, pool_job, arg, NULL,
                                pool_result_cleanup, 0) < 0) ok = 0;
        else arg = NULL;
    }
    if (ok && (hts_tpool_process_flush(q) != 0 || faults() != before+1 ||
               cleanup_calls != 1 ||
               hts_tpool_process_is_shutdown(q) != 2)) ok = 0;
    if (q) {
        hts_tpool_process_shutdown(q);
        if (hts_tpool_process_is_shutdown(q) != 2) ok = 0;
        hts_tpool_process_destroy(q);
    }
    if (pool) hts_tpool_destroy(pool);
    free(arg);
    if (live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "thread-pool cleanup test failed\n");
    return ok ? 0 : -1;
}

static pthread_cond_t job_c = PTHREAD_COND_INITIALIZER;
static int job_started, job_release;

static void *blocked_pool_job(void *arg)
{
    free(arg);
    pthread_mutex_lock(&test_m);
    job_started = 1;
    pthread_cond_broadcast(&job_c);
    while (!job_release) pthread_cond_wait(&job_c, &test_m);
    pthread_mutex_unlock(&test_m);
    return malloc(32);
}

static void *destroy_queue(void *arg)
{
    hts_tpool_process_destroy((hts_tpool_process *)arg);
    return NULL;
}

static int wait_for_destroy_entry(hts_tpool *pool, hts_tpool_process *q)
{
    for (int i = 0; i < 10000; i++) {
        pthread_mutex_lock(&pool->pool_m);
        int entered = q->no_more_input;
        pthread_mutex_unlock(&pool->pool_m);
        if (entered) return 0;
        hts_usleep(1000);
    }
    return -1;
}

static int test_pool_release(int concurrent_destroy)
{
    hts_tpool *pool = hts_tpool_init(2);
    hts_tpool_process *q = pool ? hts_tpool_process_init(pool, 2, 0) : NULL;
    void *arg = malloc(1);
    pthread_t destroyer;
    int destroyer_set = 0, ok = pool && q && arg;
    int before_fault = faults(), before_cleanup = cleanup_calls;
    pthread_mutex_lock(&test_m);
    job_started = job_release = 0;
    pthread_mutex_unlock(&test_m);
    if (ok) {
        arm_fault();
        if (hts_tpool_dispatch3(pool, q, blocked_pool_job, arg, NULL,
                                pool_result_cleanup, 0) < 0) ok = 0;
        else arg = NULL;
    }
    if (ok) {
        int started = 0;
        for (int i = 0; i < 10000; i++) {
            pthread_mutex_lock(&test_m);
            started = job_started;
            pthread_mutex_unlock(&test_m);
            if (started) break;
            hts_usleep(1000);
        }
        if (!started) ok = 0;
    }
    if (ok && concurrent_destroy) {
        hts_tpool_process *observed_q = q;
        if (pthread_create(&destroyer, NULL, destroy_queue, q) != 0)
            ok = 0;
        else {
            destroyer_set = 1;
            q = NULL;
            // The destroyer sets this before reset waits for the active job.
            if (wait_for_destroy_entry(pool, observed_q) < 0) ok = 0;
        }
    } else if (ok) {
        hts_tpool_process_ref_decr(q);
        q = NULL;
    }
    pthread_mutex_lock(&test_m);
    job_release = 1;
    pthread_cond_broadcast(&job_c);
    pthread_mutex_unlock(&test_m);
    if (destroyer_set) pthread_join(destroyer, NULL);
    if (q) hts_tpool_process_destroy(q);
    if (pool) hts_tpool_destroy(pool);
    free(arg);
    pthread_mutex_lock(&test_m);
    if (fault_hits != before_fault+1 || cleanup_calls != before_cleanup+1)
        ok = 0;
    fail_result = 0;
    pthread_mutex_unlock(&test_m);
    if (live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "thread-pool release case %d failed\n",
                     concurrent_destroy);
    return ok ? 0 : -1;
}

static int cleanup_entered, cleanup_release, flusher_done;
static int flusher_status[2];

static void blocked_result_cleanup(void *data)
{
    free(data);
    pthread_mutex_lock(&test_m);
    cleanup_calls++;
    cleanup_entered = 1;
    pthread_cond_broadcast(&observed_c);
    while (!cleanup_release) pthread_cond_wait(&observed_c, &test_m);
    pthread_mutex_unlock(&test_m);
}

typedef struct { hts_tpool_process *q; int slot; } flush_arg;

static void *flush_queue(void *vp)
{
    flush_arg *a = vp;
    int ret = hts_tpool_process_flush(a->q);
    pthread_mutex_lock(&test_m);
    flusher_status[a->slot] = ret;
    flusher_done++;
    pthread_cond_broadcast(&observed_c);
    pthread_mutex_unlock(&test_m);
    return NULL;
}

static int wait_for_observed(int count, int cleanup)
{
    for (int i = 0; i < 10000; i++) {
        pthread_mutex_lock(&test_m);
        int reached = observed_n == 2 &&
                      observed_count[0] >= count &&
                      observed_count[1] >= count &&
                      (!cleanup || cleanup_entered);
        pthread_mutex_unlock(&test_m);
        if (reached) return 0;
        hts_usleep(1000);
    }
    return -1;
}

static int test_pool_two_flushers_on_failed_result(void)
{
    hts_tpool *pool = hts_tpool_init(1);
    hts_tpool_process *q = pool ? hts_tpool_process_init(pool, 2, 0) : NULL;
    void *arg = malloc(1);
    pthread_t threads[2];
    flush_arg args[2];
    int launched = 0, ok = pool && q && arg;
    int before_fault = faults(), before_cleanup = cleanup_calls;
    pthread_mutex_lock(&test_m);
    job_started = job_release = cleanup_entered = cleanup_release = 0;
    flusher_done = observed_n = 0;
    observed_count[0] = observed_count[1] = 0;
    flusher_status[0] = flusher_status[1] = -99;
    observed_wait = q ? &q->none_processing_c : NULL;
    observed_queue = q;
    zero_processing_broadcasts = 0;
    pthread_mutex_unlock(&test_m);
    if (ok) {
        arm_fault();
        if (hts_tpool_dispatch3(pool, q, blocked_pool_job, arg, NULL,
                                blocked_result_cleanup, 0) < 0) ok = 0;
        else arg = NULL;
    }
    if (ok) {
        int started = 0;
        for (int i = 0; i < 10000; i++) {
            pthread_mutex_lock(&test_m);
            started = job_started;
            pthread_mutex_unlock(&test_m);
            if (started) break;
            hts_usleep(1000);
        }
        if (!started) ok = 0;
    }
    if (ok) {
        hts_tpool_process_shutdown(q);
        for (int i = 0; i < 2; i++) {
            args[i].q = q;
            args[i].slot = i;
            if (pthread_create(&threads[i], NULL, flush_queue, &args[i]) != 0) {
                ok = 0;
                break;
            }
            launched++;
        }
    }
    if (ok && wait_for_observed(1, 0) < 0) ok = 0;
    if (pool) {
        // Both wrappers must have released pool_m into cond_wait.
        pthread_mutex_lock(&pool->pool_m);
        pthread_mutex_unlock(&pool->pool_m);
    }
    pthread_mutex_lock(&test_m);
    job_release = 1;
    pthread_cond_broadcast(&job_c);
    pthread_mutex_unlock(&test_m);
    if (ok && wait_for_observed(2, 1) < 0) ok = 0;
    pthread_mutex_lock(&test_m);
    if (flusher_done != 0) ok = 0;
    pthread_mutex_unlock(&test_m);
    if (pool) {
        pthread_mutex_lock(&pool->pool_m);
        pthread_mutex_unlock(&pool->pool_m);
    }
    pthread_mutex_lock(&test_m);
    cleanup_release = 1;
    pthread_cond_broadcast(&observed_c);
    pthread_mutex_unlock(&test_m);
    int both_completed_before_rescue = 0, zero_broadcasts = 0;
    for (int i = 0; i < 3000; i++) {
        pthread_mutex_lock(&test_m);
        both_completed_before_rescue = flusher_done == launched;
        zero_broadcasts = zero_processing_broadcasts;
        pthread_mutex_unlock(&test_m);
        if (both_completed_before_rescue) break;
        hts_usleep(1000);
    }
    if (!both_completed_before_rescue || zero_broadcasts < 1) ok = 0;
    // Rescue a broken implementation so this regression fails rather than
    // hanging the test suite. Repeated wakes cover a delayed worker.
    int done = 0;
    for (int i = 0; i < 5000; i++) {
        pthread_mutex_lock(&test_m);
        done = flusher_done;
        pthread_mutex_unlock(&test_m);
        if (done == launched) break;
        if (q) {
            pthread_mutex_lock(&pool->pool_m);
            pthread_cond_broadcast(&q->none_processing_c);
            pthread_mutex_unlock(&pool->pool_m);
        }
        hts_usleep(1000);
    }
    if (done != launched) {
        fprintf(stderr, "two-flusher rescue timed out\n");
        fflush(stderr);
        _Exit(1);
    }
    for (int i = 0; i < launched; i++) pthread_join(threads[i], NULL);
    pthread_mutex_lock(&test_m);
    observed_wait = NULL;
    observed_queue = NULL;
    pthread_mutex_unlock(&test_m);
    if (q && hts_tpool_process_is_shutdown(q) != 2) ok = 0;
    if (q) hts_tpool_process_destroy(q);
    if (pool) hts_tpool_destroy(pool);
    free(arg);
    if (launched != 2 || done != 2 ||
        flusher_status[0] != 0 || flusher_status[1] != 0 ||
        faults() != before_fault+1 || cleanup_calls != before_cleanup+1 ||
        live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "two-flusher failed-result test failed: launched=%d done=%d observed=%d,%d fault=%d cleanup=%d\n",
                     launched, done, observed_count[0], observed_count[1],
                     faults()-before_fault, cleanup_calls-before_cleanup);
    return ok ? 0 : -1;
}

static hts_tpool *probe_pool;
static pthread_t probe_thread;
static int probe_created, probe_acquired, probe_timed_out;

static void *probe_pool_lock(void *arg)
{
    hts_tpool *p = arg;
    pthread_mutex_lock(&p->pool_m);
    pthread_mutex_lock(&test_m);
    probe_acquired = 1;
    pthread_mutex_unlock(&test_m);
    pthread_mutex_unlock(&p->pool_m);
    return NULL;
}

static void probe_result_cleanup(void *data)
{
    free(data);
    int errcode = pthread_create(&probe_thread, NULL, probe_pool_lock,
                                 probe_pool);
    pthread_mutex_lock(&test_m);
    if (!errcode) probe_created = 1;
    else probe_timed_out = 1;
    pthread_mutex_unlock(&test_m);
    if (errcode) return;

    // A worker must not hold pool_m while invoking this callback.
    for (int i = 0; i < 2000; i++) {
        pthread_mutex_lock(&test_m);
        int acquired = probe_acquired;
        pthread_mutex_unlock(&test_m);
        if (acquired) return;
        hts_usleep(1000);
    }
    pthread_mutex_lock(&test_m);
    probe_timed_out = 1;
    pthread_mutex_unlock(&test_m);
}

static int test_pool_callback_unlocked(int fault)
{
    hts_tpool *pool = hts_tpool_init(1);
    hts_tpool_process *q = pool ? hts_tpool_process_init(pool, 3, 0) : NULL;
    void *first = malloc(1), *second = malloc(1);
    int ok = pool && q && first && second, before = faults();
    pthread_mutex_lock(&test_m);
    probe_pool = pool;
    probe_created = probe_acquired = probe_timed_out = 0;
    job_started = job_release = 0;
    pthread_mutex_unlock(&test_m);

    if (ok && hts_tpool_dispatch3(pool, q, pool_job, first, NULL,
                                  probe_result_cleanup, 0) == 0)
        first = NULL;
    else ok = 0;
    if (ok && (hts_tpool_process_flush(q) < 0 ||
               hts_tpool_process_len(q) != 1)) ok = 0;
    if (ok && hts_tpool_dispatch3(pool, q, blocked_pool_job, second, NULL,
                                  pool_result_cleanup, 0) == 0)
        second = NULL;
    else ok = 0;
    int started = 0;
    for (int i = 0; ok && i < 10000; i++) {
        pthread_mutex_lock(&test_m);
        started = job_started;
        pthread_mutex_unlock(&test_m);
        if (started) break;
        hts_usleep(1000);
    }
    if (!started) ok = 0;
    if (ok) {
        if (fault) arm_fault();
        hts_tpool_process_ref_decr(q);
        q = NULL;
    }
    pthread_mutex_lock(&test_m);
    job_release = 1;
    pthread_cond_broadcast(&job_c);
    pthread_mutex_unlock(&test_m);
    if (q) {
        hts_tpool_process_destroy(q);
        q = NULL;
    }

    int created = 0, acquired = 0, timed_out = 0;
    for (int i = 0; i < 5000; i++) {
        pthread_mutex_lock(&test_m);
        created = probe_created;
        acquired = probe_acquired;
        timed_out = probe_timed_out;
        pthread_mutex_unlock(&test_m);
        if (created && acquired) break;
        hts_usleep(1000);
    }
    if (created) pthread_join(probe_thread, NULL);
    if (pool) hts_tpool_destroy(pool);
    free(first);
    free(second);
    if (!created || !acquired || timed_out ||
        faults() != before+fault || live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "pool callback lock test %d failed: created=%d acquired=%d timedout=%d\n",
                     fault, created, acquired, timed_out);
    return ok ? 0 : -1;
}

static int check_record(const bam1_t *b, int i, int mapped)
{
    char name[32];
    snprintf(name, sizeof name, "r%d", i);
    uint8_t *nm = bam_aux_get(b, "NM");
    uint8_t *rg = bam_aux_get(b, "RG");
    if (strcmp(bam_get_qname(b), name) || b->core.l_qseq != 1 ||
        b->core.mtid != -1 || b->core.mpos != -1 || b->core.isize != 0 ||
        !nm || !strchr("cCsSiI", *nm) || bam_aux2i(nm) != 0 ||
        !rg || *rg != 'Z' || !bam_aux2Z(rg) ||
        strcmp(bam_aux2Z(rg), "rg1")) return -1;
    if (mapped)
        return b->core.tid == 0 && b->core.pos == 100+i*20000 &&
               b->core.flag == 0 && b->core.qual == 60 &&
               b->core.n_cigar == 1 &&
               bam_cigar_oplen(bam_get_cigar(b)[0]) == 1 &&
               bam_cigar_op(bam_get_cigar(b)[0]) == BAM_CMATCH &&
               bam_seqi(bam_get_seq(b), 0) == 1 &&
               bam_get_qual(b)[0] == 40 ? 0 : -1;
    return b->core.tid == -1 && b->core.pos == -1 &&
           b->core.flag == BAM_FUNMAP && b->core.qual == 0 &&
           b->core.n_cigar == 0 && bam_seqi(bam_get_seq(b), 0) == 15 &&
           bam_get_qual(b)[0] == 0 ? 0 : -1;
}

static int check_sam(const char *path, const char *index_path, int records,
                     int threaded)
{
    samFile *in = sam_open(path, "r");
    int thread_ok = !threaded || (in && hts_set_threads(in, 2) >= 0);
    sam_hdr_t *h = in && thread_ok ? sam_hdr_read(in) : NULL;
    bam1_t *b = bam_init1();
    int ok = in && h && b && (!threaded || hts_check_EOF(in) == 1);
    int mapped_count = records == 1 ? 1 : records-1;
    if (ok && (sam_hdr_nref(h) != 1 ||
               strcmp(sam_hdr_tid2name(h, 0), "chr1") != 0 ||
               sam_hdr_tid2len(h, 0) != 25000000 ||
               !strstr(sam_hdr_str(h), "SO:coordinate") ||
               !strstr(sam_hdr_str(h), "@RG\tID:rg1\tSM:test"))) ok = 0;
    for (int i = 0; ok && i < records; i++)
        if (sam_read1(in, h, b) < 0 ||
            check_record(b, i, i < mapped_count) < 0) ok = 0;
    if (ok && sam_read1(in, h, b) != -1) ok = 0;
    if (in && sam_close(in) < 0) ok = 0;
    if (index_path && ok) {
        samFile *indexed = sam_open(path, "r");
        sam_hdr_t *indexed_hdr = indexed ? sam_hdr_read(indexed) : NULL;
        hts_idx_t *idx = indexed_hdr ? sam_index_load2(indexed, path,
                                                      index_path) : NULL;
        uint64_t mapped = 0, unmapped = 0;
        if (!idx || hts_idx_get_stat(idx, 0, &mapped, &unmapped) < 0 ||
            mapped != (uint64_t)mapped_count || unmapped != 0 ||
            hts_idx_get_n_no_coor(idx) != (uint64_t)(records-mapped_count))
            ok = 0;
        int query_ids[] = {0, 999, 1000};
        int nquery = mapped_count > 1 ? 3 : 1;
        for (int pass = 0; ok && pass < nquery; pass++) {
            int k = query_ids[pass];
            hts_itr_t *itr = sam_itr_queryi(idx, 0,
                                              100+k*20000, 101+k*20000);
            if (!itr || sam_itr_next(indexed, itr, b) < 0 ||
                check_record(b, k, 1) < 0 ||
                sam_itr_next(indexed, itr, b) != -1) ok = 0;
            hts_itr_destroy(itr);
        }
        if (ok && records > 1) {
            hts_itr_t *itr = sam_itr_queryi(idx, HTS_IDX_NOCOOR, 0, 0);
            if (!itr || sam_itr_next(indexed, itr, b) < 0 ||
                check_record(b, records-1, 0) < 0 ||
                sam_itr_next(indexed, itr, b) != -1) ok = 0;
            hts_itr_destroy(itr);
        }        hts_idx_destroy(idx);
        if (indexed && sam_close(indexed) < 0) ok = 0;
        sam_hdr_destroy(indexed_hdr);
    }
    bam_destroy1(b);
    sam_hdr_destroy(h);
    return ok ? 0 : -1;
}

// A failed final batch can leave a parseable file with an earlier prefix.
// Check the retained records, not just the error return.
static int check_failed_prefix(const char *path, int expected, int compressed)
{
    samFile *in = sam_open(path, "r");
    sam_hdr_t *h = in ? sam_hdr_read(in) : NULL;
    bam1_t *b = bam_init1();
    int ok = in && h && b && sam_hdr_nref(h) == 1;
    for (int i = 0; ok && i < expected; i++)
        if (sam_read1(in, h, b) < 0 || check_record(b, i, 1) < 0) ok = 0;
    if (ok) { int end = sam_read1(in, h, b); if (end >= 0 || (!compressed && end != -1)) ok = 0; }
    if (in && sam_close(in) < 0) ok = 0;
    sam_hdr_destroy(h);
    bam_destroy1(b);
    return ok ? 0 : -1;
}

static int remove_artifact(const char *path)
{
    if (remove(path) < 0 && errno != ENOENT) return -1;
    return access(path, F_OK) < 0 && errno == ENOENT ? 0 : -1;
}

static int test_sam_case(const char *prefix, int compressed, int indexed,
                         int records, int fault)
{
    char path[4096], index_path[sizeof path + 8], name[64], line[160];
    snprintf(name, sizeof name, "%s-%s-%d-%s", compressed ? "bgzf" : "plain",
             indexed ? "indexed" : "noindex", records,
             fault ? "fault" : "control");
    if (snprintf(path, sizeof path, "%s-%s.sam%s", prefix, name,
                 compressed ? ".gz" : "") >= sizeof path) return -1;
    if (snprintf(index_path, sizeof index_path, "%s.csi", path)
        >= sizeof index_path) return -1;

    samFile *out = sam_open(path, compressed ? "wz" : "w");
    sam_hdr_t *h = sam_hdr_init();
    bam1_t *b = bam_init1();
    kstring_t ks = {0, 0, NULL};
    int ok = out && h && b, before = faults(), write_ok = 1;
    if (ok && (sam_hdr_add_line(h, "HD", "VN", "1.6", "SO", "coordinate", NULL) < 0 ||
               sam_hdr_add_line(h, "SQ", "SN", "chr1", "LN", "25000000", NULL) < 0 ||
               sam_hdr_add_line(h, "RG", "ID", "rg1", "SM", "test", NULL) < 0 ||
               sam_hdr_write(out, h) < 0 ||
               hts_set_threads(out, 2) < 0 ||
               (indexed && sam_idx_init(out, h, 14, index_path) < 0) ||
               (compressed && bgzf_flush(out->fp.bgzf) < 0))) ok = 0;
    int first_result_free = freed_results()+1;
    for (int i = 0; ok && i < records; i++) {
        if (records > 1 && i == records-1)
            snprintf(line, sizeof line,
                     "r%d\t4\t*\t0\t0\t*\t*\t0\t0\tN\t!\tNM:i:0\tRG:Z:rg1", i);
        else
            snprintf(line, sizeof line,
                     "r%d\t0\tchr1\t%d\t60\t1M\t*\t0\t0\tA\tI\tNM:i:0\tRG:Z:rg1",
                     i, 101+i*20000);
        ks.l = 0;
        if (kputs(line, &ks) < 0 || sam_parse1(&ks, h, b) < 0 ||
            sam_write1(out, h, b) < 0) { ok = 0; write_ok = 0; }
    }
    if (ok && records > 1 && wait_for_result_free(first_result_free) < 0)
        ok = 0;
    // The first SAM batch has reached BGZF. Drain its BGZF jobs before
    // targeting the final SAM result allocation.
    if (ok && records > 1 && compressed &&
        bgzf_flush(out->fp.bgzf) < 0) ok = 0;
    int preclose_ok = ok;
    if (ok && fault) arm_fault();
    int result = 0, close_result = 0;
    if (out) {
        if (ok && indexed) result = sam_idx_save(out);
        close_result = sam_close(out);
        out = NULL;
    }
    if (!write_ok || !ok || (fault && indexed && result >= 0) ||
        (fault && !indexed && close_result >= 0) ||
        (!fault && (result < 0 || close_result < 0)) ||
        faults() != before + fault || live_allocations()) ok = 0;
    int readback_ok = 1;
    if (ok && !fault &&
        check_sam(path, indexed ? index_path : NULL, records,
                  compressed) < 0) {
        ok = 0;
        readback_ok = 0;
    }
    if (ok && fault &&
        check_failed_prefix(path, records == 1 ? 0 : 1000, compressed) < 0) {
        ok = 0;
        readback_ok = 0;
    }
    if (fault && indexed &&
        (access(index_path, F_OK) == 0 || errno != ENOENT)) ok = 0;
    bam_destroy1(b);
    sam_hdr_destroy(h);
    free(ks.s);
    int removed_index = remove_artifact(index_path);
    int removed_data = remove_artifact(path);
    if (removed_index < 0 || removed_data < 0) ok = 0;
    if (!ok) fprintf(stderr, "SAM close case %s failed: preclose=%d write=%d save=%d close=%d faults=%d live=%d readback=%d\n",
                     name, preclose_ok, write_ok, result, close_result,
                     faults()-before, live_allocations(), readback_ok);
    return ok ? 0 : -1;
}

// Exercise a SAM dispatcher/index error while its independent BGZF queue
// remains healthy. This isolates the first save result from BGZF failures.
static int test_sam_index_rejection(const char *prefix)
{
    char path[4096], index_path[sizeof path + 8];
    if (snprintf(path, sizeof path, "%s-index-reject.sam.gz", prefix)
        >= sizeof path ||
        snprintf(index_path, sizeof index_path, "%s.csi", path)
        >= sizeof index_path) return -1;
    samFile *out = sam_open(path, "wz");
    sam_hdr_t *h = sam_hdr_init();
    bam1_t *b = bam_init1();
    kstring_t ks = {0, 0, NULL};
    int ok = out && h && b, before = faults();
    if (ok && (sam_hdr_add_line(h, "HD", "VN", "1.6", NULL) < 0 ||
               sam_hdr_add_line(h, "SQ", "SN", "chr1", "LN", "25000000", NULL) < 0 ||
               sam_hdr_write(out, h) < 0 ||
               hts_set_threads(out, 2) < 0 ||
               sam_idx_init(out, h, 14, index_path) < 0 ||
               kputs("reject\t0\tchr1\t101\t60\t1M\t*\t0\t0\tA\tI", &ks) < 0 ||
               sam_parse1(&ks, h, b) < 0)) ok = 0;
    if (ok) {
        b->core.pos = 600000000; // Outside this CSI index's coordinate range.
        if (sam_write1(out, h, b) < 0) ok = 0;
    }
    int save_result = ok ? sam_idx_save(out) : 0;
    int save_errno = errno;
    errno = 0;
    int retry_result = ok ? sam_idx_save(out) : 0;
    int retry_errno = errno;
    int bgzf_result = ok ? bgzf_flush(out->fp.bgzf) : -1;
    int no_index = access(index_path, F_OK) < 0 && errno == ENOENT;
    errno = 0;
    int close_result = out ? sam_close(out) : -1;
    int close_errno = errno;
    int no_index_after_close = access(index_path, F_OK) < 0 && errno == ENOENT;
    if (!ok || save_result >= 0 || retry_result >= 0 || close_result >= 0 ||
        save_errno != ERANGE || save_errno != retry_errno ||
        retry_errno != close_errno ||
        bgzf_result < 0 || !no_index || !no_index_after_close ||
        faults() != before || live_allocations()) ok = 0;
    bam_destroy1(b);
    sam_hdr_destroy(h);
    free(ks.s);
    int removed_index = remove_artifact(index_path);
    int removed_data = remove_artifact(path);
    if (removed_index < 0 || removed_data < 0) ok = 0;
    if (!ok) fprintf(stderr,
                     "SAM isolated index rejection failed: save=%d bgzf=%d close=%d\n",
                     save_result, bgzf_result, close_result);
    return ok ? 0 : -1;
}

static int test_dispatcher_write_error(void)
{
#ifdef __linux__
    if (access("/dev/full", W_OK) < 0) return 0;

    int fd = open("/dev/null", O_WRONLY);
    hFILE *hf = fd >= 0 ? hdopen(fd, "w") : NULL;
    if (!hf && fd >= 0) close(fd);
    samFile *out = hf ? hts_hopen(hf, "/dev/null", "w") : NULL;
    if (!out && hf && hclose(hf) < 0) return -1;
    sam_hdr_t *h = sam_hdr_init();
    bam1_t *b = bam_init1();
    kstring_t ks = {0, 0, NULL};
    int ok = out && h && b, write_failed = 0;
    if (ok && (sam_hdr_add_line(h, "HD", "VN", "1.6", NULL) < 0 ||
               sam_hdr_add_line(h, "SQ", "SN", "chr1", "LN", "25000000", NULL) < 0 ||
               sam_hdr_write(out, h) < 0 || hts_set_threads(out, 2) < 0))
        ok = 0;
    if (ok) {
        int full_fd = open("/dev/full", O_WRONLY);
        if (full_fd < 0 || dup2(full_fd, fd) < 0) ok = 0;
        if (full_fd >= 0) close(full_fd);
    }
    for (int i = 0; ok && i < 3000; i++) {
        char line[128];
        snprintf(line, sizeof line,
                 "r%d\t0\tchr1\t%d\t60\t1M\t*\t0\t0\tA\tI", i, i+1);
        ks.l = 0;
        if (kputs(line, &ks) < 0 || sam_parse1(&ks, h, b) < 0) {
            ok = 0;
            break;
        }
        if (sam_write1(out, h, b) < 0) {
            write_failed = 1;
            break;
        }
    }
    int close_result = out ? sam_close(out) : -1;
    if (close_result >= 0) ok = 0;
    bam_destroy1(b);
    sam_hdr_destroy(h);
    free(ks.s);
    if (live_allocations()) ok = 0;
    if (!ok) fprintf(stderr, "threaded SAM dispatcher write-error test failed: write=%d close=%d live=%d\n",
                     write_failed, close_result, live_allocations());
    return ok ? 0 : -1;
#else
    return 0;
#endif
}

static int test_setup_failure(const char *prefix, int queue)
{
    char path[4096];
    if (snprintf(path, sizeof path, "%s-setup-%d.sam%s", prefix, queue,
                 queue ? ".gz" : "") >= sizeof path) return -1;
    samFile *out = sam_open(path, queue ? "wz" : "w");
    sam_hdr_t *h = sam_hdr_init();
    int ok = out && h, before = faults(), thread_result = 0;
    int thread_errno = 0;
    if (ok && (sam_hdr_add_line(h, "SQ", "SN", "chr1", "LN", "1000", NULL) < 0 ||
               sam_hdr_write(out, h) < 0)) ok = 0;
    if (ok) {
        arm_setup_fault(queue);
        errno = 0;
        thread_result = hts_set_threads(out, 2);
        thread_errno = errno;
    }
    int close_result = out ? sam_close(out) : -1;
    int close_errno = errno;
    sam_hdr_destroy(h);
    if (thread_result >= 0 || thread_errno != ENOMEM ||
        close_result < 0 || faults() != before+1 ||
        live_allocations()) ok = 0;
    if (remove_artifact(path) < 0) ok = 0;
    if (!ok) fprintf(stderr, "threaded SAM setup failure %d failed: setup=%d errno=%d close=%d close_errno=%d faults=%d live=%d\n",
                     queue, thread_result, thread_errno, close_result, close_errno, faults()-before,
                     live_allocations());
    return ok ? 0 : -1;
}

int main(int argc, char **argv)
{
    if (argc != 2) return 2;
    if (test_sam_case(argv[1], 0, 0, 1, 0) < 0) return 1;
    if (test_sam_case(argv[1], 0, 0, 1, 1) < 0) return 1;
    if (test_pool_cleanup() < 0) return 1;
    if (test_same_queue_cleanup(1, 0) < 0) return 1;
    if (test_same_queue_cleanup(2, 0) < 0) return 1;
    if (test_same_queue_cleanup(1, 1) < 0) return 1;
    if (test_cleanup_waits_for_successful_peer() < 0) return 1;
    if (test_pool_release(0) < 0) return 1;
    if (test_pool_release(1) < 0) return 1;
    if (test_pool_two_flushers_on_failed_result() < 0) return 1;
    if (test_pool_callback_unlocked(0) < 0) return 1;
    if (test_pool_callback_unlocked(1) < 0) return 1;
    for (int fault = 0; fault <= 1; fault++) {
        if (test_sam_case(argv[1], 1, 0, 1, fault) < 0) return 1;
        if (test_sam_case(argv[1], 1, 1, 1, fault) < 0) return 1;
        if (test_sam_case(argv[1], 0, 0, 1002, fault) < 0) return 1;
        if (test_sam_case(argv[1], 1, 1, 1002, fault) < 0) return 1;
    }
    if (test_sam_index_rejection(argv[1]) < 0) return 1;
    if (test_dispatcher_write_error() < 0) return 1;
    if (test_setup_failure(argv[1], 0) < 0) return 1;
    if (test_setup_failure(argv[1], 1) < 0) return 1;
    return 0;
}
