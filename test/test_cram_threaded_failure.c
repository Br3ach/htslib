/* test/test_cram_threaded_failure.c -- threaded CRAM failure regression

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

/* CRAM threaded close and explicit-flush regression.  The private
 * thread_pool object redirects result-wrapper allocation only here. */
#include <config.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "../htslib/sam.h"
#include "../htslib/bgzf.h"
#include "../htslib/kstring.h"
#include "../thread_pool_internal.h"

static pthread_mutex_t fault_m = PTHREAD_MUTEX_INITIALIZER;
static int fail_result, fault_hits;

void *sam_close_test_malloc(size_t size)
{
    pthread_mutex_lock(&fault_m);
    if (fail_result > 0 && size == sizeof(hts_tpool_result) &&
        --fail_result == 0) {
        fail_result = 0;
        fault_hits++;
        pthread_mutex_unlock(&fault_m);
        errno = ENOMEM;
        return NULL;
    }
    pthread_mutex_unlock(&fault_m);
    return malloc(size);
}

void sam_close_test_free(void *p) { free(p); }

// The shared private pool object instruments SAM condition waits only.
int sam_close_test_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mutex)
{
    return pthread_cond_wait(cond, mutex);
}

int sam_close_test_cond_broadcast(pthread_cond_t *cond)
{
    return pthread_cond_broadcast(cond);
}

static int write_record(samFile *out, sam_hdr_t *h, int i)
{
    char line[96];
    snprintf(line, sizeof line, "r%d\t0\tchr1\t%d\t60\t1M\t*\t0\t0\tA\tI",
             i, 101+i);
    kstring_t ks = {0, 0, NULL};
    bam1_t *b = bam_init1();
    int ret = !b || kputs(line, &ks) < 0 ||
              sam_parse1(&ks, h, b) < 0 ? -1 : sam_write1(out, h, b);
    bam_destroy1(b);
    free(ks.s);
    return ret;
}

static int check_cram_record(const bam1_t *b, int i)
{
    char name[16];
    snprintf(name, sizeof name, "r%d", i);
    return strcmp(bam_get_qname(b), name) == 0 &&
           b->core.tid == 0 && b->core.pos == 100+i &&
           b->core.flag == 0 && b->core.qual == 60 &&
           b->core.mtid == -1 && b->core.mpos == -1 &&
           b->core.isize == 0 && b->core.n_cigar == 1 &&
           bam_cigar_op(bam_get_cigar(b)[0]) == BAM_CMATCH &&
           bam_cigar_oplen(bam_get_cigar(b)[0]) == 1 &&
           b->core.l_qseq == 1 && bam_seqi(bam_get_seq(b), 0) == 1 &&
           bam_get_qual(b)[0] == 40 ? 0 : -1;
}
static int readback(const char *path, int records, int eof_expected)
{
    samFile *in = sam_open(path, "r");
    sam_hdr_t *h = in ? sam_hdr_read(in) : NULL;
    bam1_t *b = bam_init1();
    int ok = in && h && b && (eof_expected < 0 || hts_check_EOF(in) == eof_expected);
    for (int i = 0; ok && i < records; i++)
        if (sam_read1(in, h, b) < 0 || check_cram_record(b, i) < 0)
            ok = 0;
    if (ok && (eof_expected == 1 ? sam_read1(in, h, b) != -1 : sam_read1(in, h, b) >= 0)) ok = 0;
    if (in && sam_close(in) < 0) ok = 0;
    sam_hdr_destroy(h);
    bam_destroy1(b);
    return ok ? 0 : -1;
}

static int run_case(const char *prefix, const char *name,
                    int fault, int flush, int records)
{
    char path[4096];
    if (snprintf(path, sizeof path, "%s-%s.cram", prefix, name)
        >= sizeof path) return -1;
    samFile *out = sam_open(path, "wc");
    sam_hdr_t *h = sam_hdr_init();
    int ok = out && h, before = fault_hits;
    if (ok && (sam_hdr_add_line(h, "HD", "VN", "1.6", NULL) < 0 ||
               sam_hdr_add_line(h, "SQ", "SN", "chr1", "LN", "1000", NULL) < 0 ||
               hts_set_opt(out, CRAM_OPT_NO_REF, 1) < 0 ||
               hts_set_threads(out, 2) < 0 ||
               sam_hdr_write(out, h) < 0 ||
               write_record(out, h, 0) < 0)) ok = 0;
        if (ok && flush) {
        if (fault == 2) {
            pthread_mutex_lock(&fault_m);
            fail_result = 1;
            pthread_mutex_unlock(&fault_m);
            if (sam_flush(out) >= 0 || write_record(out, h, 1) >= 0 ||
                sam_flush(out) >= 0) ok = 0;
        } else if (sam_flush(out) < 0 || readback(path, 1, -1) < 0) {
            ok = 0;
        }
    }
    if (ok && records == 2 && write_record(out, h, 1) < 0) ok = 0;
    if (ok && fault == 1) {
        pthread_mutex_lock(&fault_m);
        fail_result = 1;
        pthread_mutex_unlock(&fault_m);
    }
    int close_result = out ? sam_close(out) : -1;
    sam_hdr_destroy(h);
    if (fault)
        ok = ok && close_result < 0 && fault_hits == before+1 &&
             readback(path, 0, 0) == 0;
    else
        ok = ok && close_result == 0 && fault_hits == before &&
             readback(path, records, 1) == 0;
    if (remove(path) < 0 && errno != ENOENT) ok = 0;
    if (access(path, F_OK) == 0) ok = 0;
    if (!ok) fprintf(stderr,
                     "CRAM %s failed: close=%d hits=%d\n",
                     name, close_result, fault_hits-before);
    return ok ? 0 : -1;
}

// Require a real three-container CRAI, not just a parseable data stream.
static int check_crai(const char *path)
{
    BGZF *in = bgzf_open(path, "r");
    kstring_t line = {0, 0, NULL};
    unsigned long long previous = 0;
    int count = 0, ok = in != NULL, ret = -1;
    while (ok && (ret = bgzf_getline(in, '\n', &line)) >= 0) {
        int ref;
        long long start, span, slice, size;
        unsigned long long offset;
        if (sscanf(line.s, "%d%lld%lld%llu%lld%lld", &ref, &start,
                   &span, &offset, &slice, &size) != 6 ||
            count >= 3 || ref != 0 || start != 101+2*count ||
            span != (count < 2 ? 2 : 1) || size <= 0 || slice < 0 ||
            (count && offset <= previous)) {
            ok = 0;
            break;
        }
        previous = offset;
        count++;
    }
    if (ok && ret != -1) ok = 0;
    if (in && bgzf_close(in) < 0) ok = 0;
    free(line.s);
    return ok && count == 3 ? 0 : -1;
}

// A post-hoc index independently verifies the byte offsets and slice sizes
// in the on-the-fly CRAI, as well as the genomic fields checked above.
static int compare_crai(const char *a, const char *b)
{
    BGZF *left = bgzf_open(a, "r");
    BGZF *right = bgzf_open(b, "r");
    kstring_t x = {0, 0, NULL}, y = {0, 0, NULL};
    int ok = left && right, nx = -2, ny = -2;
    while (ok) {
        nx = bgzf_getline(left, '\n', &x);
        ny = bgzf_getline(right, '\n', &y);
        if (nx < 0 || ny < 0) break;
        if (nx != ny || strcmp(x.s, y.s)) ok = 0;
    }
    if (nx != -1 || ny != -1) ok = 0;
    if (left && bgzf_close(left) < 0) ok = 0;
    if (right && bgzf_close(right) < 0) ok = 0;
    free(x.s);
    free(y.s);
    return ok ? 0 : -1;
}
static int check_crai_regions(const char *path, const char *index_path)
{
    samFile *in = sam_open(path, "r");
    sam_hdr_t *h = in ? sam_hdr_read(in) : NULL;
    bam1_t *b = bam_init1();
    hts_idx_t *idx = h ? sam_index_load2(in, path, index_path) : NULL;
    int ok = in && h && b && idx;
    for (int i = 0; ok && i < 5; i++) {
        hts_itr_t *itr = sam_itr_queryi(idx, 0, 100+i, 101+i);
        if (!itr || sam_itr_next(in, itr, b) < 0 ||
            check_cram_record(b, i) < 0 ||
            sam_itr_next(in, itr, b) != -1) ok = 0;
        hts_itr_destroy(itr);
    }
    hts_idx_destroy(idx);
    if (in && sam_close(in) < 0) ok = 0;
    sam_hdr_destroy(h);
    bam_destroy1(b);
    return ok ? 0 : -1;
}

static void diagnose_rollover(const char *path)
{
    samFile *in = sam_open(path, "r");
    sam_hdr_t *h = in ? sam_hdr_read(in) : NULL;
    bam1_t *b = bam_init1();
    int eof = in ? hts_check_EOF(in) : -99, n = 0, rc = -99;
    if (h && b) {
        while (n < 10 && (rc = sam_read1(in, h, b)) >= 0) {
            fprintf(stderr, "CRAM residual %d: %s pos=%lld\n", n,
                    bam_get_qname(b), (long long)b->core.pos);
            n++;
        }
    }
    fprintf(stderr, "CRAM residual summary: n=%d read=%d eof=%d\n",
            n, rc, eof);
    if (in) sam_close(in);
    sam_hdr_destroy(h);
    bam_destroy1(b);
}
// A failed middle container may prevent earlier queued containers from being
// committed. Any readable records must form an exact earlier prefix.
static int check_failed_rollover(const char *path)
{
    samFile *in = sam_open(path, "r");
    sam_hdr_t *h = in ? sam_hdr_read(in) : NULL;
    bam1_t *b = bam_init1();
    int ok = in && h && b && hts_check_EOF(in) == 0;
    int n = 0, rc = -99;
    while (ok && n < 5 && (rc = sam_read1(in, h, b)) >= 0) {
        if (n >= 2 || check_cram_record(b, n) < 0) ok = 0;
        n++;
    }
    if (rc >= 0 || (n != 0 && n != 2)) ok = 0;
    if (in && sam_close(in) < 0) ok = 0;
    sam_hdr_destroy(h);
    bam_destroy1(b);
    return ok ? 0 : -1;
}
static int run_rollover(const char *prefix, int fault)
{
    char path[4096], index_path[sizeof path + 8];
    char fresh_index[sizeof path + 16];
    if (snprintf(path, sizeof path, "%s-rollover-%d.cram", prefix, fault)
        >= sizeof path ||
        snprintf(index_path, sizeof index_path, "%s.crai", path)
        >= sizeof index_path ||
        snprintf(fresh_index, sizeof fresh_index, "%s.fresh.crai", path)
        >= sizeof fresh_index) return -1;
    samFile *out = sam_open(path, "wc");
    sam_hdr_t *h = sam_hdr_init();
    int ok = out && h, before = fault_hits, first_error = -1;
    if (ok && (sam_hdr_add_line(h, "HD", "VN", "1.6", "SO", "coordinate", NULL) < 0 ||
               sam_hdr_add_line(h, "SQ", "SN", "chr1", "LN", "1000", NULL) < 0 ||
               hts_set_opt(out, CRAM_OPT_NO_REF, 1) < 0 ||
               hts_set_opt(out, CRAM_OPT_SEQS_PER_SLICE, 2) < 0 ||
               hts_set_opt(out, CRAM_OPT_SLICES_PER_CONTAINER, 1) < 0 ||
               hts_set_threads(out, fault ? 1 : 2) < 0 ||
               sam_hdr_write(out, h) < 0 ||
               sam_idx_init(out, h, 0, index_path) < 0)) ok = 0;
    if (ok && fault) {
        pthread_mutex_lock(&fault_m);
        fail_result = 2;  // Fail the middle of three ordered containers.
        pthread_mutex_unlock(&fault_m);
    }
    for (int i = 0; ok && i < 5; i++) {
        if (write_record(out, h, i) < 0) {
            first_error = i;
            if (!fault || i < 4) ok = 0;
            break;
        }
    }
    int close_result = out ? sam_close(out) : -1;
    sam_hdr_destroy(h);
    int failed_readback = fault ? check_failed_rollover(path) : 0;
    if (fault)
        ok = ok && close_result < 0 && fault_hits == before+1 &&
             failed_readback == 0;
    else
        ok = ok && first_error < 0 && close_result == 0 &&
             fault_hits == before && readback(path, 5, 1) == 0 &&
             check_crai(index_path) == 0 &&
             check_crai_regions(path, index_path) == 0 &&
             sam_index_build3(path, fresh_index, 0, 0) == 0 &&
             compare_crai(index_path, fresh_index) == 0;
    if (!ok) diagnose_rollover(path);
    // Failed output may leave a partial CRAI. Both files belong to this case.
    int fresh_removed = remove(fresh_index);
    int fresh_errno = errno;
    int index_removed = remove(index_path);
    int index_errno = errno;
    int data_removed = remove(path);
    int data_errno = errno;
    if ((fresh_removed < 0 && fresh_errno != ENOENT) ||
        (index_removed < 0 && index_errno != ENOENT) ||
        (data_removed < 0 && data_errno != ENOENT) ||
        access(fresh_index, F_OK) == 0 ||
        access(index_path, F_OK) == 0 || access(path, F_OK) == 0) ok = 0;
    if (!ok) fprintf(stderr,
                     "CRAM rollover %d failed: write=%d close=%d hits=%d readback=%d\n",
                     fault, first_error, close_result, fault_hits-before, failed_readback);
    return ok ? 0 : -1;
}
int main(int argc, char **argv)
{
    if (argc != 2) return 2;
    if (run_case(argv[1], "control", 0, 0, 1) < 0) return 1;
    if (run_case(argv[1], "fault", 1, 0, 1) < 0) return 1;
    if (run_case(argv[1], "flush", 0, 1, 2) < 0) return 1;
    if (run_case(argv[1], "flush-fault", 2, 1, 1) < 0) return 1;
    if (run_rollover(argv[1], 0) < 0) return 1;
    if (run_rollover(argv[1], 1) < 0) return 1;
    return 0;
}