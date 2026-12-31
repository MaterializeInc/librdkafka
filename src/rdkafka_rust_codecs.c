/*
 * librdkafka - Apache Kafka C library
 *
 * Implements librdkafka's internal gzip, Snappy and LZ4 functions on top of
 * the codecs in the `rdkafka-sys` Rust crate. With WITH_RUST_CODECS this file
 * replaces rdgz.c, snappy.c, rdkafka_lz4.c, rdxxhash.c and the bundled lz4.
 */

#include "rdkafka_int.h"
#include "rdkafka_lz4.h"
#include "rdkafka_rust_codecs.h"
#include "rdgz.h"
#include "snappy.h"


void *rd_kafka_rust_codecs_realloc(void *ptr, size_t size) {
        return realloc(ptr, size);
}

void rd_kafka_rust_codecs_free(void *ptr) {
        rd_free(ptr);
}


void *rd_gz_decompress(const void *compressed,
                       int compressed_len,
                       uint64_t *decompressed_lenp) {
        void *out;
        size_t outlen;
        char errstr[128];

        if (compressed_len < 0 ||
            rd_rust_gzip_decompress(compressed, (size_t)compressed_len, &out,
                                    &outlen, errstr, sizeof(errstr)))
                return NULL;

        *decompressed_lenp = outlen;
        return out;
}


int rd_kafka_snappy_init_env_sg(struct snappy_env *env, bool sg) {
        memset(env, 0, sizeof(*env));
        return 0;
}

void rd_kafka_snappy_free_env(struct snappy_env *env) {
}

size_t rd_kafka_snappy_max_compressed_length(size_t source_len) {
        return rd_rust_snappy_max_compressed_length(source_len);
}

bool rd_kafka_snappy_uncompressed_length(const char *buf,
                                         size_t len,
                                         size_t *result) {
        return rd_rust_snappy_uncompressed_length(buf, len, result) == 0;
}

int rd_kafka_snappy_uncompress(const char *compressed,
                               size_t n,
                               char *uncompressed) {
        size_t outsize;

        /* Callers size `uncompressed` with this same function. */
        if (rd_rust_snappy_uncompressed_length(compressed, n, &outsize) ||
            rd_rust_snappy_decompress(compressed, n, uncompressed, outsize))
                return -EIO;
        return 0;
}

char *rd_kafka_snappy_java_uncompress(const char *inbuf,
                                      size_t inlen,
                                      size_t *outlenp,
                                      char *errstr,
                                      size_t errstr_size) {
        void *out;

        if (rd_rust_snappy_java_decompress(inbuf, inlen, &out, outlenp, errstr,
                                           errstr_size))
                return NULL;
        return out;
}

int rd_kafka_snappy_compress_iov(struct snappy_env *env,
                                 const struct iovec *iov_in,
                                 size_t iov_in_cnt,
                                 size_t input_length,
                                 struct iovec *iov_out) {
        if (rd_rust_snappy_compress(iov_in, iov_in_cnt, iov_out->iov_base,
                                    iov_out->iov_len, &iov_out->iov_len))
                return -EIO;
        return 0;
}


rd_kafka_resp_err_t rd_kafka_lz4_decompress(rd_kafka_broker_t *rkb,
                                            int proper_hc,
                                            int64_t Offset,
                                            char *inbuf,
                                            size_t inlen,
                                            void **outbuf,
                                            size_t *outlenp) {
        char errstr[128];

        if (rd_rust_lz4_decompress(proper_hc, inbuf, inlen, outbuf, outlenp,
                                   errstr, sizeof(errstr))) {
                rd_rkb_dbg(rkb, MSG, "LZ4DEC",
                           "Failed to LZ4 (%s HC) decompress message "
                           "(offset %" PRId64 ", %" PRIusz " bytes): %s",
                           proper_hc ? "proper" : "legacy", Offset, inlen,
                           errstr);
                return RD_KAFKA_RESP_ERR__BAD_COMPRESSION;
        }

        return RD_KAFKA_RESP_ERR_NO_ERROR;
}

/* The Rust LZ4 encoder has a single speed, so comp_level has no effect. */
rd_kafka_resp_err_t rd_kafka_lz4_compress(rd_kafka_broker_t *rkb,
                                          int proper_hc,
                                          int comp_level,
                                          rd_slice_t *slice,
                                          void **outbuf,
                                          size_t *outlenp) {
        size_t len     = rd_slice_remains(slice);
        size_t iov_max = slice->buf->rbuf_segment_cnt;
        size_t iov_cnt;
        struct iovec *iov = rd_alloca(sizeof(*iov) * iov_max);
        char errstr[128];

        rd_slice_get_iov(slice, iov, &iov_cnt, iov_max, len);

        if (rd_rust_lz4_compress(proper_hc, iov, iov_cnt, outbuf, outlenp,
                                 errstr, sizeof(errstr))) {
                rd_rkb_dbg(rkb, MSG, "LZ4COMPR",
                           "LZ4 compression of %" PRIusz " bytes failed: %s",
                           len, errstr);
                return RD_KAFKA_RESP_ERR__BAD_COMPRESSION;
        }

        return RD_KAFKA_RESP_ERR_NO_ERROR;
}


/**
 * @brief Compress slice using gzip
 */
rd_kafka_resp_err_t rd_kafka_gzip_compress(rd_kafka_broker_t *rkb,
                                           int comp_level,
                                           rd_slice_t *slice,
                                           void **outbuf,
                                           size_t *outlenp) {
        size_t len     = rd_slice_remains(slice);
        size_t iov_max = slice->buf->rbuf_segment_cnt;
        size_t iov_cnt;
        struct iovec *iov = rd_alloca(sizeof(*iov) * iov_max);
        char errstr[128];

        rd_slice_get_iov(slice, iov, &iov_cnt, iov_max, len);

        if (rd_rust_gzip_compress(comp_level, iov, iov_cnt, outbuf, outlenp,
                                  errstr, sizeof(errstr))) {
                rd_rkb_log(rkb, LOG_ERR, "GZIP",
                           "Failed to gzip-compress %" PRIusz
                           " bytes: %s: sending uncompressed",
                           len, errstr);
                return RD_KAFKA_RESP_ERR__BAD_COMPRESSION;
        }

        return RD_KAFKA_RESP_ERR_NO_ERROR;
}
