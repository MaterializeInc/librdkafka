/*
 * librdkafka - Apache Kafka C library
 *
 * Interface to the gzip, Snappy and LZ4 codecs that the `rdkafka-sys` Rust
 * crate implements. Only used when building with WITH_RUST_CODECS.
 */

#ifndef _RDKAFKA_RUST_CODECS_H_
#define _RDKAFKA_RUST_CODECS_H_

#include <stddef.h>
#include <stdint.h>

struct iovec;

/* The one zlib constant that code outside of the codecs uses. */
#define Z_DEFAULT_COMPRESSION (-1)

/*
 * Implemented in Rust.
 *
 * Functions that return an int return 0 on success. On failure they write a
 * nul-terminated message to errstr. Functions with an `outbuf` argument
 * allocate it with rd_kafka_rust_codecs_realloc(), append a nul byte that is
 * not counted in *outlenp, and leave *outbuf NULL on failure.
 */
int rd_rust_gzip_decompress(const void *in,
                            size_t inlen,
                            void **outbuf,
                            size_t *outlenp,
                            char *errstr,
                            size_t errstr_size);
int rd_rust_gzip_compress(int level,
                          const struct iovec *iov,
                          size_t iovcnt,
                          void **outbuf,
                          size_t *outlenp,
                          char *errstr,
                          size_t errstr_size);

/* If !proper_hc the frame header's checksum is computed the way that Kafka
 * before 0.10 did, over the magic number too. */
int rd_rust_lz4_decompress(int proper_hc,
                           const void *in,
                           size_t inlen,
                           void **outbuf,
                           size_t *outlenp,
                           char *errstr,
                           size_t errstr_size);
int rd_rust_lz4_compress(int proper_hc,
                         const struct iovec *iov,
                         size_t iovcnt,
                         void **outbuf,
                         size_t *outlenp,
                         char *errstr,
                         size_t errstr_size);

int rd_rust_snappy_uncompressed_length(const void *in,
                                       size_t inlen,
                                       size_t *outlenp);
size_t rd_rust_snappy_max_compressed_length(size_t len);
int rd_rust_snappy_decompress(const void *in,
                              size_t inlen,
                              void *out,
                              size_t outsize);
/* Expects the chunks that follow the snappy-java header. */
int rd_rust_snappy_java_decompress(const void *in,
                                   size_t inlen,
                                   void **outbuf,
                                   size_t *outlenp,
                                   char *errstr,
                                   size_t errstr_size);
int rd_rust_snappy_compress(const struct iovec *iov,
                            size_t iovcnt,
                            void *out,
                            size_t outsize,
                            size_t *outlenp);

uint32_t rd_rust_crc32(uint32_t crc, const void *data, size_t len);

/*
 * Implemented in C, called from Rust.
 *
 * Buffers cross the language boundary and librdkafka frees them with
 * rd_free(), so they have to come from the allocator that librdkafka's C code
 * was compiled against. That is not necessarily Rust's.
 */
void *rd_kafka_rust_codecs_realloc(void *ptr, size_t size);
void rd_kafka_rust_codecs_free(void *ptr);

#endif /* _RDKAFKA_RUST_CODECS_H_ */
