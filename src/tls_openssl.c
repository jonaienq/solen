/*
 * OpenSSL 3 C11 FFI shim for solen TLS 1.3 + mTLS + zero-downtime hot-reload.
 *
 * Ownership contract:
 *  - `SSL_CTX *` handles created by `solen_tls_ctx_new_*` are owned by Blood
 *    and released with `solen_tls_ctx_free`. OpenSSL internally reference-counts
 *    `SSL_CTX` per active `SSL *`, so freeing an old `SSL_CTX` after hot-reload
 *    keeps in-flight connections alive until their `SSL *` handles are freed.
 *  - `SSL *` handles created by `solen_tls_conn_new_*` attach to caller-owned
 *    non-blocking socket fds with `BIO_NOCLOSE`; `solen_tls_conn_free` NEVER
 *    closes the underlying socket fd.
 *  - Every fallible entry point clears and populates a thread-local error buffer
 *    readable via `solen_tls_last_error`.
 */

#ifdef __linux__
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <pthread.h>
#include <sched.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif
#endif

#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/statvfs.h>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#define SOLEN_TLS_ERR_BUF_CAP 256u

#define SOLEN_TLS_DONE       1
#define SOLEN_TLS_EOF        0
#define SOLEN_TLS_WANT_READ  (-1)
#define SOLEN_TLS_WANT_WRITE (-2)
#define SOLEN_TLS_ERROR      (-3)

#define SOLEN_TLS_AUTH_NONE     0
#define SOLEN_TLS_AUTH_REQUIRED 1
#define SOLEN_TLS_AUTH_OPTIONAL 2

/* Cap single SSL_read / SSL_write chunk safely below INT_MAX. */
#define SOLEN_TLS_MAX_IO_CHUNK ((uint64_t)1073741824ULL)

static _Thread_local char solen_tls_errbuf[SOLEN_TLS_ERR_BUF_CAP];

static void solen_tls_clear_err(void) {
    ERR_clear_error();
    solen_tls_errbuf[0] = '\0';
}

static void solen_tls_set_err(const char *msg) {
    if (msg == NULL || msg[0] == '\0') {
        msg = "unknown TLS error";
    }
    size_t n = strlen(msg);
    if (n >= sizeof(solen_tls_errbuf)) {
        n = sizeof(solen_tls_errbuf) - 1u;
    }
    memcpy(solen_tls_errbuf, msg, n);
    solen_tls_errbuf[n] = '\0';
}

static void solen_tls_capture_err(const char *fallback) {
    unsigned long code = ERR_get_error();
    if (code != 0UL) {
        ERR_error_string_n(code, solen_tls_errbuf, sizeof(solen_tls_errbuf));
        while (ERR_get_error() != 0UL) {
            /* Drain remaining errors so later calls on this thread start clean. */
        }
        return;
    }
    if (solen_tls_errbuf[0] == '\0') {
        solen_tls_set_err(fallback);
    }
}

static void solen_tls_capture_syscall_err(int saved_errno, const char *fallback) {
    if (ERR_peek_error() != 0UL) {
        solen_tls_capture_err(fallback);
        return;
    }
    if (saved_errno != 0) {
        (void)snprintf(
            solen_tls_errbuf,
            sizeof(solen_tls_errbuf),
            "%s (errno=%d)",
            fallback != NULL ? fallback : "TLS syscall failed",
            saved_errno
        );
        return;
    }
    solen_tls_set_err("unexpected EOF from TLS peer");
}

static int solen_tls_apply_common_ctx_opts(SSL_CTX *ctx, uint64_t extra_opts) {
    if (SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION) != 1) {
        solen_tls_capture_err("SSL_CTX_set_min_proto_version failed");
        return 0;
    }
    uint64_t opts = (uint64_t)SSL_OP_NO_COMPRESSION
        | (uint64_t)SSL_OP_NO_RENEGOTIATION
        | extra_opts;
    (void)SSL_CTX_set_options(ctx, opts);
    (void)SSL_CTX_set_mode(
        ctx,
        SSL_MODE_ENABLE_PARTIAL_WRITE
            | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER
            | SSL_MODE_RELEASE_BUFFERS
    );
    return 1;
}

SSL_CTX *solen_tls_ctx_new_server(
    const char *cert_path,
    const char *key_path,
    const char *ca_path_or_null,
    int32_t require_client_cert
) {
    solen_tls_clear_err();

    if (cert_path == NULL || cert_path[0] == '\0') {
        solen_tls_set_err("server TLS cert_path cannot be empty");
        return NULL;
    }
    if (key_path == NULL || key_path[0] == '\0') {
        solen_tls_set_err("server TLS key_path cannot be empty");
        return NULL;
    }
    if (require_client_cert != SOLEN_TLS_AUTH_NONE
        && require_client_cert != SOLEN_TLS_AUTH_REQUIRED
        && require_client_cert != SOLEN_TLS_AUTH_OPTIONAL)
    {
        solen_tls_set_err("invalid client auth mode");
        return NULL;
    }

    int has_ca = (ca_path_or_null != NULL && ca_path_or_null[0] != '\0');
    if (require_client_cert != SOLEN_TLS_AUTH_NONE && !has_ca) {
        solen_tls_set_err("client certificate authentication requires ca_path");
        return NULL;
    }

    SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
    if (ctx == NULL) {
        solen_tls_capture_err("SSL_CTX_new(TLS_server_method) failed");
        return NULL;
    }

    if (!solen_tls_apply_common_ctx_opts(ctx, (uint64_t)SSL_OP_CIPHER_SERVER_PREFERENCE)) {
        SSL_CTX_free(ctx);
        return NULL;
    }

    if (SSL_CTX_use_certificate_chain_file(ctx, cert_path) != 1) {
        solen_tls_capture_err("failed to load server certificate chain");
        SSL_CTX_free(ctx);
        return NULL;
    }
    if (SSL_CTX_use_PrivateKey_file(ctx, key_path, SSL_FILETYPE_PEM) != 1) {
        solen_tls_capture_err("failed to load server private key");
        SSL_CTX_free(ctx);
        return NULL;
    }
    if (SSL_CTX_check_private_key(ctx) != 1) {
        solen_tls_capture_err("server private key does not match certificate");
        SSL_CTX_free(ctx);
        return NULL;
    }

    if (has_ca) {
        if (SSL_CTX_load_verify_locations(ctx, ca_path_or_null, NULL) != 1) {
            solen_tls_capture_err("failed to load server CA bundle");
            SSL_CTX_free(ctx);
            return NULL;
        }
        if (require_client_cert != SOLEN_TLS_AUTH_NONE) {
            STACK_OF(X509_NAME) *ca_names = SSL_load_client_CA_file(ca_path_or_null);
            if (ca_names == NULL) {
                solen_tls_capture_err("failed to load client CA names");
                SSL_CTX_free(ctx);
                return NULL;
            }
            SSL_CTX_set_client_CA_list(ctx, ca_names);
        }
    }

    if (require_client_cert == SOLEN_TLS_AUTH_REQUIRED) {
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
    } else if (require_client_cert == SOLEN_TLS_AUTH_OPTIONAL) {
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
    } else {
        SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, NULL);
    }

    static const unsigned char sid_ctx[] = "solen-tls-v1";
    if (SSL_CTX_set_session_id_context(ctx, sid_ctx, (unsigned int)(sizeof(sid_ctx) - 1u)) != 1) {
        solen_tls_capture_err("SSL_CTX_set_session_id_context failed");
        SSL_CTX_free(ctx);
        return NULL;
    }

    return ctx;
}

SSL_CTX *solen_tls_ctx_new_client(
    const char *ca_path_or_null,
    const char *cert_path_or_null,
    const char *key_path_or_null
) {
    solen_tls_clear_err();

    int has_cert = (cert_path_or_null != NULL && cert_path_or_null[0] != '\0');
    int has_key = (key_path_or_null != NULL && key_path_or_null[0] != '\0');
    if (has_cert != has_key) {
        solen_tls_set_err("client cert_path and key_path must both be set or both omitted");
        return NULL;
    }

    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    if (ctx == NULL) {
        solen_tls_capture_err("SSL_CTX_new(TLS_client_method) failed");
        return NULL;
    }

    if (!solen_tls_apply_common_ctx_opts(ctx, 0ULL)) {
        SSL_CTX_free(ctx);
        return NULL;
    }

    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
    if (ca_path_or_null != NULL && ca_path_or_null[0] != '\0') {
        if (SSL_CTX_load_verify_locations(ctx, ca_path_or_null, NULL) != 1) {
            solen_tls_capture_err("failed to load client CA bundle");
            SSL_CTX_free(ctx);
            return NULL;
        }
    } else {
        if (SSL_CTX_set_default_verify_paths(ctx) != 1) {
            solen_tls_capture_err("failed to load system default CA bundle");
            SSL_CTX_free(ctx);
            return NULL;
        }
    }

    if (has_cert && has_key) {
        if (SSL_CTX_use_certificate_chain_file(ctx, cert_path_or_null) != 1) {
            solen_tls_capture_err("failed to load client certificate chain");
            SSL_CTX_free(ctx);
            return NULL;
        }
        if (SSL_CTX_use_PrivateKey_file(ctx, key_path_or_null, SSL_FILETYPE_PEM) != 1) {
            solen_tls_capture_err("failed to load client private key");
            SSL_CTX_free(ctx);
            return NULL;
        }
        if (SSL_CTX_check_private_key(ctx) != 1) {
            solen_tls_capture_err("client private key does not match certificate");
            SSL_CTX_free(ctx);
            return NULL;
        }
    }

    return ctx;
}

void solen_tls_ctx_free(SSL_CTX *ctx) {
    if (ctx != NULL) {
        SSL_CTX_free(ctx);
    }
}

static SSL *solen_tls_wrap_fd(SSL_CTX *ctx, int32_t fd) {
    if (ctx == NULL) {
        solen_tls_set_err("TLS context handle is null");
        return NULL;
    }
    if (fd < 0) {
        solen_tls_set_err("invalid negative socket fd");
        return NULL;
    }

    SSL *ssl = SSL_new(ctx);
    if (ssl == NULL) {
        solen_tls_capture_err("SSL_new failed");
        return NULL;
    }
    if (SSL_set_fd(ssl, (int)fd) != 1) {
        solen_tls_capture_err("SSL_set_fd failed");
        SSL_free(ssl);
        return NULL;
    }

    BIO *rbio = SSL_get_rbio(ssl);
    if (rbio != NULL) {
        (void)BIO_set_close(rbio, BIO_NOCLOSE);
    }
    return ssl;
}

SSL *solen_tls_conn_new_server(SSL_CTX *ctx, int32_t fd) {
    solen_tls_clear_err();
    SSL *ssl = solen_tls_wrap_fd(ctx, fd);
    if (ssl == NULL) {
        return NULL;
    }
    SSL_set_accept_state(ssl);
    return ssl;
}

SSL *solen_tls_conn_new_client(SSL_CTX *ctx, int32_t fd, const char *sni_or_ip_or_null) {
    solen_tls_clear_err();
    SSL *ssl = solen_tls_wrap_fd(ctx, fd);
    if (ssl == NULL) {
        return NULL;
    }

    if (sni_or_ip_or_null != NULL && sni_or_ip_or_null[0] != '\0') {
        X509_VERIFY_PARAM *param = SSL_get0_param(ssl);
        if (param == NULL) {
            solen_tls_capture_err("SSL_get0_param failed");
            SSL_free(ssl);
            return NULL;
        }
        /* Strip optional brackets around IPv6 literals (e.g. "[::1]" -> "::1"). */
        char ip_buf[64];
        const char *host = sni_or_ip_or_null;
        size_t host_len = strlen(host);
        if (host_len > 2u && host_len - 2u < sizeof(ip_buf)
            && host[0] == '[' && host[host_len - 1u] == ']')
        {
            memcpy(ip_buf, host + 1u, host_len - 2u);
            ip_buf[host_len - 2u] = '\0';
            host = ip_buf;
        }
        /* Match IP literals via SAN IP (RFC 6066 forbids IP literals in SNI);
         * otherwise match DNS hostname via SAN DNS and send TLS SNI extension. */
        if (X509_VERIFY_PARAM_set1_ip_asc(param, host) != 1) {
            ERR_clear_error();
            X509_VERIFY_PARAM_set_hostflags(param, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
            if (X509_VERIFY_PARAM_set1_host(param, host, 0u) != 1) {
                solen_tls_capture_err("X509_VERIFY_PARAM_set1_host failed");
                SSL_free(ssl);
                return NULL;
            }
            if (SSL_set_tlsext_host_name(ssl, host) != 1) {
                solen_tls_capture_err("SSL_set_tlsext_host_name failed");
                SSL_free(ssl);
                return NULL;
            }
        }
    }

    SSL_set_connect_state(ssl);
    return ssl;
}

int32_t solen_tls_handshake(SSL *ssl) {
    if (ssl == NULL) {
        solen_tls_set_err("TLS connection handle is null");
        return SOLEN_TLS_ERROR;
    }
    solen_tls_clear_err();
    errno = 0;

    int rc = SSL_do_handshake(ssl);
    if (rc == 1) {
        return SOLEN_TLS_DONE;
    }

    int saved_errno = errno;
    int ssl_err = SSL_get_error(ssl, rc);
    if (ssl_err == SSL_ERROR_WANT_READ) {
        return SOLEN_TLS_WANT_READ;
    }
    if (ssl_err == SSL_ERROR_WANT_WRITE) {
        return SOLEN_TLS_WANT_WRITE;
    }
    if (ssl_err == SSL_ERROR_ZERO_RETURN) {
        solen_tls_set_err("peer closed connection during TLS handshake");
        return SOLEN_TLS_ERROR;
    }
    if (ssl_err == SSL_ERROR_SYSCALL) {
        solen_tls_capture_syscall_err(saved_errno, "TLS handshake syscall failed");
        return SOLEN_TLS_ERROR;
    }
    solen_tls_capture_err("TLS handshake failed");
    return SOLEN_TLS_ERROR;
}

int32_t solen_tls_read(SSL *ssl, uint8_t *buf, uint64_t len) {
    if (ssl == NULL) {
        solen_tls_set_err("TLS connection handle is null");
        return SOLEN_TLS_ERROR;
    }
    if (len == 0u) {
        return 0;
    }
    if (buf == NULL) {
        solen_tls_set_err("TLS read buffer is null");
        return SOLEN_TLS_ERROR;
    }

    int chunk = (len > SOLEN_TLS_MAX_IO_CHUNK)
        ? (int)SOLEN_TLS_MAX_IO_CHUNK
        : (int)len;

    solen_tls_clear_err();
    errno = 0;

    int rc = SSL_read(ssl, buf, chunk);
    if (rc > 0) {
        return (int32_t)rc;
    }

    int saved_errno = errno;
    int ssl_err = SSL_get_error(ssl, rc);
    if (ssl_err == SSL_ERROR_ZERO_RETURN) {
        return SOLEN_TLS_EOF;
    }
    if (ssl_err == SSL_ERROR_WANT_READ) {
        return SOLEN_TLS_WANT_READ;
    }
    if (ssl_err == SSL_ERROR_WANT_WRITE) {
        return SOLEN_TLS_WANT_WRITE;
    }
    if (ssl_err == SSL_ERROR_SYSCALL) {
        solen_tls_capture_syscall_err(saved_errno, "TLS read syscall failed");
        return SOLEN_TLS_ERROR;
    }
    solen_tls_capture_err("TLS read failed");
    return SOLEN_TLS_ERROR;
}

int32_t solen_tls_write(SSL *ssl, const uint8_t *buf, uint64_t len) {
    if (ssl == NULL) {
        solen_tls_set_err("TLS connection handle is null");
        return SOLEN_TLS_ERROR;
    }
    if (len == 0u) {
        return 0;
    }
    if (buf == NULL) {
        solen_tls_set_err("TLS write buffer is null");
        return SOLEN_TLS_ERROR;
    }

    int chunk = (len > SOLEN_TLS_MAX_IO_CHUNK)
        ? (int)SOLEN_TLS_MAX_IO_CHUNK
        : (int)len;

    solen_tls_clear_err();
    errno = 0;

    int rc = SSL_write(ssl, buf, chunk);
    if (rc > 0) {
        return (int32_t)rc;
    }

    int saved_errno = errno;
    int ssl_err = SSL_get_error(ssl, rc);
    if (ssl_err == SSL_ERROR_ZERO_RETURN) {
        return SOLEN_TLS_EOF;
    }
    if (ssl_err == SSL_ERROR_WANT_READ) {
        return SOLEN_TLS_WANT_READ;
    }
    if (ssl_err == SSL_ERROR_WANT_WRITE) {
        return SOLEN_TLS_WANT_WRITE;
    }
    if (ssl_err == SSL_ERROR_SYSCALL) {
        solen_tls_capture_syscall_err(saved_errno, "TLS write syscall failed");
        return SOLEN_TLS_ERROR;
    }
    solen_tls_capture_err("TLS write failed");
    return SOLEN_TLS_ERROR;
}

int32_t solen_tls_shutdown(SSL *ssl) {
    if (ssl == NULL) {
        solen_tls_set_err("TLS connection handle is null");
        return SOLEN_TLS_ERROR;
    }
    solen_tls_clear_err();
    errno = 0;

    int rc = SSL_shutdown(ssl);
    if (rc == 1) {
        return SOLEN_TLS_DONE;
    }
    if (rc == 0) {
        return SOLEN_TLS_EOF;
    }

    int saved_errno = errno;
    int ssl_err = SSL_get_error(ssl, rc);
    if (ssl_err == SSL_ERROR_WANT_READ) {
        return SOLEN_TLS_WANT_READ;
    }
    if (ssl_err == SSL_ERROR_WANT_WRITE) {
        return SOLEN_TLS_WANT_WRITE;
    }
    if (ssl_err == SSL_ERROR_ZERO_RETURN) {
        return SOLEN_TLS_DONE;
    }
    if (ssl_err == SSL_ERROR_SYSCALL) {
        solen_tls_capture_syscall_err(saved_errno, "TLS shutdown syscall failed");
        return SOLEN_TLS_ERROR;
    }
    solen_tls_capture_err("TLS shutdown failed");
    return SOLEN_TLS_ERROR;
}

void solen_tls_conn_free(SSL *ssl) {
    if (ssl != NULL) {
        SSL_free(ssl);
    }
}

int32_t solen_tls_pending(const SSL *ssl) {
    if (ssl == NULL) {
        return 0;
    }
    int n = SSL_pending(ssl);
    return n > 0 ? (int32_t)n : 0;
}

int32_t solen_tls_protocol_version(const SSL *ssl) {
    if (ssl == NULL) {
        return 0;
    }
    return (int32_t)SSL_version(ssl);
}

int32_t solen_tls_last_error(uint8_t *buf, uint64_t len) {
    if (buf == NULL || len == 0u) {
        return 0;
    }
    if (solen_tls_errbuf[0] == '\0') {
        solen_tls_capture_err("unknown TLS error");
    }
    size_t msg_len = strlen(solen_tls_errbuf);
    size_t max_copy = (len - 1u < (uint64_t)msg_len) ? (size_t)(len - 1u) : msg_len;
    if (max_copy > 0u) {
        memcpy(buf, solen_tls_errbuf, max_copy);
    }
    buf[max_copy] = '\0';
    return (int32_t)max_copy;
}

int32_t solen_tls_pin_cpu(uint64_t core_id, uint64_t num_cores) {
#ifdef __linux__
    if (num_cores <= 1u) {
        return 0;
    }
    cpu_set_t avail;
    CPU_ZERO(&avail);
    if (sched_getaffinity(0, sizeof(avail), &avail) != 0) {
        return -1;
    }
    uint64_t cpus[1024];
    uint64_t count = 0u;
    for (int c = 0; c < CPU_SETSIZE && count < 1024u; c++) {
        if (CPU_ISSET(c, &avail)) {
            cpus[count++] = (uint64_t)c;
        }
    }
    // Only pin 1:1 when the container owns an exclusive cpuset matching `num_cores`
    // (e.g. Docker `--cpuset-cpus` or Kubernetes Static CPU Manager Guaranteed pods),
    // unless explicitly forced via `SOLEN_PIN_CPUS=1`. Pinning on a shared multi-pod
    // node (`count > num_cores`) collides every co-located pod onto CPUs 0..num_cores-1.
    const char *force_pin = getenv("SOLEN_PIN_CPUS");
    int force = (force_pin != NULL && force_pin[0] == '1' && force_pin[1] == '\0');
    if (count < num_cores || (!force && count != num_cores)) {
        return 0;
    }
    cpu_set_t target;
    CPU_ZERO(&target);
    CPU_SET((int)cpus[core_id % count], &target);
    return pthread_setaffinity_np(pthread_self(), sizeof(target), &target) == 0 ? 1 : -1;
#else
    (void)core_id;
    (void)num_cores;
    return 0;
#endif
}

uint64_t solen_fs_free_bytes(const char *path) {
    if (path == NULL || path[0] == '\0') {
        return 0;
    }
    struct statvfs st;
    if (statvfs(path, &st) != 0) {
        return 0;
    }
    uint64_t avail = (uint64_t)st.f_bavail;
    uint64_t bsize = (uint64_t)(st.f_frsize ? st.f_frsize : st.f_bsize);
    if (bsize == 0) {
        return 0;
    }
    if (avail > UINT64_MAX / bsize) {
        return UINT64_MAX;
    }
    return avail * bsize;
}

uint64_t solen_fs_malloc_trim(void) {
#if defined(__linux__) && defined(__GLIBC__)
    return malloc_trim(0) ? 1u : 0u;
#else
    return 0u;
#endif
}

uint64_t solen_fs_tune_allocator(void) {
#if defined(__linux__) && defined(__GLIBC__)
    /* Pin glibc mmap/trim thresholds to 128 KiB so dynamic threshold inflation
     * (up to 32 MiB on 64-bit Linux) cannot trap freed checkpoint buffers and
     * retired DashTable segments in per-thread arenas under tight cgroup limits. */
    int ok1 = mallopt(M_MMAP_THRESHOLD, 128 * 1024);
    int ok2 = mallopt(M_TRIM_THRESHOLD, 128 * 1024);
    return (ok1 && ok2) ? 1u : 0u;
#else
    return 0u;
#endif
}
