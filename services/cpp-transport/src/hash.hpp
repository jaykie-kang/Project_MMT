/** hash.hpp - SHA-256 qua OpenSSL EVP. */
#pragma once
#include <openssl/evp.h>
#include <cstdio>
#include <string>

class Sha256 {
 public:
  Sha256() : ctx_(EVP_MD_CTX_new()) { EVP_DigestInit_ex(ctx_, EVP_sha256(), nullptr); }
  ~Sha256() { EVP_MD_CTX_free(ctx_); }
  Sha256(const Sha256 &) = delete;
  Sha256 &operator=(const Sha256 &) = delete;

  void update(const void *d, size_t n) { EVP_DigestUpdate(ctx_, d, n); }

  /** Kết thúc và trả về hex lowercase (64 ký tự). */
  std::string hex() {
    unsigned char md[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    EVP_DigestFinal_ex(ctx_, md, &len);
    std::string out;
    char b[3];
    for (unsigned i = 0; i < len; ++i) { std::snprintf(b, sizeof b, "%02x", md[i]); out += b; }
    return out;
  }

 private:
  EVP_MD_CTX *ctx_;
};

inline std::string sha256_hex(const void *d, size_t n) {
  Sha256 h; h.update(d, n); return h.hex();
}
