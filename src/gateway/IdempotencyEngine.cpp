#include "gateway/IdempotencyEngine.hpp"
#include "gateway/Logger.hpp"
#include "gateway/MetricsEngine.hpp"
#include <openssl/evp.h>
#include <cstring>
#include <iomanip>
#include <sstream>

IdempotencyEngine::IdempotencyEngine(std::chrono::seconds entry_ttl,
                                     const std::string& redis_host,
                                     int redis_port,
                                     RedisFallbackPolicy fallback_policy,
                                     size_t lru_capacity)
    : redis_ctx_(nullptr),
      ttl_(entry_ttl),
      fallback_policy_(fallback_policy),
      lru_capacity_(lru_capacity) {

    redis_ctx_ = redisConnect(redis_host.c_str(), redis_port);

    std::stringstream log_builder;
    if (redis_ctx_ == nullptr || redis_ctx_->err) {
        if (redis_ctx_) {
            log_builder << "[REDIS KERNEL] Initial connection failed: " << redis_ctx_->errstr;
            redisFree(redis_ctx_);
            redis_ctx_ = nullptr;
        } else {
            log_builder << "[REDIS KERNEL] Context allocation out-of-memory structural error.";
        }
    } else {
        log_builder << "[REDIS KERNEL] Core driver mapped. Connected to host cluster at " << redis_host << ":" << redis_port;
    }
    SafeLogger::Instance().LogLine(log_builder.str());
}

IdempotencyEngine::~IdempotencyEngine() {
    std::lock_guard<std::mutex> lock(engine_mutex_);
    if (redis_ctx_ != nullptr) {
        redisFree(redis_ctx_);
    }
}

std::string IdempotencyEngine::ComputeSha256(const std::string& input) const {
    EVP_MD_CTX* context = EVP_MD_CTX_new();
    if (!context) return "";

    if (EVP_DigestInit_ex(context, EVP_sha256(), nullptr) != 1 ||
        EVP_DigestUpdate(context, input.c_str(), input.length()) != 1) {
        EVP_MD_CTX_free(context);
        return "";
    }

    unsigned char hash[EVP_MAX_MD_SIZE];
    unsigned int length = 0;

    if (EVP_DigestFinal_ex(context, hash, &length) != 1) {
        EVP_MD_CTX_free(context);
        return "";
    }

    EVP_MD_CTX_free(context);

    std::stringstream hex_stream;
    for (unsigned int i = 0; i < length; ++i) {
        hex_stream << std::hex << std::setw(2) << std::setfill('0') << (int)hash[i];
    }
    return hex_stream.str();
}

bool IdempotencyEngine::TryInsertLocalLru(const std::string& composite_key) {
    if (lru_capacity_ == 0) {
        return false;
    }

    auto now = std::chrono::steady_clock::now();
    auto it = lru_map_.find(composite_key);
    if (it != lru_map_.end()) {
        if (now < it->second->expires_at) {
            lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
            return false; // Duplicate within TTL
        }
        // Expired entry: remove and re-insert below
        lru_list_.erase(it->second);
        lru_map_.erase(it);
    }

    if (lru_list_.size() >= lru_capacity_) {
        const std::string& oldest_key = lru_list_.back().key;
        lru_map_.erase(oldest_key);
        lru_list_.pop_back();
    }

    lru_list_.push_front(LruEntry{composite_key, now + ttl_});
    lru_map_[composite_key] = lru_list_.begin();
    return true;
}

bool IdempotencyEngine::TryInsert(const std::string& key, const std::string& tenant_id) {
    std::lock_guard<std::mutex> lock(engine_mutex_);
    std::string composite_key = "idempotency:" + tenant_id + ":" + key;
    long long ttl_seconds = static_cast<long long>(ttl_.count());

    if (redis_test_hook_) {
        std::optional<bool> hook_res = redis_test_hook_(composite_key, ttl_seconds);
        if (hook_res.has_value()) {
            return *hook_res;
        }
        MetricsEngine::Instance().IncrementIngestionCount(tenant_id, 503);
        if (fallback_policy_ == RedisFallbackPolicy::LOCAL_LRU) {
            return TryInsertLocalLru(composite_key);
        }
        return false;
    }

    if (redis_ctx_ == nullptr) {
        MetricsEngine::Instance().IncrementIngestionCount(tenant_id, 503);
        if (fallback_policy_ == RedisFallbackPolicy::LOCAL_LRU) {
            return TryInsertLocalLru(composite_key);
        }
        return false;
    }

    redisReply* reply = (redisReply*)redisCommand(
        redis_ctx_, "SET %s PENDING NX EX %lld", composite_key.c_str(), ttl_seconds);

    if (reply == nullptr || reply->type == REDIS_REPLY_ERROR) {
        SafeLogger::Instance().LogLine("[REDIS KERNEL] Command error tracking state instance context.");
        if (reply != nullptr) {
            freeReplyObject(reply);
        }
        MetricsEngine::Instance().IncrementIngestionCount(tenant_id, 503);
        if (fallback_policy_ == RedisFallbackPolicy::LOCAL_LRU) {
            return TryInsertLocalLru(composite_key);
        }
        return false;
    }

    bool inserted = false;
    if (reply->type == REDIS_REPLY_STATUS && reply->str != nullptr && std::strcmp(reply->str, "OK") == 0) {
        inserted = true;
    }
    // REDIS_REPLY_NIL means key already exists -> inserted remains false
    freeReplyObject(reply);
    return inserted;
}

std::optional<std::string> IdempotencyEngine::GetCachedResponse(const std::string& key) {
    (void)key;
    return std::nullopt;
}

void IdempotencyEngine::UpdateStatus(const std::string& key, const std::string& response_body) {
    std::lock_guard<std::mutex> lock(engine_mutex_);
    if (redis_ctx_ == nullptr) return;

    // Updates state data directly inside the global remote memory footprint
    redisReply* reply = (redisReply*)redisCommand(redis_ctx_, "SET %s %s KEEPTTL", key.c_str(), response_body.c_str());
    if (reply != nullptr) {
        freeReplyObject(reply);
    }
}

size_t IdempotencyEngine::LocalCacheSize() const {
    std::lock_guard<std::mutex> lock(engine_mutex_);
    return lru_map_.size();
}

void IdempotencyEngine::SetRedisHookForTesting(RedisSetNxExHook hook) {
    std::lock_guard<std::mutex> lock(engine_mutex_);
    redis_test_hook_ = std::move(hook);
}