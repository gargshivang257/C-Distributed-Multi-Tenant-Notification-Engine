#ifndef ROUTING_AGENT_HPP
#define ROUTING_AGENT_HPP

#include <algorithm>
#include <string>
#include <string_view>
#include "gateway/NotificationPayload.hpp"

class RoutingAgent {
public:
    static RoutingAgent& Instance() {
        static RoutingAgent instance;
        return instance;
    }

    std::string_view DetermineOptimalRoute(const NotificationPayload& payload, double current_sms_latency) const {
        // Rule 1: Intent Analysis - Prioritize high-value transactional tokens [Certain]
        const std::string_view body(payload.body);

        if (ContainsCaseInsensitive(body, "OTP") ||
            ContainsCaseInsensitive(body, "VERIFICATION") ||
            ContainsCaseInsensitive(body, "URGENT")) {

            if (current_sms_latency > 0.100) [[likely]] {
                return "WHATSAPP_SECURE";
            }
            return "SMS_PRIORITY";
        }

        if (ContainsCaseInsensitive(body, "SPAM") ||
            ContainsCaseInsensitive(body, "CONTENT CHUNK")) {
            return "EMAIL_BULK";
        }

        return payload.channel;
    }

private:
    RoutingAgent() = default;

    static constexpr unsigned char AsciiToUpper(unsigned char c) noexcept {
        return (c >= 'a' && c <= 'z') ? static_cast<unsigned char>(c - ('a' - 'A')) : c;
    }

    static bool ContainsCaseInsensitive(std::string_view haystack, std::string_view upper_needle) noexcept {
        auto it = std::search(
            haystack.begin(), haystack.end(),
            upper_needle.begin(), upper_needle.end(),
            [](unsigned char a, unsigned char b) noexcept {
                return AsciiToUpper(a) == b;
            });
        return it != haystack.end();
    }
};

#endif 