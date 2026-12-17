#include "credit_queue.hpp"
#include "config.h"
#include "fast_map.hpp"
#include "rpc_message.h"
#include <climits>
#include <cstddef>
#include <cstdint>
#include <utility>

#ifdef NANO_LOG_ENABLED
#include "NanoLog.h"
#include "NanoLogCpp17.h"
using namespace NanoLog::LogLevels;
#endif

static inline void log_credits([[maybe_unused]] std::string_view api,
                               [[maybe_unused]] int32_t n) {
#ifdef NANO_LOG_ENABLED
  if (config.is_ingress) {
    return;
  }
  NANO_LOG(NOTICE, "M# %s Measured CREDITS-%.*s T:T %d", config.name.c_str(),
           static_cast<int>(api.size()), api.data(), n);
#endif
}

InnerCreditQueue::InnerCreditQueue(std::vector<std::string> endpoints)
    : queue(endpoints), it(queue.begin()), _size(0) {}

void InnerCreditQueue::push(std::unique_ptr<Buffer> buffer,
                            std::string_view endpoint) {
  queue.get(endpoint).push_back(std::move(buffer));
  _size++;
}

std::unique_ptr<Buffer> InnerCreditQueue::pop(
    int32_t &in_flight, LocalMap<int32_t> &in_flight_per_endpoint,
    int32_t &global_limit, LocalMap<int32_t> &per_endpoint_limit) {
  if (_size == 0) {
    return nullptr;
  }

  auto &init_endpoint = it->key;
  while (1) {
    if (it->value.size() > 0 &&
        in_flight_per_endpoint.get(it->key) < per_endpoint_limit.get(it->key) &&
        in_flight < global_limit) {
      in_flight_per_endpoint.get(it->key)++;
      in_flight++;
      log_credits(it->key, in_flight_per_endpoint.get(it->key));
      auto buffer = std::move(it->value.front());
      it->value.pop_front();
      it++;
      _size--;
      return buffer;
    }

    it++;
    if (it->key == init_endpoint) {
      break;
    }
  }

  return nullptr;
}

CreditQueue::CreditQueue(std::vector<std::string> endpoints, int32_t cpu_count)
    : credit_queue{{{endpoints}, {endpoints}, {endpoints}}},
      weights({16, 4, 1}), it(0), remaining_rounds(weights.at(it)), lock(),
      _size(0), in_flight(0), global_limit(0), in_flight_per_endpoint(endpoints),
      per_endpoint_limit(endpoints) {
  for (size_t i = 0; i < endpoints.size(); i++) {
    in_flight_per_endpoint.set(endpoints.at(i), 0);
    per_endpoint_limit.set(endpoints.at(i), cpu_count * 2 + config.extra_limit);
  }
  auto max_limit = cpu_count * 2 + config.extra_limit;
  auto sum_limit = max_limit * (int)endpoints.size();
  if (config.routing.size() == 0) {
    // for leaf services
    global_limit = max_limit + (int32_t)((float)(sum_limit - max_limit) *
                                      config.over_commitment.value_or(-1));
  } else {
    // for intermediate services
    global_limit = INT_MAX;
  }
}

size_t CreditQueue::size() { return _size.load(); }

void CreditQueue::push(std::unique_ptr<Buffer> buffer,
                       std::string_view endpoint, Priority priority) {
  lock.lock();
  credit_queue.at((size_t)priority).push(std::move(buffer), endpoint);
  lock.unlock();
  _size.fetch_add(1);
}

void CreditQueue::update_endpoint_limit(int32_t limit, std::string_view api) {
  lock.lock();
  per_endpoint_limit.set(api, limit);
  lock.unlock();
  VLOG(1) << "CreditQueue: new endpoint limit. endpoint: " << api
          << ", limit: " << limit;
}

void CreditQueue::update_global_limit(int32_t limit) {
  lock.lock();
  global_limit = limit;
  lock.unlock();
  VLOG(1) << "CreditQueue: new global limit: " << limit;
}

std::unique_ptr<Buffer> CreditQueue::pop() {
  if (_size.load() == 0) {
    return nullptr;
  }

  lock.lock();

  // global limit check
  if (in_flight >= global_limit) {
    lock.unlock();
    return nullptr;
  }

  size_t init_index = it;
  while (1) {
    if (auto buffer = credit_queue.at(it).pop(in_flight, in_flight_per_endpoint,
                                              global_limit, per_endpoint_limit);
        buffer != nullptr) {
      remaining_rounds--;
      if (remaining_rounds == 0) {
        it = (it + 1) % PriorityCount;
        remaining_rounds = weights.at(it);
      }
      _size.fetch_sub(1);
      lock.unlock();
      return buffer;
    }

    // advance iterator
    it = (it + 1) % PriorityCount;
    remaining_rounds = weights.at(it);
    // check for wrap
    if (it == init_index) {
      break;
    }
  }

  lock.unlock();
  return nullptr;
}

void CreditQueue::increment_in_flight(std::string_view api) {
  lock.lock();
  in_flight_per_endpoint.get(api)++;
  in_flight++;
  log_credits(api, in_flight_per_endpoint.get(api));
  lock.unlock();
}

void CreditQueue::decrement_in_flight(std::string_view api) {
  lock.lock();
  in_flight_per_endpoint.get(api)--;
  in_flight--;
  log_credits(api, in_flight_per_endpoint.get(api));
  lock.unlock();
}
