#include "config.h"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <dirent.h>
#include <fstream>
#include <glog/logging.h>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <utility>
#include <yaml-cpp/yaml.h>

#ifdef NANO_LOG_ENABLED
#include "NanoLog.h"
#include "NanoLogCpp17.h"
using namespace NanoLog::LogLevels;

static void nanolog_atexit_sync() { NanoLog::sync(); }

static void nanolog_on_sigterm(int /*sig*/) {
  NanoLog::sync();
  _exit(128 + 15);
}
#endif

using Clock = std::chrono::steady_clock;

constexpr int kMinCores = 1;
constexpr int kMaxCores = 8;
constexpr const char *kAppCommand = "./main";
constexpr auto kEnforceInterval = std::chrono::milliseconds(200);
constexpr auto kHpaPeriod = std::chrono::seconds(15);
constexpr auto kHpaScaleDownWindow = std::chrono::seconds(300);
constexpr double kHpaTolerance = 0.1;
constexpr int kHpaMaxScaleUpFactor = 2;

static std::string service_name;
static std::string cpu_max_path;
static long cpu_period_us = 100000;
static int cores = 0;

static std::string read_file(const std::string &path) {
  std::ifstream file(path);
  std::stringstream content;
  content << file.rdbuf();
  std::string text = content.str();
  while (!text.empty() && text.back() == '\n') {
    text.pop_back();
  }
  return text;
}

static void write_file(const std::string &path, const std::string &text) {
  std::ofstream file(path);
  file << text;
  file.flush();
  if (!file) {
    LOG(FATAL) << "write " << path << ": " << strerror(errno);
  }
}

static std::string find_app_cgroup_path() {
  for (int attempt = 0; attempt < 600; attempt++) {
    DIR *proc = opendir("/proc");
    if (proc == nullptr) {
      LOG(FATAL) << "opendir /proc: " << strerror(errno);
    }
    std::string cgroup_path;
    while (dirent *entry = readdir(proc)) {
      std::string pid_dir = std::string("/proc/") + entry->d_name;
      std::string cmdline = read_file(pid_dir + "/cmdline");
      if (cmdline.substr(0, cmdline.find('\0')) == kAppCommand) {
        std::string cgroup = read_file(pid_dir + "/cgroup");
        cgroup_path = "/sys/fs/cgroup" + cgroup.substr(cgroup.find("::") + 2);
        break;
      }
    }
    closedir(proc);
    if (!cgroup_path.empty()) {
      return cgroup_path;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  LOG(FATAL) << "no process '" << kAppCommand << "' found";
  return "";
}

static long read_cpu_usage_us(const std::string &cpu_stat_path) {
  std::istringstream cpu_stat(read_file(cpu_stat_path));
  std::string key;
  long value = 0;
  while (cpu_stat >> key >> value) {
    if (key == "usage_usec") {
      return value;
    }
  }
  LOG(FATAL) << "no usage_usec in " << cpu_stat_path;
  return 0;
}

static std::string cpu_max_value() {
  return std::to_string(cores * cpu_period_us) + " " + std::to_string(cpu_period_us);
}

static void set_cores(int new_cores) {
  new_cores = std::clamp(new_cores, kMinCores, kMaxCores);
  if (new_cores == cores) {
    return;
  }
  LOG(INFO) << service_name << " cores " << cores << " -> " << new_cores;
  cores = new_cores;
  write_file(cpu_max_path, cpu_max_value());

  std::string tmp_path = std::string(kCoresFile) + ".tmp";
  write_file(tmp_path, std::to_string(cores));
  if (rename(tmp_path.c_str(), kCoresFile) != 0) {
    LOG(FATAL) << "rename " << tmp_path << ": " << strerror(errno);
  }
#ifdef NANO_LOG_ENABLED
  NANO_LOG(NOTICE, "M# %s Measured CORES T:T %d", service_name.c_str(), cores);
#endif
}

int main(int argc, char *argv[]) {
  google::InitGoogleLogging(argv[0]);
  google::InstallFailureSignalHandler();
  if (argc != 2) {
    LOG(FATAL) << "Usage: " << argv[0] << " <config_file>";
  }

#ifdef NANO_LOG_ENABLED
  NanoLog::setLogFile("/compressedLog");
  NanoLog::preallocate();
  NanoLog::setLogLevel(NOTICE);
  std::signal(SIGTERM, nanolog_on_sigterm);
  std::atexit(nanolog_atexit_sync);
#endif

  YAML::Node config_node = YAML::LoadFile(argv[1]);
  service_name = config_node["name"].as<std::string>();
  int initial_cores = config_node["cpu_count"].as<int>();
  double target_utilization = config_node["hpa_target"] ? config_node["hpa_target"].as<double>() : 0.8;
  LOG(INFO) << "autoscaler " << service_name << ": cores " << initial_cores << ", hpa_target " << target_utilization;

  std::string cgroup_path = find_app_cgroup_path();
  cpu_max_path = cgroup_path + "/cpu.max";
  std::string cpu_stat_path = cgroup_path + "/cpu.stat";
  long cpu_limit_us = 0;
  std::istringstream(read_file(cpu_max_path)) >> cpu_limit_us >> cpu_period_us;
  if (cpu_limit_us <= 0) {
    LOG(FATAL) << cpu_max_path << ": the app container has no CPU limit";
  }
  set_cores(initial_cores);

  long last_usage_us = read_cpu_usage_us(cpu_stat_path);
  Clock::time_point last_hpa_time = Clock::now();
  std::deque<std::pair<Clock::time_point, int>> recommendations{{last_hpa_time, cores}};
  while (true) {
    std::this_thread::sleep_for(kEnforceInterval);
    if (read_file(cpu_max_path) != cpu_max_value()) {
      write_file(cpu_max_path, cpu_max_value());
    }

    Clock::time_point now = Clock::now();
    if (now - last_hpa_time < kHpaPeriod) {
      continue;
    }
    long usage_us = read_cpu_usage_us(cpu_stat_path);
    double elapsed_us = std::chrono::duration<double, std::micro>(now - last_hpa_time).count();
    double utilization = (double)(usage_us - last_usage_us) / (elapsed_us * cores);
    last_usage_us = usage_us;
    last_hpa_time = now;

    double ratio = utilization / target_utilization;
    int desired_cores = cores;
    if (std::abs(ratio - 1.0) > kHpaTolerance) {
      desired_cores = (int)std::ceil(cores * ratio);
    }
    recommendations.emplace_back(now, desired_cores);
    while (now - recommendations.front().first > kHpaScaleDownWindow) {
      recommendations.pop_front();
    }

    int new_cores = desired_cores;
    if (desired_cores > cores) {
      new_cores = std::min(desired_cores, kHpaMaxScaleUpFactor * cores);
    } else if (desired_cores < cores) {
      int highest_recommendation = 0;
      for (const auto &[time, recommended_cores] : recommendations) {
        highest_recommendation = std::max(highest_recommendation, recommended_cores);
      }
      new_cores = std::min(highest_recommendation, cores);
    }
    LOG(INFO) << service_name << " hpa utilization " << utilization << " desired " << desired_cores << " -> " << new_cores;
#ifdef NANO_LOG_ENABLED
    NANO_LOG(NOTICE, "M# %s Measured UTIL N:N %f", service_name.c_str(), utilization);
#endif
    set_cores(new_cores);
  }
}
