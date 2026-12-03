#pragma once

#include <iostream>
#include <string>

#include <pthread.h>
#include <sched.h>
#if defined(__APPLE__)
#include <pthread/qos.h>
#endif

// Pin the calling thread to `core_id` and raise its scheduling priority.
// Linux: hard CPU affinity + SCHED_FIFO/SCHED_RR (needs CAP_SYS_NICE).
// macOS: no affinity API exists, so request the highest QoS class instead,
// which steers the thread onto performance cores.
inline void pinAndPrioritize(const std::string& who, int core_id, int policy, int priority)
{
#if defined(__linux__)
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    if (pthread_setaffinity_np(pthread_self(), sizeof(cpuset), &cpuset) != 0)
        std::cerr << "[" << who << "] Failed to pin to CPU " << core_id << "\n";

    sched_param sp{};
    sp.sched_priority = priority;
    if (pthread_setschedparam(pthread_self(), policy, &sp) != 0)
        std::cerr << "[" << who << "] Failed to set real-time priority "
                  << "(need CAP_SYS_NICE or run as root)\n";
#elif defined(__APPLE__)
    (void)core_id; (void)policy; (void)priority;
    if (pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0) != 0)
        std::cerr << "[" << who << "] Failed to set QoS class\n";
#else
    (void)who; (void)core_id; (void)policy; (void)priority;
#endif
}
