// The heap variant: what create refuses, that a ring whose capacity was a
// number rather than a template argument carries the same traffic, that its
// run-time mask keeps order across the counter wrap and the end of the slots,
// and that try_front names the right element through all of that and after a
// pop that threw.
// The ring tests live in test_spscring.cpp and are unchanged by it.
#include "spscring/spscring.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

#include "harness.hpp"

// The header declares this template and defines it nowhere, so each test binary
// that needs to place the indices brings its own definition.
namespace spscring::detail {

template <typename Ring>
struct test_access {
    // Called before any thread touches the ring, so relaxed stores are enough.
    static void start_indices_at(Ring& queue, std::size_t index) {
        queue.write_.store(index, std::memory_order_relaxed);
        queue.read_.store(index, std::memory_order_relaxed);
    }
};

}  // namespace spscring::detail

namespace {

// A capacity that arrives at run time can be one the queue cannot honour, and
// the only honest answers are the queue that was asked for or none. Zero and
// anything that is not a power of two would break the masking; a byte size that
// overflows size_t would allocate less storage than the capacity promises.
// Nothing is rounded up to the next value that would have worked.
void create_refuses_a_capacity_it_cannot_honour() {
    CHECK(spscring::heap_ring<int>::create(0) == nullptr);
    CHECK(spscring::heap_ring<int>::create(3) == nullptr);
    CHECK(spscring::heap_ring<int>::create(1000) == nullptr);  // not quietly 1024
    // 2^63 slots of two bytes each is 2^64 bytes, which is not a size_t.
    CHECK(spscring::heap_ring<std::uint16_t>::create(std::size_t{1} << 63) == nullptr);
}

struct tracked {
    static int live;
    int value = 0;
    explicit tracked(int v) : value(v) { ++live; }
    tracked(tracked&& other) noexcept : value(other.value) { ++live; }
    tracked(const tracked&) = delete;
    tracked& operator=(const tracked&) = delete;
    ~tracked() { --live; }
};

int tracked::live = 0;

// The slots are allocated once in create; the destructor destroys the elements
// still in them and only then gives the storage back.
void the_destructor_destroys_what_is_still_queued() {
    tracked::live = 0;
    {
        const auto q = spscring::heap_ring<tracked>::create(4);
        CHECK(q != nullptr);
        if (!q) return;
        CHECK(tracked::live == 0);  // creating the ring constructs no T

        for (int i = 0; i < 3; ++i) CHECK(q->try_push(tracked{i}));
        CHECK(tracked::live == 3);

        const auto first = q->try_pop();
        CHECK(first.has_value() && first->value == 0);
    }
    CHECK(tracked::live == 0);
}

// The heap ring masks with a capacity it read from a member, not with a
// constant, so the claim that the counter wrap does not reorder the queue is
// made again here on that path. The indices start six short of the wrap and
// bursts of four, three, two and one run straight through it.
void heap_ring_survives_the_counter_wrap() {
    using int_ring = spscring::heap_ring<int>;
    constexpr std::size_t start = SIZE_MAX - 5;
    // The index after n operations is start + n, which is below start once the
    // counter has gone round.
    const auto past_the_wrap = [](int operations) {
        return start + static_cast<std::size_t>(operations) < start;
    };

    const auto q = int_ring::create(4);
    CHECK(q != nullptr);
    if (!q) return;
    spscring::detail::test_access<int_ring>::start_indices_at(*q, start);
    CHECK(q->empty());

    constexpr int total = 32;
    constexpr int burst_sizes[] = {4, 3, 2, 1};

    int pushed = 0;
    int popped = 0;
    int refusals_before_the_wrap = 0;
    int refusals_after_the_wrap = 0;
    int counts_across_the_wrap = 0;

    for (int burst_index = 0; popped < total; ++burst_index) {
        const int burst = std::min(burst_sizes[burst_index % 4], total - pushed);

        for (int i = 0; i < burst; ++i) CHECK(q->try_push(pushed++));

        // When write_ has passed 0 and read_ has not, this subtracts a huge
        // index from a tiny one and still has to give the true count.
        CHECK(q->size() == static_cast<std::size_t>(burst));
        if (past_the_wrap(pushed) && !past_the_wrap(popped)) ++counts_across_the_wrap;

        if (burst == 4) {
            CHECK(q->full());
            CHECK(!q->try_push(-1));
            if (past_the_wrap(pushed)) {
                ++refusals_after_the_wrap;
            } else {
                ++refusals_before_the_wrap;
            }
        }

        for (int i = 0; i < burst; ++i) {
            const auto value = q->try_pop();
            CHECK(value == popped++);
        }
        CHECK(q->size() == 0);
    }

    CHECK(pushed == total);
    CHECK(q->empty());
    // The run is worthless if it never met the states it is here for.
    CHECK(refusals_before_the_wrap >= 1);
    CHECK(refusals_after_the_wrap >= 1);
    CHECK(counts_across_the_wrap >= 1);
}

// SIZE_MAX is both the last slot of a four-slot ring and the last index before
// the wrap, so a batch of three started there covers slots 3, 0 and 1: the
// array and the counter turn over between its first element and its second.
void heap_ring_batches_straddle_the_wrap_and_the_slot_end() {
    using int_ring = spscring::heap_ring<int>;

    const auto q = int_ring::create(4);
    CHECK(q != nullptr);
    if (!q) return;
    spscring::detail::test_access<int_ring>::start_indices_at(*q, SIZE_MAX);
    CHECK(q->empty());

    const int batch[] = {10, 11, 12};
    CHECK(q->try_push_n(std::begin(batch), 3) == 3);
    CHECK(q->size() == 3);

    std::vector<int> out;
    CHECK(q->try_pop_n(std::back_inserter(out), 3) == 3);
    CHECK(out.size() == 3);
    for (std::size_t i = 0; i < 3; ++i) CHECK(i < out.size() && out[i] == batch[i]);
    CHECK(q->empty());
}

// With one slot the run-time mask is zero and empty and full are one element
// apart, so every push has to wait for the pop before it.
void a_one_slot_heap_ring_alternates() {
    const auto q = spscring::heap_ring<int>::create(1);
    CHECK(q != nullptr);
    if (!q) return;
    CHECK(q->capacity() == 1);

    CHECK(q->try_push(-1));
    CHECK(q->full());
    CHECK(!q->try_push(-2));
    CHECK(q->try_pop() == -1);
    CHECK(q->empty());

    for (int i = 0; i < 1000; ++i) {
        CHECK(q->try_push(i));
        const auto value = q->try_pop();
        CHECK(value == i);
    }
    CHECK(q->empty());
    CHECK(!q->try_pop().has_value());
}

// A look compares the two indices for equality, not for order, so it has to
// find the front while write_ has passed zero and read_ has not. The pointer it
// gave out must also hold while the producer fills every other slot and is then
// refused.
void a_look_follows_the_wrap_and_the_slot_end() {
    using int_ring = spscring::heap_ring<int>;

    const auto q = int_ring::create(4);
    CHECK(q != nullptr);
    if (!q) return;
    spscring::detail::test_access<int_ring>::start_indices_at(*q, SIZE_MAX);
    CHECK(q->try_front() == nullptr);

    CHECK(q->try_push(10));
    const int* const front = q->try_front();
    CHECK(front != nullptr);
    if (front == nullptr) return;
    CHECK(*front == 10);

    for (int i = 11; i <= 13; ++i) CHECK(q->try_push(i));
    CHECK(q->full());
    CHECK(!q->try_push(14));
    CHECK(q->try_front() == front);
    CHECK(*front == 10);
    CHECK(q->size() == 4);  // no look took anything

    for (int expected = 10; expected <= 13; ++expected) {
        const int* const next = q->try_front();
        CHECK(next != nullptr && *next == expected);
        CHECK(q->try_pop() == expected);
    }
    CHECK(q->try_front() == nullptr);
    CHECK(q->empty());
}

// A type whose move out of the slot throws for as long as it is armed. The flag
// is in the element, so a consumer can clear it through try_front.
struct throws_when_armed {
    int value = 0;
    bool armed = false;
    throws_when_armed(int v, bool a) : value(v), armed(a) {}
    throws_when_armed(throws_when_armed&& other) : value(other.value), armed(other.armed) {
        if (other.armed) throw std::runtime_error("armed");
    }
    throws_when_armed(const throws_when_armed&) = delete;
    throws_when_armed& operator=(const throws_when_armed&) = delete;
};

// A pop whose move throws leaves the element queued, so the pointer from the
// look before it still names the front. The pointer is to the element and not
// to a copy, so a change made through it is what the next pop hands back.
void a_look_outlives_a_pop_that_threw() {
    const auto q = spscring::heap_ring<throws_when_armed>::create(2);
    CHECK(q != nullptr);
    if (!q) return;
    CHECK(q->try_emplace(1, true));
    CHECK(q->try_emplace(2, false));

    throws_when_armed* const front = q->try_front();
    CHECK(front != nullptr);
    if (front == nullptr) return;

    bool threw = false;
    try {
        const auto out = q->try_pop();
        CHECK(!out.has_value());  // not reached: the move throws
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    CHECK(q->size() == 2);
    CHECK(q->try_front() == front);
    CHECK(front->value == 1);

    front->armed = false;
    front->value = 7;
    const auto first = q->try_pop();
    CHECK(first.has_value() && first->value == 7);
    const auto second = q->try_pop();
    CHECK(second.has_value() && second->value == 2);
    CHECK(q->try_front() == nullptr);
}

// A batch that throws part way releases what it handed over and no more, so the
// next look finds the very element that stopped it. That is how a consumer
// deals with the element and then resumes the batch.
void a_look_finds_the_element_that_stopped_a_batch() {
    const auto q = spscring::heap_ring<throws_when_armed>::create(4);
    CHECK(q != nullptr);
    if (!q) return;
    CHECK(q->try_emplace(1, false));
    CHECK(q->try_emplace(2, false));
    CHECK(q->try_emplace(3, true));
    CHECK(q->try_emplace(4, false));

    std::vector<throws_when_armed> out;
    out.reserve(4);  // so that no move but the handover itself can throw
    bool threw = false;
    try {
        const std::size_t got = q->try_pop_n(std::back_inserter(out), 4);
        CHECK(got == 0);  // not reached: the third handover throws
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    CHECK(out.size() == 2);
    CHECK(q->size() == 2);

    throws_when_armed* const stopped = q->try_front();
    CHECK(stopped != nullptr);
    if (stopped == nullptr) return;
    CHECK(stopped->value == 3);
    CHECK(stopped->armed);
    stopped->armed = false;

    CHECK(q->try_pop_n(std::back_inserter(out), 4) == 2);
    CHECK(out.size() == 4);
    for (std::size_t i = 0; i < out.size(); ++i) CHECK(out[i].value == static_cast<int>(i) + 1);
    CHECK(q->try_front() == nullptr);
}

// The test that matters, on the type that shares every atomic access with the
// fixed-capacity ring: two real threads, every element accounted for, in order.
void two_threads_lose_nothing_and_reorder_nothing() {
    constexpr int total = 200000;
    const auto q = spscring::heap_ring<std::uint32_t>::create(1024);
    CHECK(q != nullptr);
    if (!q) return;
    CHECK(q->capacity() == 1024);

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q->try_push(static_cast<std::uint32_t>(i))) std::this_thread::yield();
        }
    });

    int received = 0;
    bool ordered = true;
    while (received < total) {
        const auto value = q->try_pop();
        if (!value) {
            std::this_thread::yield();
            continue;
        }
        if (*value != static_cast<std::uint32_t>(received)) ordered = false;
        ++received;
    }
    producer.join();

    CHECK(received == total);
    CHECK(ordered);
    CHECK(q->empty());
}

// With one slot no earlier pop can have seen the next element's index, so the
// look is always the first load to observe it, and reading through the pointer
// rests on the acquire in try_front rather than on one borrowed from try_pop.
void a_consumer_that_looks_first_sees_whole_elements() {
    constexpr int total = 20000;
    const auto q = spscring::heap_ring<int>::create(1);
    CHECK(q != nullptr);
    if (!q) return;

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q->try_push(i)) std::this_thread::yield();
        }
    });

    int received = 0;
    bool looks_agree = true;
    bool pops_agree = true;
    while (received < total) {
        const int* const front = q->try_front();
        if (front == nullptr) {
            std::this_thread::yield();
            continue;
        }
        if (*front != received) looks_agree = false;
        // Only this thread takes elements, so one it has seen is there to pop.
        if (q->try_pop() != received) pops_agree = false;
        ++received;
    }
    producer.join();

    CHECK(received == total);
    CHECK(looks_agree);
    CHECK(pops_agree);
    CHECK(q->try_front() == nullptr);
}

}  // namespace

int main() {
    create_refuses_a_capacity_it_cannot_honour();
    the_destructor_destroys_what_is_still_queued();
    heap_ring_survives_the_counter_wrap();
    heap_ring_batches_straddle_the_wrap_and_the_slot_end();
    a_one_slot_heap_ring_alternates();
    a_look_follows_the_wrap_and_the_slot_end();
    a_look_outlives_a_pop_that_threw();
    a_look_finds_the_element_that_stopped_a_batch();
    two_threads_lose_nothing_and_reorder_nothing();
    a_consumer_that_looks_first_sees_whole_elements();
    return harness::report("spscring heap_ring");
}
