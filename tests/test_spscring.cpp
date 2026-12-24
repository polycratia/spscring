#include "spscring/spscring.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "harness.hpp"

// The header declares this template and defines it nowhere, so the definition
// below is the only one that exists and it exists only here.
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

void an_empty_queue_gives_nothing() {
    spscring::ring<int, 4> q;
    CHECK(q.empty());
    CHECK(!q.full());
    CHECK(q.size() == 0);
    CHECK(!q.try_pop().has_value());
}

void it_keeps_order() {
    spscring::ring<int, 8> q;
    for (int i = 0; i < 5; ++i) CHECK(q.try_push(i));

    for (int i = 0; i < 5; ++i) {
        const auto value = q.try_pop();
        CHECK(value == i);
    }
    CHECK(q.empty());
}

// A full queue must refuse rather than overwrite: dropping the oldest element
// silently is a different data structure, and callers rarely want it.
void a_full_queue_refuses() {
    spscring::ring<int, 4> q;
    for (int i = 0; i < 4; ++i) CHECK(q.try_push(i));

    CHECK(q.full());
    CHECK(!q.try_push(99));
    CHECK(q.size() == 4);

    // Taking one makes room for exactly one.
    CHECK(q.try_pop() == 0);
    CHECK(q.try_push(99));
    CHECK(!q.try_push(100));
}

// One is a power of two, so it is a capacity the ring accepts, and it is the
// one where the mask is zero and empty and full are one element apart. Every
// entry point has to agree about that, including the batches.
void the_smallest_capacity_is_one_slot() {
    spscring::ring<int, 1> q;
    CHECK(q.capacity() == 1);
    CHECK(q.empty());
    CHECK(!q.full());

    CHECK(q.try_push(1));
    CHECK(q.full());
    CHECK(q.size() == 1);
    CHECK(!q.try_push(2));

    const int values[] = {2, 3, 4};
    CHECK(q.try_push_n(std::begin(values), 3) == 0);  // no room for any of them
    CHECK(q.try_pop() == 1);
    CHECK(q.empty());

    CHECK(q.try_push_n(std::begin(values), 3) == 1);  // asked for three, took one
    int out[3] = {};
    CHECK(q.try_pop_n(out, 3) == 1);
    CHECK(out[0] == 2);
    CHECK(q.empty());
    CHECK(q.try_pop_n(out, 3) == 0);
}

// The slots are raw storage, so an empty queue has no element to point at -
// neither before the first push nor once the last element has been taken.
void an_empty_queue_has_no_front() {
    spscring::ring<int, 4> q;
    CHECK(q.try_front() == nullptr);

    CHECK(q.try_push(1));
    CHECK(q.try_pop() == 1);
    CHECK(q.try_front() == nullptr);
}

// Looking takes nothing: the count stays where it was, a second look finds the
// same element, and the pop that follows returns the one that was looked at.
void the_front_is_what_the_next_pop_returns() {
    spscring::ring<int, 4> q;
    CHECK(q.try_push(1));
    CHECK(q.try_push(2));

    const int* const front = q.try_front();
    CHECK(front != nullptr);
    CHECK(front != nullptr && *front == 1);
    CHECK(q.size() == 2);
    CHECK(q.try_front() == front);

    CHECK(q.try_pop() == 1);
    const int* const next = q.try_front();
    CHECK(next != nullptr && *next == 2);
    CHECK(q.size() == 1);
}

// The front is found through the same mask as a pop, so it has to step from the
// last slot of the array to the first along with the queue.
void the_front_follows_the_queue_across_the_end() {
    spscring::ring<int, 4> q;

    // Bring both indices to 3, so the next four elements are in slots 3, 0, 1
    // and 2.
    for (int i = 0; i < 3; ++i) {
        CHECK(q.try_push(i));
        CHECK(q.try_pop() == i);
    }

    for (int i = 10; i < 14; ++i) CHECK(q.try_push(i));
    CHECK(q.full());
    for (int i = 10; i < 14; ++i) {
        const int* const front = q.try_front();
        CHECK(front != nullptr && *front == i);
        CHECK(q.try_pop() == i);
    }
    CHECK(q.try_front() == nullptr);
}

// The indices count forever and are masked at use, so the queue has to survive
// far more pushes than it has slots.
void it_wraps_many_times() {
    spscring::ring<int, 4> q;
    for (int round = 0; round < 1000; ++round) {
        CHECK(q.try_push(round));
        const auto value = q.try_pop();
        CHECK(value == round);
    }
    CHECK(q.empty());
}

// The counter itself wraps at 2^64, and a capacity that is not a power of two
// would put that wrap in the middle of a lap of the slots and reorder the queue
// exactly once. Reaching the wrap honestly takes 2^64 pushes, so the indices
// start six short of it instead, and the queue then runs bursts of four, three,
// two and one straight through it.
void it_survives_the_counter_wrap() {
    using small_ring = spscring::ring<int, 4>;
    constexpr std::size_t start = SIZE_MAX - 5;
    // The index after n operations is start + n, which is below start once the
    // counter has gone round.
    const auto past_the_wrap = [](int operations) {
        return start + static_cast<std::size_t>(operations) < start;
    };

    small_ring q;
    spscring::detail::test_access<small_ring>::start_indices_at(q, start);
    CHECK(q.empty());

    constexpr int total = 32;
    constexpr int burst_sizes[] = {4, 3, 2, 1};

    int pushed = 0;
    int popped = 0;
    int refusals_before_the_wrap = 0;
    int refusals_after_the_wrap = 0;
    int counts_across_the_wrap = 0;

    for (int burst_index = 0; popped < total; ++burst_index) {
        const int burst = std::min(burst_sizes[burst_index % 4], total - pushed);

        for (int i = 0; i < burst; ++i) CHECK(q.try_push(pushed++));
        CHECK(q.size() == static_cast<std::size_t>(burst));

        if (past_the_wrap(pushed) && !past_the_wrap(popped)) {
            // write_ has passed 0 and read_ has not, so size() subtracts a huge
            // index from a tiny one. Unsigned arithmetic makes that the true
            // count, not a number near 2^64.
            CHECK(q.size() == static_cast<std::size_t>(burst));
            ++counts_across_the_wrap;
        }

        if (burst == static_cast<int>(q.capacity())) {
            // Full on both sides of the wrap means refusing on both sides.
            CHECK(!q.try_push(-1));
            if (past_the_wrap(pushed)) {
                ++refusals_after_the_wrap;
            } else {
                ++refusals_before_the_wrap;
            }
        }

        for (int i = 0; i < burst; ++i) {
            const auto value = q.try_pop();
            CHECK(value == popped++);
        }
        CHECK(q.size() == 0);
    }

    CHECK(q.empty());
    // The run is worthless if it never reached the wrap, or reached it with the
    // queue empty on both occasions it mattered.
    CHECK(past_the_wrap(pushed));
    CHECK(refusals_before_the_wrap >= 1);
    CHECK(refusals_after_the_wrap >= 1);
    CHECK(counts_across_the_wrap >= 1);
}

// One move construction into the slot on the way in, one move construction out
// of it on the way out. Any more than that is a move the caller is paying for
// and cannot see.
void it_moves_rather_than_copies() {
    struct counted {
        int value = 0;
        int moves = 0;
        explicit counted(int v) : value(v) {}
        counted(counted&& other) noexcept : value(other.value), moves(other.moves + 1) {}
        counted(const counted&) = delete;
        counted& operator=(const counted&) = delete;
    };

    spscring::ring<counted, 4> q;
    CHECK(q.try_push(counted{7}));
    const auto out = q.try_pop();
    CHECK(out.has_value());
    CHECK(out->value == 7);
    CHECK(out->moves == 2);
}

// A type that counts how many of itself are alive, so a test can ask when the
// queue builds an element and when it takes it apart.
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

// An element lives from its push to its pop. The slots are raw storage, so a
// fresh ring holds nothing, and a popped element is destroyed as it leaves
// rather than lingering in its slot until some later push overwrites it.
void an_element_lives_from_push_to_pop() {
    tracked::live = 0;
    {
        spscring::ring<tracked, 4> q;
        CHECK(tracked::live == 0);  // constructing the ring constructs no T

        for (int i = 0; i < 3; ++i) CHECK(q.try_push(tracked{i}));
        CHECK(tracked::live == 3);  // the three temporaries are gone; the queue's three are not

        {
            const auto first = q.try_pop();
            CHECK(first.has_value() && first->value == 0);
            CHECK(tracked::live == 3);  // two queued and the one in hand
        }
        CHECK(tracked::live == 2);  // the popped slot holds nothing
        CHECK(q.size() == 2);
    }
    CHECK(tracked::live == 0);  // destroying a queue destroys what is in it
}

// try_pop_n runs ~T() on every slot it empties, exactly as try_pop does, so a
// batch pop hands the elements over and leaves nothing alive behind them. An
// implementation that only advanced read_ would pass every ordering test here
// and leak an element per pop.
void a_batch_pop_destroys_every_slot_it_empties() {
    tracked::live = 0;
    {
        spscring::ring<tracked, 4> q;
        for (int i = 0; i < 4; ++i) CHECK(q.try_push(tracked{i}));
        CHECK(tracked::live == 4);

        {
            std::vector<tracked> taken;
            taken.reserve(3);
            CHECK(q.try_pop_n(std::back_inserter(taken), 3) == 3);
            CHECK(taken.size() == 3);
            CHECK(taken.size() == 3 && taken[0].value == 0 && taken[2].value == 2);
            CHECK(tracked::live == 4);  // three in hand and one still queued
        }
        CHECK(tracked::live == 1);  // the slots were emptied, not merely handed over
        CHECK(q.size() == 1);
    }
    CHECK(tracked::live == 0);
}

// Nothing in the queue default-constructs a T, so a type without a default
// constructor is a type the queue can carry.
struct no_default {
    int value;
    explicit no_default(int v) : value(v) {}
    no_default(no_default&&) noexcept = default;
};

static_assert(!std::is_default_constructible_v<no_default>,
              "the point of this type is that it has no default constructor");

void a_type_without_a_default_constructor_makes_the_round_trip() {
    spscring::ring<no_default, 4> q;
    CHECK(q.try_push(no_default{7}));
    const auto out = q.try_pop();
    CHECK(out.has_value());
    CHECK(out->value == 7);
    CHECK(q.empty());
}

// A move constructor that runs out of permission, so a test can ask what the
// queue has already published by the time the move throws. Both a push and a
// pop move-construct, so each costs one unit of the budget.
int move_budget = 0;

struct fragile {
    int value = 0;
    explicit fragile(int v) : value(v) {}
    fragile(fragile&& other) : value(other.value) {
        if (move_budget == 0) throw std::runtime_error("no moves left");
        --move_budget;
    }
    fragile(const fragile&) = delete;
    fragile& operator=(const fragile&) = delete;
};

// try_pop moves the element out of the slot exactly once, and does it before
// the release store that hands the slot back. A move that throws therefore
// leaves the element queued, where a second move after the store would throw
// with the queue already counting the element as popped - and lose it.
void a_failed_move_leaves_the_element_queued() {
    spscring::ring<fragile, 4> queued;
    move_budget = 2;  // one construction into a slot per push
    CHECK(queued.try_push(fragile{0}));
    CHECK(queued.try_push(fragile{1}));

    // One move is a pop's whole budget, and all a pop should need.
    move_budget = 1;
    bool moved_once = true;
    try {
        const std::optional<fragile> first = queued.try_pop();
        CHECK(first.has_value() && first->value == 0);
    } catch (const std::runtime_error&) {
        moved_once = false;
    }
    CHECK(moved_once);
    CHECK(queued.size() == 1);

    move_budget = 1;
    const std::optional<fragile> second = queued.try_pop();
    CHECK(second.has_value() && second->value == 1);
    CHECK(queued.empty());

    // No budget at all: the move throws while the element still belongs to the
    // queue, so both are still there and a retry gets the first one.
    spscring::ring<fragile, 4> stuck;
    move_budget = 2;
    CHECK(stuck.try_push(fragile{0}));
    CHECK(stuck.try_push(fragile{1}));

    move_budget = 0;
    bool threw = false;
    try {
        const std::optional<fragile> nothing = stuck.try_pop();
        CHECK(!nothing.has_value());  // not reached: the move had no budget
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    CHECK(stuck.size() == 2);

    move_budget = 1;
    const std::optional<fragile> retried = stuck.try_pop();
    CHECK(retried.has_value() && retried->value == 0);
    CHECK(stuck.size() == 1);
}

// A batch lands in consecutive slots and wraps past the end of the array, so
// the batch worth testing is the one that straddles it: both halves have to
// come back in the order they went in.
void a_batch_straddling_the_end_keeps_order() {
    spscring::ring<int, 8> q;

    // Bring both indices to 6, so a batch of seven covers slots 6, 7, 0, 1, 2,
    // 3 and 4.
    const int warmup[] = {0, 1, 2, 3, 4, 5};
    int drained[6] = {};
    CHECK(q.try_push_n(std::begin(warmup), 6) == 6);
    CHECK(q.try_pop_n(drained, 6) == 6);
    CHECK(drained[5] == 5);
    CHECK(q.empty());

    const int batch[] = {10, 11, 12, 13, 14, 15, 16};
    CHECK(q.try_push_n(std::begin(batch), 7) == 7);
    CHECK(q.size() == 7);

    std::vector<int> out;
    CHECK(q.try_pop_n(std::back_inserter(out), 7) == 7);
    CHECK(out.size() == 7);
    for (std::size_t i = 0; i < 7; ++i) CHECK(i < out.size() && out[i] == batch[i]);
    CHECK(q.empty());
}

// A batch push takes the room there is and says how much that was. A full queue
// has none, and neither a refused batch nor a zero-length call stores to an
// index.
void a_full_queue_returns_zero_from_a_batch_push() {
    spscring::ring<int, 4> q;
    const int values[] = {0, 1, 2, 3, 4, 5};
    int out[4] = {};

    CHECK(q.try_push_n(std::begin(values), 6) == 4);  // asked for six, took four
    CHECK(q.full());
    CHECK(q.try_push_n(std::begin(values), 2) == 0);
    CHECK(q.size() == 4);
    CHECK(q.try_push_n(std::begin(values), 0) == 0);
    CHECK(q.try_pop_n(out, 0) == 0);
    CHECK(q.size() == 4);

    CHECK(q.try_pop_n(out, 10) == 4);  // asked for ten, got what was there
    for (int i = 0; i < 4; ++i) CHECK(out[i] == i);
    CHECK(q.empty());
    CHECK(q.try_pop_n(out, 4) == 0);
}

// The batch functions do their index arithmetic themselves - a free count, a
// clamp, and one store of write_ + count - so the wrap of the counter has to
// fall inside a batch at least once. Two short of 2^64, a batch of four covers
// slots 2, 3, 0 and 1 and leaves write_ at 2 while read_ is still just below
// the wrap: both the array and the counter turn over inside the one store.
void a_batch_straddles_the_counter_wrap() {
    using small_ring = spscring::ring<int, 4>;
    constexpr std::size_t start = SIZE_MAX - 1;

    small_ring q;
    spscring::detail::test_access<small_ring>::start_indices_at(q, start);
    CHECK(q.empty());

    const int up_to_the_wrap[] = {10, 11};
    CHECK(q.try_push_n(std::begin(up_to_the_wrap), 2) == 2);
    CHECK(q.size() == 2);  // write_ is exactly 0 now and read_ is SIZE_MAX - 1

    const int past_the_wrap[] = {12, 13};
    CHECK(q.try_push_n(std::begin(past_the_wrap), 2) == 2);
    CHECK(q.size() == 4);
    CHECK(q.full());
    CHECK(q.try_push_n(std::begin(past_the_wrap), 2) == 0);  // full reads the same either side

    const int expected[] = {10, 11, 12, 13};
    std::vector<int> out;
    CHECK(q.try_pop_n(std::back_inserter(out), 4) == 4);
    CHECK(out.size() == 4);
    for (std::size_t i = 0; i < 4; ++i) CHECK(i < out.size() && out[i] == expected[i]);
    CHECK(q.empty());

    // Both indices are past the wrap, and the queue is an ordinary one again.
    const int after[] = {20, 21, 22};
    CHECK(q.try_push_n(std::begin(after), 3) == 3);
    out.clear();
    CHECK(q.try_pop_n(std::back_inserter(out), 3) == 3);
    CHECK(out.size() == 3);
    for (std::size_t i = 0; i < 3; ++i) CHECK(i < out.size() && out[i] == after[i]);
    CHECK(q.empty());
}

// A copy constructor that runs out of permission on its third use, so a test
// can ask what a half-built batch left behind.
int construction_budget = 0;

struct brittle {
    static int live;
    int value = 0;
    explicit brittle(int v) : value(v) { ++live; }
    brittle(const brittle& other) : value(other.value) {
        if (construction_budget == 0) throw std::runtime_error("no constructions left");
        --construction_budget;
        ++live;
    }
    brittle& operator=(const brittle&) = delete;
    ~brittle() { --live; }
};

int brittle::live = 0;

// A batch is all or nothing: the elements already built in the throwing call
// are destroyed and write_ never moves, so the consumer sees neither a short
// batch nor a slot it should not touch.
void a_throwing_construction_leaves_the_batch_unpublished() {
    brittle::live = 0;
    {
        spscring::ring<brittle, 8> q;
        std::vector<brittle> source;
        source.reserve(5);  // no reallocation, so only the int constructor runs
        for (int i = 0; i < 5; ++i) source.emplace_back(i);
        CHECK(brittle::live == 5);

        construction_budget = 2;  // the third construction throws
        bool threw = false;
        try {
            const std::size_t pushed = q.try_push_n(source.begin(), 5);
            CHECK(pushed == 0);  // not reached
        } catch (const std::runtime_error&) {
            threw = true;
        }
        CHECK(threw);
        CHECK(q.size() == 0);
        CHECK(q.empty());
        CHECK(brittle::live == 5);  // the two that were built are gone again
        CHECK(!q.try_pop().has_value());

        // The queue is untouched rather than wounded: the same batch goes
        // through once there is budget for it.
        construction_budget = 5;
        CHECK(q.try_push_n(source.begin(), 5) == 5);
        CHECK(q.size() == 5);
        CHECK(brittle::live == 10);
    }
    CHECK(brittle::live == 0);
}

// The first element of the batch is the edge of that path: there is nothing to
// unwind, and the loop that destroys what was built must run zero times rather
// than once on a count that has just gone round to SIZE_MAX.
void a_construction_that_throws_at_once_builds_nothing() {
    brittle::live = 0;
    {
        spscring::ring<brittle, 8> q;
        std::vector<brittle> source;
        source.reserve(3);
        for (int i = 0; i < 3; ++i) source.emplace_back(i);
        CHECK(brittle::live == 3);

        construction_budget = 0;  // the first construction throws
        bool threw = false;
        try {
            const std::size_t pushed = q.try_push_n(source.begin(), 3);
            CHECK(pushed == 0);  // not reached
        } catch (const std::runtime_error&) {
            threw = true;
        }
        CHECK(threw);
        CHECK(q.empty());
        CHECK(brittle::live == 3);  // nothing was built, so nothing was destroyed
        CHECK(!q.try_pop().has_value());

        construction_budget = 3;
        CHECK(q.try_push_n(source.begin(), 3) == 3);
        CHECK(q.size() == 3);
        CHECK(brittle::live == 6);
    }
    CHECK(brittle::live == 0);
}

// An output iterator that runs out of permission, so a test can ask which
// elements the queue has given up by the time the handover throws.
int handovers_allowed = 0;

struct brittle_sink {
    using iterator_category = std::output_iterator_tag;
    using value_type = void;
    using difference_type = std::ptrdiff_t;
    using pointer = void;
    using reference = void;

    std::vector<int>* received = nullptr;

    brittle_sink& operator*() { return *this; }
    brittle_sink& operator++() { return *this; }
    brittle_sink& operator=(int value) {
        if (handovers_allowed == 0) throw std::runtime_error("no room left");
        --handovers_allowed;
        received->push_back(value);
        return *this;
    }
};

// An element written to out has left the queue, so the one store on the way out
// has to release exactly those - no more, so nothing is delivered twice, and no
// fewer, so nothing is counted as queued that the caller already holds.
void a_throwing_handover_releases_only_what_was_taken() {
    spscring::ring<int, 8> q;
    const int values[] = {0, 1, 2, 3, 4};
    CHECK(q.try_push_n(std::begin(values), 5) == 5);

    std::vector<int> taken;
    handovers_allowed = 2;  // the third handover throws
    bool threw = false;
    try {
        const std::size_t popped = q.try_pop_n(brittle_sink{&taken}, 5);
        CHECK(popped == 0);  // not reached
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    CHECK(taken.size() == 2);
    CHECK(taken.size() == 2 && taken.front() == 0);
    CHECK(taken.size() == 2 && taken.back() == 1);
    CHECK(q.size() == 3);  // the two handed over are gone, the third still queued
    CHECK(q.try_pop() == 2);
    CHECK(q.size() == 2);
}

// The other edge of the same path: a handover that throws on the first element
// releases nothing at all. The store on the way out is to the index the
// consumer already had, so the whole batch is still queued and still in order,
// and the caller holds nothing it will be handed a second time.
void a_handover_that_throws_at_once_releases_nothing() {
    spscring::ring<int, 8> q;
    const int values[] = {0, 1, 2};
    CHECK(q.try_push_n(std::begin(values), 3) == 3);

    std::vector<int> taken;
    handovers_allowed = 0;
    bool threw = false;
    try {
        const std::size_t popped = q.try_pop_n(brittle_sink{&taken}, 3);
        CHECK(popped == 0);  // not reached
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    CHECK(taken.empty());
    CHECK(q.size() == 3);

    handovers_allowed = 3;
    CHECK(q.try_pop_n(brittle_sink{&taken}, 3) == 3);
    CHECK(taken.size() == 3);
    for (std::size_t i = 0; i < 3; ++i) CHECK(i < taken.size() && taken[i] == values[i]);
    CHECK(q.empty());
}

// The test that matters, and the one people skip: two real threads, every
// element accounted for, in order.
void two_threads_lose_nothing_and_reorder_nothing() {
    constexpr int total = 200000;
    spscring::ring<std::uint32_t, 1024> q;
    std::atomic<bool> producer_done{false};

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q.try_push(static_cast<std::uint32_t>(i))) {
                std::this_thread::yield();
            }
        }
        producer_done.store(true, std::memory_order_release);
    });

    int received = 0;
    bool ordered = true;
    while (received < total) {
        const auto value = q.try_pop();
        if (!value) {
            // Nothing available: either the producer is behind, or it has
            // finished and the queue is genuinely drained.
            if (producer_done.load(std::memory_order_acquire) && q.empty() && received < total) {
                break;  // would be a lost element; the check below reports it
            }
            std::this_thread::yield();
            continue;
        }
        if (*value != static_cast<std::uint32_t>(received)) ordered = false;
        ++received;
    }
    producer.join();

    CHECK(received == total);
    CHECK(ordered);
    CHECK(q.empty());
}

// The consumer reads each element in its slot while the producer is still
// pushing, which is the read try_front's acquire load is there for, and then
// pops it: the two have to agree on every element.
void two_threads_agree_on_the_front() {
    constexpr int total = 100000;
    spscring::ring<std::uint32_t, 64> q;

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q.try_push(static_cast<std::uint32_t>(i))) std::this_thread::yield();
        }
    });

    int received = 0;
    bool matched = true;
    bool ordered = true;
    while (received < total) {
        const std::uint32_t* const front = q.try_front();
        if (front == nullptr) {
            std::this_thread::yield();
            continue;
        }
        const std::uint32_t seen = *front;  // the pop below ends the pointer's life
        const auto value = q.try_pop();
        if (!value || *value != seen) matched = false;
        if (seen != static_cast<std::uint32_t>(received)) ordered = false;
        ++received;
    }
    producer.join();

    CHECK(received == total);
    CHECK(matched);
    CHECK(ordered);
    CHECK(q.try_front() == nullptr);
}

// The same claim for batches, with the sizes cycling from 1 to 17 so that every
// batch falls differently against the slots and the two indices meet in a
// different place each time.
void two_threads_carry_batches_in_order() {
    constexpr int total = 200000;
    constexpr std::size_t largest_batch = 17;
    spscring::ring<std::uint32_t, 1024> q;

    std::thread producer([&] {
        std::vector<std::uint32_t> batch;
        int next = 0;
        std::size_t wanted = 1;
        while (next < total) {
            const std::size_t count =
                std::min(wanted, static_cast<std::size_t>(total - next));
            batch.clear();
            for (std::size_t i = 0; i < count; ++i) {
                batch.push_back(static_cast<std::uint32_t>(next + static_cast<int>(i)));
            }

            std::size_t sent = 0;
            while (sent < count) {
                const std::size_t pushed = q.try_push_n(
                    std::next(batch.begin(), static_cast<std::ptrdiff_t>(sent)), count - sent);
                if (pushed == 0) std::this_thread::yield();
                sent += pushed;
            }

            next += static_cast<int>(count);
            wanted = wanted == largest_batch ? 1 : wanted + 1;
        }
    });

    int received = 0;
    bool ordered = true;
    std::vector<std::uint32_t> out;
    std::size_t wanted = 1;
    while (received < total) {
        out.clear();
        const std::size_t got = q.try_pop_n(std::back_inserter(out), wanted);
        if (got == 0) {
            std::this_thread::yield();
            continue;
        }
        for (std::size_t i = 0; i < got; ++i) {
            if (out[i] != static_cast<std::uint32_t>(received)) ordered = false;
            ++received;
        }
        wanted = wanted == largest_batch ? 1 : wanted + 1;
    }
    producer.join();

    CHECK(received == total);
    CHECK(ordered);
    CHECK(q.empty());
}

// A queue smaller than the burst forces the producer to wait, which is the path
// where a missing release makes elements appear before their contents.
void a_tiny_queue_still_carries_everything() {
    constexpr int total = 50000;
    spscring::ring<std::uint32_t, 2> q;

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q.try_push(static_cast<std::uint32_t>(i))) std::this_thread::yield();
        }
    });

    int received = 0;
    bool ordered = true;
    while (received < total) {
        const auto value = q.try_pop();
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
}

// The batch functions on a queue with one slot: every call moves exactly one
// element, so the producer and the consumer hand the single slot back and forth
// and the clamp on the free count is exercised on every push.
void a_one_slot_queue_carries_batches() {
    constexpr int total = 20000;
    spscring::ring<std::uint32_t, 1> q;

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            const std::uint32_t value = static_cast<std::uint32_t>(i);
            const std::uint32_t batch[] = {value, value + 1, value + 2};
            while (q.try_push_n(std::begin(batch), 3) == 0) std::this_thread::yield();
        }
    });

    int received = 0;
    bool ordered = true;
    std::vector<std::uint32_t> out;
    while (received < total) {
        out.clear();
        const std::size_t got = q.try_pop_n(std::back_inserter(out), 4);
        if (got == 0) {
            std::this_thread::yield();
            continue;
        }
        if (got != 1) ordered = false;  // one slot can hand back only one element
        if (out[0] != static_cast<std::uint32_t>(received)) ordered = false;
        ++received;
    }
    producer.join();

    CHECK(received == total);
    CHECK(ordered);
    CHECK(q.empty());
}

// A third thread only ever reads the two indices, so it cannot corrupt the
// queue - but it can observe a pop and a push between its two loads, and an
// unsigned subtraction in the wrong order hands it a number near 2^64. The
// smallest queue and the longest run make that window land often; a capacity of
// 4 over 200000 elements caught it roughly once in three runs, which is not a
// test.
void a_watching_thread_never_sees_more_than_capacity() {
    constexpr int total = 1'000'000;
    spscring::ring<std::uint32_t, 2> q;
    std::atomic<bool> running{true};
    std::atomic<bool> ordered{true};
    std::atomic<std::size_t> largest_sample{0};

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q.try_push(static_cast<std::uint32_t>(i))) std::this_thread::yield();
        }
    });

    std::thread consumer([&] {
        int received = 0;
        while (received < total) {
            const auto value = q.try_pop();
            if (!value) {
                std::this_thread::yield();
                continue;
            }
            if (*value != static_cast<std::uint32_t>(received)) {
                ordered.store(false, std::memory_order_relaxed);
            }
            ++received;
        }
    });

    std::thread watcher([&] {
        std::size_t largest = 0;
        while (running.load(std::memory_order_acquire)) {
            const std::size_t sample = q.size();
            if (sample > largest) largest = sample;
        }
        largest_sample.store(largest, std::memory_order_release);
    });

    producer.join();
    consumer.join();
    running.store(false, std::memory_order_release);
    watcher.join();

    CHECK(largest_sample.load(std::memory_order_acquire) <= q.capacity());
    CHECK(ordered.load(std::memory_order_relaxed));
}

// The same for a watcher of the batch path, where a pop releases several
// elements with one store and a push publishes several with another, so the
// window between the observer's two loads can move the count by more than one
// in either direction.
void a_watching_thread_never_sees_more_than_capacity_with_batches() {
    constexpr int total = 200000;
    constexpr std::size_t batch_size = 3;
    spscring::ring<std::uint32_t, 4> q;
    std::atomic<bool> running{true};
    std::atomic<bool> ordered{true};
    std::atomic<std::size_t> largest_sample{0};

    std::thread producer([&] {
        int next = 0;
        while (next < total) {
            const std::uint32_t values[batch_size] = {
                static_cast<std::uint32_t>(next), static_cast<std::uint32_t>(next + 1),
                static_cast<std::uint32_t>(next + 2)};
            const std::size_t wanted =
                std::min(batch_size, static_cast<std::size_t>(total - next));
            const std::size_t pushed = q.try_push_n(std::begin(values), wanted);
            if (pushed == 0) std::this_thread::yield();
            next += static_cast<int>(pushed);
        }
    });

    std::thread consumer([&] {
        int received = 0;
        std::vector<std::uint32_t> out;
        while (received < total) {
            out.clear();
            const std::size_t got = q.try_pop_n(std::back_inserter(out), batch_size);
            if (got == 0) {
                std::this_thread::yield();
                continue;
            }
            for (std::size_t i = 0; i < got; ++i) {
                if (out[i] != static_cast<std::uint32_t>(received)) {
                    ordered.store(false, std::memory_order_relaxed);
                }
                ++received;
            }
        }
    });

    std::thread watcher([&] {
        std::size_t largest = 0;
        while (running.load(std::memory_order_acquire)) {
            const std::size_t sample = q.size();
            if (sample > largest) largest = sample;
        }
        largest_sample.store(largest, std::memory_order_release);
    });

    producer.join();
    consumer.join();
    running.store(false, std::memory_order_release);
    watcher.join();

    CHECK(largest_sample.load(std::memory_order_acquire) <= q.capacity());
    CHECK(ordered.load(std::memory_order_relaxed));
}

void the_indices_do_not_share_a_cache_line() {
    using small_ring = spscring::ring<int, 4>;
    // Not a behavioural test - a layout one. Each index and the slots get a
    // line of their own, so the whole object is three lines wide and aligned to
    // one. A size that merely clears 128 bytes says nothing: the broken layout
    // was 192 bytes with the two indices 64 apart, inside one 128-byte line.
    CHECK(sizeof(small_ring) == 3 * spscring::detail::cache_line);
    CHECK(alignof(small_ring) == spscring::detail::cache_line);
#if !defined(SPSCRING_CACHE_LINE) && (defined(__aarch64__) || defined(__x86_64__))
    // Apple M-series lines are 128 bytes, and x86-64 fetches lines in pairs.
    CHECK(spscring::detail::cache_line == 128);
#endif
}

}  // namespace

int main() {
    an_empty_queue_gives_nothing();
    it_keeps_order();
    a_full_queue_refuses();
    the_smallest_capacity_is_one_slot();
    an_empty_queue_has_no_front();
    the_front_is_what_the_next_pop_returns();
    the_front_follows_the_queue_across_the_end();
    it_wraps_many_times();
    it_survives_the_counter_wrap();
    it_moves_rather_than_copies();
    an_element_lives_from_push_to_pop();
    a_batch_pop_destroys_every_slot_it_empties();
    a_type_without_a_default_constructor_makes_the_round_trip();
    a_failed_move_leaves_the_element_queued();
    a_batch_straddling_the_end_keeps_order();
    a_full_queue_returns_zero_from_a_batch_push();
    a_batch_straddles_the_counter_wrap();
    a_throwing_construction_leaves_the_batch_unpublished();
    a_construction_that_throws_at_once_builds_nothing();
    a_throwing_handover_releases_only_what_was_taken();
    a_handover_that_throws_at_once_releases_nothing();
    two_threads_lose_nothing_and_reorder_nothing();
    two_threads_agree_on_the_front();
    two_threads_carry_batches_in_order();
    a_tiny_queue_still_carries_everything();
    a_one_slot_queue_carries_batches();
    a_watching_thread_never_sees_more_than_capacity();
    a_watching_thread_never_sees_more_than_capacity_with_batches();
    the_indices_do_not_share_a_cache_line();
    return harness::report("spscring");
}
