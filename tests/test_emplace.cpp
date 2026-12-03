// try_emplace: the element built in its slot from its constructor's arguments,
// and try_push as that function with one argument.
//
// The ordering the two share is already under test everywhere else, since every
// try_push in the other suites now goes through try_emplace. What is tested
// here is what the arguments cost, and what a refusal or a throwing constructor
// leaves behind.
#include "spscring/spscring.hpp"

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <thread>
#include <utility>

#include "harness.hpp"

namespace {

// Two arguments, so passing the element instead of its parts would mean a
// temporary and a move; and a count of the moves it has been through, so a test
// can say how many there were.
struct two_parts {
    int first = 0;
    int second = 0;
    int moves = 0;
    two_parts(int a, int b) : first(a), second(b) {}
    two_parts(two_parts&& other) noexcept
        : first(other.first), second(other.second), moves(other.moves + 1) {}
    two_parts(const two_parts&) = delete;
    two_parts& operator=(const two_parts&) = delete;
};

// The element is constructed where it will live, so nothing is moved on the way
// in and the one move it makes is the move out of the slot into the caller's
// optional. try_push of a temporary costs two.
void an_emplaced_element_is_never_moved_in() {
    spscring::ring<two_parts, 4> q;

    CHECK(q.try_emplace(1, 2));
    CHECK(q.size() == 1);

    const auto emplaced = q.try_pop();
    CHECK(emplaced.has_value());
    CHECK(emplaced.has_value() && emplaced->first == 1 && emplaced->second == 2);
    CHECK(emplaced.has_value() && emplaced->moves == 1);

    CHECK(q.try_push(two_parts{3, 4}));
    const auto pushed = q.try_pop();
    CHECK(pushed.has_value() && pushed->first == 3 && pushed->second == 4);
    CHECK(pushed.has_value() && pushed->moves == 2);  // into the slot, then out of it
    CHECK(q.empty());
}

// A type that counts how many of itself are alive, so a test can ask whether a
// refused call built anything.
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

// The free count is checked before anything is constructed, so a refused
// emplace costs the caller an element that never existed - and stores to
// neither index, so the queue is the one the consumer last saw.
void a_full_queue_refuses_an_emplace_before_building_it() {
    tracked::live = 0;
    {
        spscring::ring<tracked, 2> q;
        CHECK(q.try_emplace(0));
        CHECK(q.try_emplace(1));
        CHECK(q.full());
        CHECK(tracked::live == 2);

        CHECK(!q.try_emplace(2));
        CHECK(tracked::live == 2);  // the refused element was never constructed
        CHECK(q.size() == 2);

        const auto first = q.try_pop();
        CHECK(first.has_value() && first->value == 0);
        CHECK(q.try_emplace(3));  // one taken, room for exactly one
        CHECK(q.full());
    }
    CHECK(tracked::live == 0);
}

// A constructor that throws when it is told to, so a test can ask what the
// queue looks like after one does.
struct refuses_on_demand {
    int value = 0;
    refuses_on_demand(int v, bool fail) : value(v) {
        if (fail) throw std::runtime_error("refused");
    }
    refuses_on_demand(refuses_on_demand&&) noexcept = default;
};

// The element is built in the slot before write_ moves, so a constructor that
// throws leaves the queue exactly as it was: the index never advertised the
// slot, and the next call builds in that same slot.
void a_throwing_emplace_leaves_the_queue_untouched() {
    spscring::ring<refuses_on_demand, 4> q;

    bool threw = false;
    try {
        const bool pushed = q.try_emplace(1, true);
        CHECK(!pushed);  // not reached: the constructor throws
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    CHECK(q.empty());
    CHECK(!q.try_pop().has_value());

    CHECK(q.try_emplace(2, false));
    const auto out = q.try_pop();
    CHECK(out.has_value());
    CHECK(out.has_value() && out->value == 2);
    CHECK(q.empty());
}

// try_emplace is on the shared core, so the heap variant has it with the
// run-time capacity as its limit.
void the_heap_ring_emplaces_the_same_way() {
    const auto q = spscring::heap_ring<two_parts>::create(2);
    CHECK(q != nullptr);
    if (!q) return;

    CHECK(q->try_emplace(1, 2));
    CHECK(q->try_emplace(3, 4));
    CHECK(q->full());
    CHECK(!q->try_emplace(5, 6));

    const auto first = q->try_pop();
    CHECK(first.has_value() && first->first == 1 && first->moves == 1);
    const auto second = q->try_pop();
    CHECK(second.has_value() && second->first == 3 && second->moves == 1);
    CHECK(q->empty());
}

// The producer handle carries the function too, and a moved-from handle refuses
// it as it refuses try_push: it says no rather than building an element in a
// ring it no longer points at.
void the_producer_handle_emplaces_and_a_moved_from_one_refuses() {
    spscring::ring<int, 4> q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;

    auto tx = std::move(ends->first);
    auto rx = std::move(ends->second);
    CHECK(tx.try_emplace(7));
    CHECK(rx.try_pop() == 7);

    auto moved_tx = std::move(tx);
    CHECK(!tx.try_emplace(8));
    CHECK(q.empty());  // a refusal stores to neither index

    CHECK(moved_tx.try_emplace(9));
    CHECK(rx.try_pop() == 9);
    CHECK(q.empty());
}

// The ordinary test for a producing function: two real threads, every element
// accounted for, in order. try_push shares these accesses, so this is the same
// claim from the other side of the one implementation.
void two_threads_emplace_and_lose_nothing() {
    constexpr int total = 100000;
    spscring::ring<two_parts, 64> q;

    std::thread producer([&] {
        for (int i = 0; i < total; ++i) {
            while (!q.try_emplace(i, i * 2)) std::this_thread::yield();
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
        if (value->first != received || value->second != received * 2) ordered = false;
        if (value->moves != 1) ordered = false;  // built in the slot, moved out once
        ++received;
    }
    producer.join();

    CHECK(received == total);
    CHECK(ordered);
    CHECK(q.empty());
}

}  // namespace

int main() {
    an_emplaced_element_is_never_moved_in();
    a_full_queue_refuses_an_emplace_before_building_it();
    a_throwing_emplace_leaves_the_queue_untouched();
    the_heap_ring_emplaces_the_same_way();
    the_producer_handle_emplaces_and_a_moved_from_one_refuses();
    two_threads_emplace_and_lose_nothing();
    return harness::report("spscring emplace");
}
