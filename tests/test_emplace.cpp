// try_emplace: the element built in its slot from its constructor's arguments,
// and try_push as that function with one argument.
//
// The ordering the two share is already under test everywhere else, since every
// try_push in the other suites now goes through try_emplace. What is tested
// here is what the arguments cost, the value categories they arrive with, and
// what a refusal or a throwing constructor leaves behind.
#include "spscring/spscring.hpp"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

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

// try_emplace belongs to the pushing end and to nothing else. A consumer that
// carried it would be a second producer available to the consuming thread,
// which is the one rule the queue asks a caller to keep.
template <typename Handle, typename = void>
struct emplaces : std::false_type {};
template <typename Handle>
struct emplaces<Handle, std::void_t<decltype(std::declval<Handle&>().try_emplace(0))>>
    : std::true_type {};

template <typename Handle, typename = void>
struct pops : std::false_type {};
template <typename Handle>
struct pops<Handle, std::void_t<decltype(std::declval<Handle&>().try_pop())>> : std::true_type {};

using int_ring = spscring::ring<int, 4>;

static_assert(emplaces<int_ring::producer>::value, "the pushing end emplaces");
static_assert(!emplaces<int_ring::consumer>::value,
              "a consumer that could emplace would be a second producer");
static_assert(pops<int_ring::consumer>::value, "the popping end pops");
static_assert(!pops<int_ring::producer>::value,
              "a producer that could pop would be a second consumer");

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

// A type that records which constructor the argument reached, so a test can ask
// whether the forwarding kept the argument's value category or flattened it.
// Flattening is not a crash: it is a copy where the caller wrote a move, or an
// overload nobody chose.
struct forwarded {
    enum class how { nothing, lvalue, const_lvalue, rvalue };

    how taken = how::nothing;

    forwarded() = default;
    explicit forwarded(int&) : taken(how::lvalue) {}
    explicit forwarded(const int&) : taken(how::const_lvalue) {}
    explicit forwarded(int&&) : taken(how::rvalue) {}
    forwarded(forwarded&&) noexcept = default;
    forwarded(const forwarded&) = delete;
    forwarded& operator=(const forwarded&) = delete;
};

// The arguments are forwarded, not passed on as lvalues, so a T with an
// overload per value category gets the one the caller wrote. The empty pack is
// the edge of the same path: no arguments at all is a default construction in
// the slot, which a T that has no default constructor simply never asks for.
void the_arguments_arrive_with_their_value_categories() {
    spscring::ring<forwarded, 4> q;

    int mutable_lvalue = 1;
    const int constant = 2;
    CHECK(q.try_emplace(mutable_lvalue));
    CHECK(q.try_emplace(constant));
    CHECK(q.try_emplace(3));
    CHECK(q.try_emplace());
    CHECK(q.full());

    const auto from_lvalue = q.try_pop();
    CHECK(from_lvalue.has_value() && from_lvalue->taken == forwarded::how::lvalue);
    const auto from_constant = q.try_pop();
    CHECK(from_constant.has_value() && from_constant->taken == forwarded::how::const_lvalue);
    const auto from_rvalue = q.try_pop();
    CHECK(from_rvalue.has_value() && from_rvalue->taken == forwarded::how::rvalue);
    const auto from_nothing = q.try_pop();
    CHECK(from_nothing.has_value() && from_nothing->taken == forwarded::how::nothing);
    CHECK(q.empty());
}

// A type that empties the thing it was moved from, so a test can ask whether a
// refused call touched the argument it was handed.
struct emptied_on_move {
    int value = 0;
    bool holds = true;
    explicit emptied_on_move(int v) : value(v) {}
    emptied_on_move(emptied_on_move&& other) noexcept : value(other.value) {
        other.holds = false;
    }
    emptied_on_move(const emptied_on_move&) = delete;
    emptied_on_move& operator=(const emptied_on_move&) = delete;
};

// The free count is checked before anything is constructed, so a refusal costs
// the caller nothing: the element it offered is still the caller's, and offering
// it again once there is room works.
void a_refusal_never_touches_the_arguments() {
    spscring::ring<emptied_on_move, 2> q;

    emptied_on_move first{1};
    emptied_on_move second{2};
    emptied_on_move refused{3};

    CHECK(q.try_emplace(std::move(first)));
    CHECK(!first.holds);  // the move into the slot emptied it
    CHECK(q.try_emplace(std::move(second)));
    CHECK(!second.holds);
    CHECK(q.full());

    CHECK(!q.try_emplace(std::move(refused)));
    CHECK(refused.holds);  // the refusal came before the move
    CHECK(q.size() == 2);

    const auto out = q.try_pop();
    CHECK(out.has_value() && out->value == 1);
    CHECK(q.try_emplace(std::move(refused)));  // the element the refusal left alone
    CHECK(!refused.holds);

    const auto next = q.try_pop();
    CHECK(next.has_value() && next->value == 2);
    const auto last = q.try_pop();
    CHECK(last.has_value() && last->value == 3);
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

// One is a power of two, so it is a capacity the ring accepts, and it is the
// one where the mask is zero and empty and full are one element apart. Every
// lap hands the single slot back and forth, and the queue has to leave it empty
// each time rather than relying on the next push to overwrite what is in it.
void the_smallest_capacity_emplaces_one_at_a_time() {
    tracked::live = 0;
    {
        spscring::ring<tracked, 1> q;
        CHECK(q.capacity() == 1);
        CHECK(tracked::live == 0);

        for (int round = 0; round < 16; ++round) {
            CHECK(q.try_emplace(round));
            CHECK(q.full());
            CHECK(!q.try_emplace(round + 100));
            CHECK(tracked::live == 1);  // the refusal built nothing in the occupied slot

            const auto out = q.try_pop();
            CHECK(out.has_value() && out->value == round);
            CHECK(q.empty());
        }
        CHECK(tracked::live == 0);  // every lap left the slot empty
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

// A full queue is answered before the arguments are used at all, so a
// constructor that would have thrown does not run: the caller gets false rather
// than an exception, and which of the two it gets does not depend on the
// element it offered.
void a_full_queue_refuses_before_a_constructor_can_throw() {
    spscring::ring<refuses_on_demand, 1> q;
    CHECK(q.try_emplace(1, false));
    CHECK(q.full());

    bool threw = false;
    try {
        CHECK(!q.try_emplace(2, true));
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(!threw);

    const auto out = q.try_pop();
    CHECK(out.has_value() && out->value == 1);
    CHECK(q.empty());
}

// A throwing constructor on a type that counts its live objects, so a test can
// ask whether a throw left anything half built in the slot.
struct tracked_refusal {
    static int live;
    int value = 0;
    tracked_refusal(int v, bool fail) : value(v) {
        if (fail) throw std::runtime_error("refused");
        ++live;
    }
    tracked_refusal(tracked_refusal&& other) noexcept : value(other.value) { ++live; }
    tracked_refusal(const tracked_refusal&) = delete;
    tracked_refusal& operator=(const tracked_refusal&) = delete;
    ~tracked_refusal() { --live; }
};

int tracked_refusal::live = 0;

// A throw into a queue that already holds elements must leave those alone, and
// must be repeatable: write_ stays where the consumer last saw it, so the slot
// the throw aimed at is the slot the next element lands in, however many throws
// came first.
void throwing_emplaces_leave_the_queued_elements_alone() {
    tracked_refusal::live = 0;
    {
        spscring::ring<tracked_refusal, 4> q;
        CHECK(q.try_emplace(1, false));
        CHECK(q.try_emplace(2, false));
        CHECK(tracked_refusal::live == 2);

        for (int attempt = 0; attempt < 3; ++attempt) {
            bool threw = false;
            try {
                const bool pushed = q.try_emplace(99, true);
                CHECK(!pushed);  // not reached: the constructor throws
            } catch (const std::runtime_error&) {
                threw = true;
            }
            CHECK(threw);
            CHECK(q.size() == 2);
            CHECK(tracked_refusal::live == 2);  // nothing half built in the slot
        }

        CHECK(q.try_emplace(3, false));
        CHECK(q.size() == 3);
        for (int expected = 1; expected <= 3; ++expected) {
            const auto out = q.try_pop();
            CHECK(out.has_value() && out->value == expected);
        }
        CHECK(q.empty());
    }
    CHECK(tracked_refusal::live == 0);

    // The destructor destroys exactly what is in [read_, write_), so a throw
    // that had advanced write_ would run ~T() on a slot holding nothing.
    tracked_refusal::live = 0;
    {
        spscring::ring<tracked_refusal, 4> q;
        CHECK(q.try_emplace(1, false));

        bool threw = false;
        try {
            const bool pushed = q.try_emplace(2, true);
            CHECK(!pushed);  // not reached
        } catch (const std::runtime_error&) {
            threw = true;
        }
        CHECK(threw);
        CHECK(tracked_refusal::live == 1);
        CHECK(q.size() == 1);
    }
    CHECK(tracked_refusal::live == 0);
}

// try_emplace and try_push_n share one write index and one free count, so a
// caller may mix them and the elements come back in the order they went in,
// with the batch seeing exactly the room the single element left it.
void an_emplace_and_a_batch_share_one_write_index() {
    spscring::ring<int, 4> q;

    const int pair[] = {1, 2};
    CHECK(q.try_push_n(std::begin(pair), 2) == 2);
    CHECK(q.try_emplace(3));
    CHECK(q.size() == 3);

    const int more[] = {4, 5};
    CHECK(q.try_push_n(std::begin(more), 2) == 1);  // room for exactly one of them
    CHECK(q.full());
    CHECK(!q.try_emplace(6));

    const int expected[] = {1, 2, 3, 4};
    std::vector<int> out;
    CHECK(q.try_pop_n(std::back_inserter(out), 4) == 4);
    CHECK(out.size() == 4);
    for (std::size_t i = 0; i < 4; ++i) CHECK(i < out.size() && out[i] == expected[i]);
    CHECK(q.empty());

    // And the other way round: a batch into the room a single pop made.
    CHECK(q.try_push_n(std::begin(pair), 2) == 2);
    CHECK(q.try_emplace(7));
    const auto first = q.try_pop();
    CHECK(first.has_value() && *first == 1);
    CHECK(q.try_push_n(std::begin(more), 2) == 2);
    CHECK(q.full());

    const int rest[] = {2, 7, 4, 5};
    out.clear();
    CHECK(q.try_pop_n(std::back_inserter(out), 4) == 4);
    CHECK(out.size() == 4);
    for (std::size_t i = 0; i < 4; ++i) CHECK(i < out.size() && out[i] == rest[i]);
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

// A throwing constructor on the heap variant goes the same way: the slots are
// the same raw storage, and the destructor that frees them destroys only the
// elements the index says are there.
void the_heap_ring_survives_a_throwing_emplace() {
    tracked_refusal::live = 0;
    {
        const auto q = spscring::heap_ring<tracked_refusal>::create(2);
        CHECK(q != nullptr);
        if (!q) return;

        CHECK(q->try_emplace(1, false));
        bool threw = false;
        try {
            const bool pushed = q->try_emplace(2, true);
            CHECK(!pushed);  // not reached
        } catch (const std::runtime_error&) {
            threw = true;
        }
        CHECK(threw);
        CHECK(q->size() == 1);
        CHECK(tracked_refusal::live == 1);

        CHECK(q->try_emplace(3, false));  // the slot the throw aimed at
        CHECK(q->full());
        const auto first = q->try_pop();
        CHECK(first.has_value() && first->value == 1);
    }
    CHECK(tracked_refusal::live == 0);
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

// A moved-from handle refuses before it looks at the arguments, exactly as a
// full queue does, so the element the caller offered is still the caller's and
// a throwing constructor does not run.
void a_moved_from_handle_refuses_without_touching_the_arguments() {
    spscring::ring<emptied_on_move, 4> q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;

    auto tx = std::move(ends->first);
    auto rx = std::move(ends->second);
    auto moved_tx = std::move(tx);

    emptied_on_move offered{1};
    CHECK(!tx.try_emplace(std::move(offered)));
    CHECK(offered.holds);
    CHECK(q.empty());

    CHECK(moved_tx.try_emplace(std::move(offered)));
    CHECK(!offered.holds);
    const auto out = rx.try_pop();
    CHECK(out.has_value() && out->value == 1);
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

// A queue with one slot makes the producer wait on every element, so the
// refusal that the single-element path returns is taken hundreds of thousands
// of times rather than once, with a real consumer on the other side.
void a_one_slot_queue_emplaces_under_contention() {
    constexpr int total = 20000;
    spscring::ring<two_parts, 1> q;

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
        if (value->moves != 1) ordered = false;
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
    the_arguments_arrive_with_their_value_categories();
    a_refusal_never_touches_the_arguments();
    a_full_queue_refuses_an_emplace_before_building_it();
    the_smallest_capacity_emplaces_one_at_a_time();
    a_throwing_emplace_leaves_the_queue_untouched();
    a_full_queue_refuses_before_a_constructor_can_throw();
    throwing_emplaces_leave_the_queued_elements_alone();
    an_emplace_and_a_batch_share_one_write_index();
    the_heap_ring_emplaces_the_same_way();
    the_heap_ring_survives_a_throwing_emplace();
    the_producer_handle_emplaces_and_a_moved_from_one_refuses();
    a_moved_from_handle_refuses_without_touching_the_arguments();
    two_threads_emplace_and_lose_nothing();
    a_one_slot_queue_emplaces_under_contention();
    return harness::report("spscring emplace");
}
