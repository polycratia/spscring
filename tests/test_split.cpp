// The two handles: that split() gives them out once, that neither can be
// copied, that a moved-from one refuses, and that a real pair of threads
// carries everything through them in order. The ring's own try_push and
// try_pop are tested in test_spscring.cpp and are unchanged by any of this.
#include "spscring/spscring.hpp"

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "harness.hpp"

namespace {

using small_ring = spscring::ring<int, 4>;

// A handle that could be copied would be a second producer or a second
// consumer, which is the one rule the queue asks a caller to keep. A move has
// to be nothrow because the usual way a handle reaches its thread is by being
// moved into one.
static_assert(!std::is_copy_constructible_v<small_ring::producer>,
              "a copied producer would be a second producer");
static_assert(!std::is_copy_assignable_v<small_ring::producer>,
              "a copied producer would be a second producer");
static_assert(std::is_nothrow_move_constructible_v<small_ring::producer>,
              "a producer must reach its thread without a throw");
static_assert(std::is_nothrow_move_assignable_v<small_ring::producer>,
              "a producer must reach its thread without a throw");
static_assert(!std::is_copy_constructible_v<small_ring::consumer>,
              "a copied consumer would be a second consumer");
static_assert(!std::is_copy_assignable_v<small_ring::consumer>,
              "a copied consumer would be a second consumer");
static_assert(std::is_nothrow_move_constructible_v<small_ring::consumer>,
              "a consumer must reach its thread without a throw");
static_assert(std::is_nothrow_move_assignable_v<small_ring::consumer>,
              "a consumer must reach its thread without a throw");

// split() is the only source of a handle, so there is no way to make one that
// points at nothing and then quietly becomes an end of some ring.
static_assert(!std::is_default_constructible_v<small_ring::producer>,
              "a producer comes from split() and from nowhere else");
static_assert(!std::is_default_constructible_v<small_ring::consumer>,
              "a consumer comes from split() and from nowhere else");

// split() hands out the two ends and then has nothing left to hand out: a
// second caller gets nullopt rather than a second producer.
void split_hands_out_the_two_ends_once() {
    small_ring q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;
    CHECK(ends->first.capacity() == 4);
    CHECK(ends->second.size() == 0);

    CHECK(!q.split().has_value());
    CHECK(!q.split().has_value());
}

// A moved-from handle has given its ring away, so it says no rather than
// following a pointer it no longer holds - and the handle that took the ring
// still works.
void a_moved_from_handle_refuses() {
    small_ring q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;

    auto tx = std::move(ends->first);
    auto rx = std::move(ends->second);
    CHECK(tx.try_push(1));
    CHECK(rx.try_pop() == 1);

    auto moved_tx = std::move(tx);
    auto moved_rx = std::move(rx);

    const int value = 2;
    int drained[1] = {};
    CHECK(!tx.try_push(value));
    CHECK(tx.try_push_n(&value, 1) == 0);
    CHECK(!rx.try_pop().has_value());
    CHECK(rx.try_pop_n(drained, 1) == 0);
    CHECK(q.empty());  // a refusal stores to neither index

    CHECK(moved_tx.try_push(3));
    CHECK(moved_rx.try_pop() == 3);
}

// The consumer handle carries the look as well as the take, and a moved-from
// one refuses it the same way: a null pointer rather than one into a ring it no
// longer points at.
void the_consumer_handle_looks_before_it_takes() {
    small_ring q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;

    auto tx = std::move(ends->first);
    auto rx = std::move(ends->second);
    CHECK(rx.try_front() == nullptr);  // nothing queued yet
    CHECK(tx.try_push(5));

    const int* const front = rx.try_front();
    CHECK(front != nullptr);
    CHECK(front != nullptr && *front == 5);
    CHECK(rx.size() == 1);  // looking takes nothing

    auto moved_rx = std::move(rx);
    CHECK(rx.try_front() == nullptr);  // no ring left to look at
    CHECK(q.size() == 1);

    CHECK(moved_rx.try_front() != nullptr);
    CHECK(moved_rx.try_pop() == 5);
    CHECK(q.empty());
}

// The other way a handle moves: onto a variable that already holds one. The
// assignment takes the ring over, the source refuses afterwards exactly as a
// move-constructed-from one does, and the ring the target used to hold is left
// alone rather than written to by mistake.
void a_move_assigned_handle_takes_the_ring_over() {
    small_ring wanted;
    small_ring abandoned;

    auto wanted_ends = wanted.split();
    auto abandoned_ends = abandoned.split();
    CHECK(wanted_ends.has_value());
    CHECK(abandoned_ends.has_value());
    if (!wanted_ends || !abandoned_ends) return;

    auto tx = std::move(abandoned_ends->first);
    auto rx = std::move(abandoned_ends->second);
    CHECK(tx.try_push(1));
    CHECK(abandoned.size() == 1);

    tx = std::move(wanted_ends->first);
    rx = std::move(wanted_ends->second);

    const int value = 2;
    int drained[1] = {};
    CHECK(!wanted_ends->first.try_push(value));
    CHECK(wanted_ends->first.try_push_n(&value, 1) == 0);
    CHECK(wanted_ends->first.capacity() == 0);  // no ring to ask
    CHECK(!wanted_ends->second.try_pop().has_value());
    CHECK(wanted_ends->second.try_pop_n(drained, 1) == 0);
    CHECK(wanted_ends->second.try_front() == nullptr);
    CHECK(wanted_ends->second.size() == 0);  // not the one element in `wanted`

    CHECK(tx.try_push(7));
    CHECK(tx.capacity() == 4);
    CHECK(rx.size() == 1);
    CHECK(rx.try_pop() == 7);
    CHECK(wanted.empty());
    CHECK(abandoned.size() == 1);  // untouched since the handles left it
}

// split() keeps the single-producer rule for code that goes through the
// handles, and claims nothing more than that: the ring's own ends stay open,
// which is what lets a caller mix the two and also what makes the rule theirs
// to keep.
void split_does_not_close_the_ring_s_own_ends() {
    small_ring q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;

    CHECK(q.try_push(1));
    CHECK(ends->second.size() == 1);
    CHECK(ends->first.try_push(2));
    CHECK(q.size() == 2);
    CHECK(q.try_pop() == 1);
    CHECK(ends->second.try_pop() == 2);
    CHECK(q.empty());
}

// The handles are the ordinary way to use the queue, so they get the ordinary
// test: two real threads, every element accounted for, in order.
void two_threads_transfer_through_the_handles() {
    constexpr int total = 200000;
    spscring::ring<std::uint32_t, 1024> q;

    auto ends = q.split();
    CHECK(ends.has_value());
    if (!ends) return;

    auto tx = std::move(ends->first);
    auto rx = std::move(ends->second);
    CHECK(tx.capacity() == 1024);

    std::thread producer([tx = std::move(tx), total]() mutable {
        for (int i = 0; i < total; ++i) {
            while (!tx.try_push(static_cast<std::uint32_t>(i))) std::this_thread::yield();
        }
    });

    int received = 0;
    bool ordered = true;
    while (received < total) {
        const auto value = rx.try_pop();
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
    CHECK(rx.size() == 0);
}

// split() sits on the shared core, so the heap variant has the same two ends,
// the same once-only exchange, and batches that respect a capacity which was a
// number rather than a template argument.
void the_heap_ring_has_the_same_two_ends() {
    const auto q = spscring::heap_ring<int>::create(2);
    CHECK(q != nullptr);
    if (!q) return;

    auto ends = q->split();
    CHECK(ends.has_value());
    if (!ends) return;
    CHECK(!q->split().has_value());

    auto tx = std::move(ends->first);
    auto rx = std::move(ends->second);
    CHECK(tx.capacity() == 2);

    const int values[] = {1, 2, 3};
    CHECK(tx.try_push_n(std::begin(values), 3) == 2);  // the run-time capacity is the limit
    CHECK(rx.size() == 2);
    CHECK(tx.try_push_n(std::begin(values), 1) == 0);

    std::vector<int> out;
    CHECK(rx.try_pop_n(std::back_inserter(out), 3) == 2);
    CHECK(out.size() == 2);
    CHECK(out.size() == 2 && out[0] == 1 && out[1] == 2);
    CHECK(rx.size() == 0);
    CHECK(q->empty());
}

// The flag split() exchanges lives in the padding after write_, so the object
// is the same three cache lines wide as it was before there was a flag.
void the_split_flag_costs_no_cache_line() {
    CHECK(sizeof(small_ring) == 3 * spscring::detail::cache_line);
    CHECK(alignof(small_ring) == spscring::detail::cache_line);
}

}  // namespace

int main() {
    split_hands_out_the_two_ends_once();
    a_moved_from_handle_refuses();
    the_consumer_handle_looks_before_it_takes();
    a_move_assigned_handle_takes_the_ring_over();
    split_does_not_close_the_ring_s_own_ends();
    two_threads_transfer_through_the_handles();
    the_heap_ring_has_the_same_two_ends();
    the_split_flag_costs_no_cache_line();
    return harness::report("spscring split");
}
