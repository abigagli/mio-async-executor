# Handling the Reactor-Executor Race Condition

This document explains a subtle but critical race condition in async I/O programming and how the `Status` enum in `src/executor.rs` solves it.

## The Problem: Event Arrival vs. Waker Registration Timing

The fundamental issue is that **OS events and future polling happen asynchronously on different threads**, and their timing is unpredictable.

### The Race Condition with a Naive Approach

Consider a naive implementation that only stores wakers (`HashMap<Token, Waker>`):

| Time | Reactor Thread (OS events)                 | Executor Thread (polling future)            |
| ---- | ------------------------------------------ | ------------------------------------------- |
| T1   |                                            | Future calls `send_to()`, gets `WouldBlock` |
| T2   | OS event arrives for Token(42)!            |                                             |
| T3   | Looks up Token(42) in HashMap → **empty!** |                                             |
| T4   | Does nothing (no waker to wake)            |                                             |
| T5   |                                            | Future stores waker for Token(42)           |
| T6   |                                            | Returns `Poll::Pending`                     |
| T7   |                                            | **Future sleeps forever** ❌                |

**What happened?** The OS event arrived _between_ the socket returning `WouldBlock` and the future registering its waker. The reactor saw no waker to wake, so it did nothing. The future then registered its waker and went to sleep—but the event already happened and won't happen again.

### A Concrete Example

1. Your `UdpSocket` tries to send data
2. The socket buffer is full → returns `WouldBlock`
3. Meanwhile, the OS drains the buffer (socket becomes writable)
4. The reactor thread sees this event, but no waker is registered yet
5. Your future finally registers its waker and returns `Pending`
6. The socket IS writable now, but no one will ever wake your future

---

## The Solution: The `Status` Enum

```rust
pub enum Status {
    Awaited(Waker),  // "A future is waiting for this event"
    Happened,        // "The event already occurred, but no one was waiting"
}
```

This enum captures **both possible states** of the race:

- **`Awaited(Waker)`**: A future registered interest _before_ the event happened
- **`Happened`**: The event occurred _before_ any future registered interest

### How It Solves the Race

Revisiting the same scenario with the `Status` enum:

| Time | Reactor Thread                               | Executor Thread                              |
| ---- | -------------------------------------------- | -------------------------------------------- |
| T1   |                                              | Future calls `send_to()`, gets `WouldBlock`  |
| T2   | OS event arrives for Token(42)!              |                                              |
| T3   | `guard.insert(token, Status::Happened)`      |                                              |
| T4   | Previous value was `None` → no waker to wake |                                              |
| T5   |                                              | Future calls `Reactor::poll(token, cx)`      |
| T6   |                                              | Sees `Status::Happened` in HashMap!          |
| T7   |                                              | Returns `Poll::Ready(Ok(()))` immediately ✅ |
| T8   |                                              | Future retries `send_to()` → succeeds!       |

**The key insight**: By storing `Status::Happened`, the reactor "remembers" that the event occurred. When the future finally gets around to registering, it sees `Happened` and knows it can proceed immediately.

---

## The Two Paths Through `Reactor::poll`

```rust
pub fn poll(&self, token: Token, cx: &mut Context) -> Poll<std::io::Result<()>> {
    let mut guard = self.statuses.lock().unwrap();
    match guard.entry(token) {
        Entry::Vacant(vacant) => {
            // Path A: No event yet, register waker and wait
            vacant.insert(Status::Awaited(cx.waker().clone()));
            Poll::Pending
        }
        Entry::Occupied(mut occupied) => {
            match occupied.get() {
                Status::Awaited(waker) => {
                    // Path B: Already waiting (update waker if needed)
                    if !waker.will_wake(cx.waker()) {
                        occupied.insert(Status::Awaited(cx.waker().clone()));
                    }
                    Poll::Pending
                }
                Status::Happened => {
                    // Path C: Event already happened! Proceed immediately
                    occupied.remove();
                    Poll::Ready(Ok(()))
                }
            }
        }
    }
}
```

### The Reactor Thread

```rust
fn run(mut poll: mio::Poll) -> ! {
    // ...
    for event in &events {
        let mut guard = reactor.statuses.lock().unwrap();

        // Always mark as Happened, regardless of current state
        let previous = guard.insert(event.token(), Status::Happened);

        // If someone was waiting, wake them
        if let Some(Status::Awaited(waker)) = previous {
            waker.wake();
        }
    }
}
```

### The Two Orderings, Both Handled

**Ordering 1: Future registers first, event happens later (normal case)**

1. Future polls → sees `Vacant` → inserts `Awaited(waker)` → returns `Pending`
2. Event arrives → reactor sees `Awaited(waker)` → calls `waker.wake()`
3. Future is re-polled → sees `Happened` → returns `Ready`

**Ordering 2: Event happens first, future registers later (race case)**

1. Event arrives → reactor sees `Vacant` or nothing → inserts `Happened`
2. Future polls → sees `Happened` → returns `Ready` immediately

---

## The "Never Match" Branch

The blog states:

> "We never call this function twice for the same Token without being awakened first, so in our case this branch will never match"

This refers to the `Status::Awaited(waker)` branch inside `Entry::Occupied`:

```rust
Status::Awaited(waker) => {
    if !waker.will_wake(cx.waker()) {
        occupied.insert(Status::Awaited(cx.waker().clone()));
    }
    Poll::Pending
}
```

### Why This Branch "Never Matches" in This Implementation

Trace the lifecycle of a single I/O operation:

1. **First poll**: HashMap is `Vacant` → inserts `Awaited(waker)` → returns `Pending`
2. **Event happens**: Reactor replaces `Awaited` with `Happened`, wakes the future
3. **Second poll**: HashMap contains `Happened` → removes it → returns `Ready`
4. **Operation completes**: The `poll_fn` future resolves

The sequence is always:

```
Vacant → Awaited → Happened → Removed
```

Never:

```
Awaited → Awaited (same token, different poll)
```

### When Would This Branch Be Needed?

This branch exists for **more complex runtimes** where:

1. **Spurious wakeups**: A future might be woken for reasons unrelated to this specific I/O
2. **Multiple await points**: If a future had multiple `.await` points and could be polled again before the I/O completed
3. **Work-stealing schedulers**: Where a task might migrate between executors with different wakers
4. **Select/join combinators**: Where multiple futures share the same task and might be polled in different orders

### The Waker Equality Check

```rust
if !waker.will_wake(cx.waker()) {
    occupied.insert(Status::Awaited(cx.waker().clone()));
}
```

This is an optimization: if the waker hasn't changed, don't bother cloning it. In this implementation, each `Task` creates its waker from `Arc<Task>`, so the same task always produces equivalent wakers.

---

## Mental Model: The Message Board

Think of the `Status` enum as a **message board** between two parties who can't directly communicate:

| Scenario         | Message on Board                        | Meaning                  |
| ---------------- | --------------------------------------- | ------------------------ |
| Empty            | (nothing)                               | No one has been here yet |
| `Awaited(waker)` | "I'm waiting, call me at this number"   | Future arrived first     |
| `Happened`       | "The thing you wanted already happened" | Event arrived first      |

**The protocol**:

- **Future**: "Is there a message for me?"
  - If `Happened`: "Great, I'll proceed!"
  - If empty/`Awaited`: "I'll leave my number and wait"
- **Reactor**: "Something happened!"
  - If `Awaited`: "Someone's waiting, I'll call them"
  - If empty: "No one's here yet, I'll leave a note"

This ensures **no event is ever lost**, regardless of timing.

---

## Key Takeaway

The `Status` enum is a classic solution to a **producer-consumer race condition** where:

- The producer (OS/reactor) and consumer (future) operate asynchronously
- Events are **one-shot** (they don't repeat if missed)
- You need to handle both orderings: "consumer waits for producer" AND "producer arrives before consumer"

This pattern appears in many async runtimes, though often with more sophisticated implementations (e.g., using atomic operations instead of a mutex, or storing readiness bits instead of a simple enum).

---

## References

- [Building an Async Runtime with mio](https://tweedegolf.nl/en/blog/114/building-an-async-runtime-with-mio) - Tweede golf blog
- Source: `src/executor.rs`
