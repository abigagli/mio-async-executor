use std::{
    collections::{hash_map::Entry, HashMap},
    future::Future,
    io::ErrorKind,
    mem::ManuallyDrop,
    net::{SocketAddr, ToSocketAddrs},
    pin::Pin,
    sync::{mpsc, Arc, Mutex, OnceLock},
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use mio::{Events, Interest, Registry, Token};

pub(crate) struct Task {
    future: Mutex<Pin<Box<dyn Future<Output = ()> + Send + 'static>>>,
    spawner: Spawner,
}

pub struct Executor {
    ready_queue: mpsc::Receiver<Arc<Task>>,
}

impl Executor {
    pub fn run(&self) {
        while let Ok(task) = self.ready_queue.recv() {
            let mut future = task.future.lock().unwrap();

            // make a context (explained later)
            let waker = Arc::clone(&task).waker();
            let mut context = Context::from_waker(&waker);

            // Allow the future some CPU time to make progress
            let _ = future.as_mut().poll(&mut context);
        }
    }
}

#[derive(Clone)]
pub struct Spawner {
    task_sender: mpsc::SyncSender<Arc<Task>>,
}

impl Spawner {
    pub fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let task = Arc::new(Task {
            future: Mutex::new(Box::pin(future)),
            spawner: self.clone(),
        });

        self.spawn_task(task)
    }

    pub(crate) fn spawn_task(&self, task: Arc<Task>) {
        self.task_sender.send(task).expect("too many tasks queued");
    }
}

pub fn new_executor_spawner() -> (Executor, Spawner) {
    const MAX_QUEUED_TASKS: usize = 10_000;

    let (task_sender, ready_queue) = mpsc::sync_channel(MAX_QUEUED_TASKS);

    (Executor { ready_queue }, Spawner { task_sender })
}

// -- WAKER

#[cfg(false)]
fn clone(ptr: *const ()) -> RawWaker {
    let original: Arc<Task> = unsafe { Arc::from_raw(ptr as _) };

    // Increment the inner counter of the arc.
    let cloned = original.clone();

    // now forget the Arc<Task> so the refcount isn't decremented
    std::mem::forget(original);
    std::mem::forget(cloned);

    RawWaker::new(ptr, &Task::WAKER_VTABLE)
}

/// Clone a RawWaker by creating a new Arc reference to the same Task. (i.e. just increase reference count)
/// This is used by the Waker to create new wakers that reference the same task.
fn clone(ptr: *const ()) -> RawWaker {
    // We need to first "reify" the Arc from the raw pointer,
    // which means converting the raw pointer back into an Arc<Task>
    // but we also wrap it in ManuallyDrop to prevent it from being dropped
    // when we leave this scope
    let original = unsafe { ManuallyDrop::new(Arc::from_raw(ptr as *const Task)) };
    let original_refcount = dbg!(Arc::strong_count(&original));

    // Just bump up the reference count to create a new RawWaker
    {
        let cloned = ManuallyDrop::new(Arc::clone(&original));
        let cloned_refcount = Arc::strong_count(&cloned);

        assert_eq!(original_refcount + 1, cloned_refcount);
    }
    // Alternatively:
    // While ManuallyDrop::new(Arc::clone(&original)) works perfectly,
    // you will sometimes see people use Arc::into_raw for the final hand-off
    // to be even more explicit that the Arc has been converted back into a "floating" reference:
    // {
    //     // Increment count and immediately turn back into a raw pointer to "leak" it
    //     let _ = Arc::into_raw(Arc::clone(&original));
    // }
    RawWaker::new(ptr, &Task::WAKER_VTABLE)
}

fn drop(ptr: *const ()) {
    let _: Arc<Task> = unsafe { Arc::from_raw(ptr as _) };
}

fn wake(ptr: *const ()) {
    let arc: Arc<Task> = unsafe { Arc::from_raw(ptr as _) };
    let spawner = arc.spawner.clone();

    spawner.spawn_task(arc);
}

#[cfg(false)]
fn wake_by_ref(ptr: *const ()) {
    let arc: Arc<Task> = unsafe { Arc::from_raw(ptr as _) };

    arc.spawner.spawn_task(arc.clone());

    // we don't actually have ownership of this arc value
    // therefore we must not drop `arc`
    std::mem::forget(arc)
}

fn wake_by_ref(ptr: *const ()) {
    // 1. Reify the Arc from the raw pointer, but immediately wrap it
    //    in ManuallyDrop so it never gets dropped at the end of this scope.
    let arc = unsafe { ManuallyDrop::new(Arc::from_raw(ptr as *const Task)) };
    // 2. We can use it normally because ManuallyDrop implements Deref
    arc.spawner.spawn_task(Arc::clone(&arc));

    // No need for mem::forget(arc) here!
}

impl Task {
    const WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);

    pub fn waker(self: Arc<Self>) -> Waker {
        let opaque_ptr = Arc::into_raw(self) as *const ();
        let vtable = &Self::WAKER_VTABLE;

        unsafe { Waker::from_raw(RawWaker::new(opaque_ptr, vtable)) }
    }
}

// REACTOR
// NOTE: Handling Reactor - Executor Race condition:
// The Problem: Event Arrival vs. Waker Registration Timing
// The fundamental issue is that OS events and future polling happen asynchronously on different threads,
// and their timing is unpredictable.

// We need to handle the situation where
// The OS event arrived right after the socket returning WouldBlock and before the future registering its waker.
// The reactor saw no waker to wake, so it did nothing.
// The future then registered its waker and went to sleep—but the event already happened and won't happen again.
// The future is now stuck forever.
// By storing Status::Happened, the reactor "remembers" that the event occurred.
// When the future finally gets around to registering, it sees Happened and knows it can proceed immediately.

pub enum Status {
    Awaited(Waker), // "A future is waiting for this event"
    Happened,       // "The event already occurred, but now one was waiting"
}

pub struct Reactor {
    registry: Registry,
    statuses: Mutex<HashMap<Token, Status>>,
}

impl Reactor {
    pub fn get() -> &'static Self {
        static REACTOR: OnceLock<Reactor> = OnceLock::new();

        REACTOR.get_or_init(|| {
            let poll = mio::Poll::new().unwrap();
            let reactor = Reactor {
                registry: poll.registry().try_clone().unwrap(),
                statuses: Mutex::new(HashMap::new()),
            };

            std::thread::Builder::new()
                .name("reactor".to_owned())
                .spawn(|| run(poll))
                .unwrap();

            reactor
        })
    }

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
                        // NOTE: This branch never matches in this implementation
                        // Let's trace the lifecycle of a single I/O operation:
                        //
                        // First poll: HashMap is Vacant → inserts Awaited(waker) → returns Pending
                        // Event happens: Reactor replaces Awaited with Happened, wakes the future
                        // Second poll: HashMap contains Happened → removes it → returns Ready
                        // Operation completes: The poll_fn future resolves
                        // The key observation: between step 1 and step 3, the future is not polled again for this token.
                        // The only way to reach step 3 is by being woken, and being woken means the reactor already replaced Awaited with Happened.

                        // So the sequence is ALWAYS:
                        // Vacant → Awaited → Happened → Removed
                        // And NEVER:
                        // Awaited → Awaited (same token, different poll)

                        // Check if the new waker is the same, and avoid inserting it, saving a `clone`, if it is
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

    fn unique_token(&self) -> Token {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static CURRENT_TOKEN: AtomicUsize = AtomicUsize::new(0);

        Token(CURRENT_TOKEN.fetch_add(1, Ordering::Relaxed))
    }
}

fn run(mut poll: mio::Poll) -> ! {
    let reactor = Reactor::get();
    let mut events = Events::with_capacity(1024);

    loop {
        poll.poll(&mut events, None).unwrap();

        for event in &events {
            let mut guard = reactor.statuses.lock().unwrap();

            // Always mark as Happened, regardless of current state...
            let previous = guard.insert(event.token(), Status::Happened);

            //... But if someone was waiting, wake them!
            if let Some(Status::Awaited(waker)) = previous {
                waker.wake();
            }
        }
    }
}

// UDPSOCKET

pub struct UdpSocket {
    socket: mio::net::UdpSocket,
    token: Token,
}

impl UdpSocket {
    pub fn bind(addr: impl ToSocketAddrs) -> std::io::Result<Self> {
        let std_socket = std::net::UdpSocket::bind(addr)?;
        std_socket.set_nonblocking(true)?;

        let mut socket = mio::net::UdpSocket::from_std(std_socket);

        let reactor = Reactor::get();
        let token = reactor.unique_token();

        Reactor::get().registry.register(
            &mut socket,
            token,
            Interest::READABLE | Interest::WRITABLE,
        )?;

        Ok(self::UdpSocket { socket, token })
    }

    pub async fn send_to(&self, buf: &[u8], dest: SocketAddr) -> std::io::Result<usize> {
        loop {
            match self.socket.send_to(buf, dest) {
                Ok(value) => return Ok(value),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    std::future::poll_fn(|cx| Reactor::get().poll(self.token, cx)).await?
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        loop {
            match self.socket.recv_from(buf) {
                Ok(value) => return Ok(value),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    std::future::poll_fn(|cx| Reactor::get().poll(self.token, cx)).await?
                }
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        let _ = Reactor::get().registry.deregister(&mut self.socket);
    }
}
