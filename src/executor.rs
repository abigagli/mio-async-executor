use std::{
    cell::RefCell,
    collections::{hash_map::Entry, HashMap},
    future::Future,
    io::ErrorKind,
    net::{SocketAddr, ToSocketAddrs},
    pin::Pin,
    rc::Rc,
    sync::mpsc,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use mio::{Events, Interest, Token};

pub(crate) struct Task {
    future: RefCell<Pin<Box<dyn Future<Output = ()> + 'static>>>,
    spawner: Spawner,
}

pub struct Executor {
    ready_queue: mpsc::Receiver<Rc<Task>>,
}

impl Executor {
    pub fn run_single_threaded(&self) {
        loop {
            match self.ready_queue.try_recv() {
                Ok(task) => {
                    let mut future = task.future.borrow_mut();

                    // make a context
                    let waker = Rc::clone(&task).waker();
                    let mut context = Context::from_waker(&waker);

                    // Allow the future some CPU time to make progress
                    let _ = future.as_mut().poll(&mut context);
                }
                Err(mpsc::TryRecvError::Empty) => {
                    // Queue is empty, wait for I/O events to wake something up
                    // This is a blocking poll, since we don't have any tasks ready to run
                    // and we want to sleep until an event occurs, since there's nothing
                    // else we have to do unless a new task is added to the queue.
                    Reactor::poll_mio_events(true);
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    // All spawners are gone and no more tasks are ready
                    break;
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct Spawner {
    task_sender: mpsc::SyncSender<Rc<Task>>,
}

impl Spawner {
    pub fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let task = Rc::new(Task {
            future: RefCell::new(Box::pin(future)),
            spawner: self.clone(),
        });

        self.spawn_task(task)
    }

    pub(crate) fn spawn_task(&self, task: Rc<Task>) {
        self.task_sender.send(task).expect("too many tasks queued");
    }
}

pub fn new_executor_spawner() -> (Executor, Spawner) {
    const MAX_QUEUED_TASKS: usize = 10_000;

    let (task_sender, ready_queue) = mpsc::sync_channel(MAX_QUEUED_TASKS);

    (Executor { ready_queue }, Spawner { task_sender })
}

// -- WAKER

fn clone(ptr: *const ()) -> RawWaker {
    let original: Rc<Task> = unsafe { Rc::from_raw(ptr as _) };

    // Increment the inner counter of the Rc.
    let cloned = original.clone();

    // now forget the Rc<Task> so the refcount isn't decremented
    std::mem::forget(original);
    std::mem::forget(cloned);

    RawWaker::new(ptr, &Task::WAKER_VTABLE)
}

fn drop(ptr: *const ()) {
    let _: Rc<Task> = unsafe { Rc::from_raw(ptr as _) };
}

fn wake(ptr: *const ()) {
    let rc: Rc<Task> = unsafe { Rc::from_raw(ptr as _) };
    let spawner = rc.spawner.clone();

    spawner.spawn_task(rc);
}

fn wake_by_ref(ptr: *const ()) {
    let rc: Rc<Task> = unsafe { Rc::from_raw(ptr as _) };

    rc.spawner.spawn_task(rc.clone());

    // we don't actually have ownership of this rc value
    // therefore we must not drop `rc`
    std::mem::forget(rc)
}

impl Task {
    const WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);

    pub fn waker(self: Rc<Self>) -> Waker {
        let opaque_ptr = Rc::into_raw(self) as *const ();
        let vtable = &Self::WAKER_VTABLE;

        unsafe { Waker::from_raw(RawWaker::new(opaque_ptr, vtable)) }
    }
}

// REACTOR

pub enum Status {
    Awaited(Waker),
    Happened,
}

pub struct Reactor {
    // Why RefCell for Poll?
    // Even if we are on one thread, mio::Poll is designed to be the "owner" of the event loop.
    // By wrapping it in RefCell, we allow the Executor to borrow it mutably only when it's time to check for events,
    // while allowing others (like UdpSocket) to borrow it immutably just to get the Registry handle.
    poll: RefCell<mio::Poll>,
    statuses: RefCell<HashMap<Token, Status>>,
}

impl Reactor {
    /*
    The transmute trick to get a 'static reference from a thread-local is a known "hack" in the Rust community,
    often used to bypass lifetime friction in single-threaded applications.
    However, it is technically unsound and generally discouraged in production-grade code.
    1. Is it safe?
    Strictly speaking, no. A thread_local! variable is dropped when the thread exits.
    By transmuting it to 'static, you are promising the compiler that the data will live for the entire duration of the program.
    If you were to:
     A) Exit the thread that owns the Reactor.
     B) Try to use that "static" reference from another thread or a global context. ...you would be accessing freed memory.

    In your specific case, since the Reactor is on the main thread and your program likely exits entirely when the main thread ends,
    you "get away with it."
    But it is a ticking time bomb if the code is ever moved to a multi-threaded context or a library.
    pub fn get() -> &'static Self {
        thread_local! {
            static REACTOR: Reactor = Reactor {
                poll: RefCell::new(mio::Poll::new().unwrap()),
                statuses: RefCell::new(HashMap::new()),
            };
        }
        // We use a small unsafe transmute to return a 'static ref.
        // SAFETY: This is safe here because the Reactor lives as long as the thread,
        // and we are only accessing it from this thread.
        REACTOR.with(|r| unsafe { std::mem::transmute::<&Reactor, &'static Reactor>(r) })
    }
    */

    pub fn with<F, R>(f: F) -> R
    where
        F: FnOnce(&Reactor) -> R,
    {
        thread_local! {
            static REACTOR: Reactor = Reactor {
                poll: RefCell::new(mio::Poll::new().unwrap()),
                statuses: RefCell::new(HashMap::new()),
            };
        }
        REACTOR.with(f)
    }
    pub fn register_socket(
        socket: &mut mio::net::UdpSocket,
        token: Token,
        interest: Interest,
    ) -> std::io::Result<()> {
        Self::with(|r| {
            r.poll
                .borrow_mut()
                .registry()
                .register(socket, token, interest)
        })
    }
    pub fn deregister_socket(socket: &mut mio::net::UdpSocket) -> std::io::Result<()> {
        Self::with(|r| r.poll.borrow_mut().registry().deregister(socket))
    }

    /// Checks if the event has already happened otherwise registers the waker with the reactor
    /// When a socket calls Reactor::poll, it's essentially asking: "Is I/O ready, or should I leave my waker here?"
    pub fn poll(token: Token, cx: &mut Context) -> Poll<std::io::Result<()>> {
        Self::with(|r| r.poll_impl(token, cx))
    }

    fn poll_impl(&self, token: Token, cx: &mut Context) -> Poll<std::io::Result<()>> {
        let mut guard = self.statuses.borrow_mut();
        match guard.entry(token) {
            Entry::Vacant(vacant) => {
                // First time polling: socket isn't ready, so store the waker.
                vacant.insert(Status::Awaited(cx.waker().clone()));
                Poll::Pending
            }
            Entry::Occupied(mut occupied) => {
                match occupied.get() {
                    Status::Awaited(waker) => {
                        // Check if the new waker is the same, saving a `clone` if it is not
                        // IOW: already waiting. Check if we need to update the waker.
                        if !waker.will_wake(cx.waker()) {
                            occupied.insert(Status::Awaited(cx.waker().clone()));
                        }
                        Poll::Pending
                    }
                    Status::Happened => {
                        // I/O ready! Clear the status and let the task proceed.
                        occupied.remove();
                        Poll::Ready(Ok(()))
                    }
                }
            }
        }
    }

    /// Poll Mio events and wake up tasks
    /// this replaces the `run` function that was executed in a background Reactor thread
    pub fn poll_mio_events(block: bool) {
        Self::with(|r| r.poll_mio_events_impl(block))
    }
    pub fn poll_mio_events_impl(&self, block: bool) {
        let mut events = Events::with_capacity(1024);
        let timeout = if block {
            // This tells the OS to block the thread indefinitely until at least one event occurs.
            // The thread "sleeps" and consumes zero CPU while waiting.
            None
        } else {
            // This tells the OS to check for any currently available events and return immediately, even if none are found.
            Some(std::time::Duration::from_millis(0))
        };
        // Borrow poll mutably to call poll()
        self.poll.borrow_mut().poll(&mut events, timeout).unwrap();
        for event in &events {
            let mut guard = self.statuses.borrow_mut();
            let previous = guard.insert(event.token(), Status::Happened);
            if let Some(Status::Awaited(waker)) = previous {
                waker.wake();
            }
        }
    }
    pub fn unique_token() -> Token {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CURRENT_TOKEN: AtomicUsize = AtomicUsize::new(0);
        Token(CURRENT_TOKEN.fetch_add(1, Ordering::Relaxed))
    }
}

//
// Just left for reference on how the previous implementation with Reactor background thread worked
//
// fn run(mut poll: mio::Poll) -> ! {
//     let reactor = Reactor::get();
//     let mut events = Events::with_capacity(1024);
//     loop {
//         poll.poll(&mut events, None).unwrap();
//         for event in &events {
//             let mut guard = reactor.statuses.borrow_mut();
//             let previous = guard.insert(event.token(), Status::Happened);
//             if let Some(Status::Awaited(waker)) = previous {
//                 waker.wake();
//             }
//         }
//     }
// }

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

        let token = Reactor::unique_token();

        Reactor::register_socket(&mut socket, token, Interest::READABLE | Interest::WRITABLE)?;

        Ok(self::UdpSocket { socket, token })
    }

    pub async fn send_to(&self, buf: &[u8], dest: SocketAddr) -> std::io::Result<usize> {
        loop {
            match self.socket.send_to(buf, dest) {
                Ok(value) => return Ok(value),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    std::future::poll_fn(|cx| Reactor::poll(self.token, cx)).await?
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
                    std::future::poll_fn(|cx| Reactor::poll(self.token, cx)).await?
                }
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        let _ = Reactor::deregister_socket(&mut self.socket);
    }
}
