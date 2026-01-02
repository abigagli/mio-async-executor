use std::{
    collections::{hash_map::Entry, HashMap},
    future::Future,
    io::ErrorKind,
    net::{SocketAddr, ToSocketAddrs},
    pin::Pin,
    sync::{mpsc, Mutex, OnceLock},
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use mio::{Events, Interest, Registry, Token};

enum ExecutorDo {
    NewTask(Task),
    Wake(usize),
}

pub(crate) struct Task {
    future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    cmds_to_executor: mpsc::SyncSender<ExecutorDo>,
}

pub struct Executor {
    tasks: slab::Slab<Task>,
    todo: mpsc::Receiver<ExecutorDo>,
}

impl Executor {
    pub fn run(&mut self) {
        while let Ok(msg) = self.todo.recv() {
            match msg {
                ExecutorDo::NewTask(task) => {
                    // 1. Assign a unique ID to the task by inserting it into the Slab
                    let index = self.tasks.insert(task);
                    // 2. Poll it for the first time
                    self.poll_task(index);
                }
                ExecutorDo::Wake(index) => {
                    // 3. A waker signaled that this task is ready to make progress
                    self.poll_task(index);
                }
            }
        }
    }
    fn poll_task(&mut self, index: usize) {
        // Retrieve the task from the slab using the ID
        if let Some(task) = self.tasks.get_mut(index) {
            let waker = create_waker(index, task.cmds_to_executor.clone());
            let mut context = Context::from_waker(&waker);
            // Poll the future. If it's done, we can remove it from the Slab,
            // effectively dropping the Task and its Future.
            if task.future.as_mut().poll(&mut context).is_ready() {
                self.tasks.remove(index);
            }
        }
    }
}

#[derive(Clone)]
pub struct Spawner {
    cmds_to_executor: mpsc::SyncSender<ExecutorDo>,
}

impl Spawner {
    pub fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let task = Task {
            future: Box::pin(future),
            cmds_to_executor: self.cmds_to_executor.clone(),
        };

        self.spawn_task(task)
    }

    pub(crate) fn spawn_task(&self, task: Task) {
        self.cmds_to_executor
            .send(ExecutorDo::NewTask(task))
            .expect("too many tasks queued");
    }
}

pub fn new_executor_spawner() -> (Executor, Spawner) {
    const MAX_QUEUED_TASKS: usize = 10_000;

    let (cmds_sender, todo_queue) = mpsc::sync_channel(MAX_QUEUED_TASKS);

    (
        Executor {
            tasks: slab::Slab::new(),
            todo: todo_queue,
        },
        Spawner {
            cmds_to_executor: cmds_sender,
        },
    )
}

// -- WAKER

// WakerData package to be stored in the RawWaker's data pointer
struct WakerData {
    index: usize,
    cmds_to_executor: mpsc::SyncSender<ExecutorDo>,
}
const WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    // clone
    |ptr| {
        // Must produce a new, independent RawWaker
        // We create a completely new Box. If you clone a Waker you now have two separate
        // heap allocations. Dropping one does not affect the other.
        let data = unsafe { &*(ptr as *const WakerData) }; // 1. Peek at the existing data
        let cloned_data = Box::new(WakerData {
            // 2. Create a brand new heap allocation
            index: data.index,
            cmds_to_executor: data.cmds_to_executor.clone(),
        });
        RawWaker::new(Box::into_raw(cloned_data) as *const (), &WAKER_VTABLE) // 3. Hand over new pointer
    },
    // wake
    |ptr| {
        // Must wake the task AND consume the waker.
        // We call `Box::from_raw` to reclaim ownership: by using `Box::from_raw`, we ensure that the memory is deallocated when the Box goes out of scope.
        let data = unsafe { Box::from_raw(ptr as *mut WakerData) }; // 1. Reclaim ownership
        let _ = data.cmds_to_executor.send(ExecutorDo::Wake(data.index));
        // 2. Function ends, `data` (the Box) goes out of scope and is DEALLOCATED.
    },
    // wake_by_ref
    |ptr| {
        // Must wake the task but NOT consume the waker.
        // We never call `Box::from_raw`. We just peek at the pointer to get the sender and index.
        // The Waker remains valid for future use.
        let data = unsafe { &*(ptr as *const WakerData) }; // 1. Access as a reference (peek at the existing data)
        let _ = data.cmds_to_executor.send(ExecutorDo::Wake(data.index));
        // 2. No ownership was reclaimed, so no deallocation happens.
    },
    // drop
    |ptr| {
        // Same as `wake`, but we don't send a message to the executor.
        let _ = unsafe { Box::from_raw(ptr as *mut WakerData) }; // 1. Reclaim ownership

        // 2. `Box` is dropped immediately, memory is freed.
    },
);

fn create_waker(index: usize, cmds_to_executor: mpsc::SyncSender<ExecutorDo>) -> Waker {
    let data = Box::new(WakerData {
        index,
        cmds_to_executor,
    });
    let ptr = Box::into_raw(data) as *const ();
    unsafe { Waker::from_raw(RawWaker::new(ptr, &WAKER_VTABLE)) }
}

// REACTOR

pub enum Status {
    Awaited(Waker),
    Happened,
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
                vacant.insert(Status::Awaited(cx.waker().clone()));
                Poll::Pending
            }
            Entry::Occupied(mut occupied) => {
                match occupied.get() {
                    Status::Awaited(waker) => {
                        // Check if the new waker is the same, saving a `clone` if it is
                        if !waker.will_wake(cx.waker()) {
                            occupied.insert(Status::Awaited(cx.waker().clone()));
                        }
                        Poll::Pending
                    }
                    Status::Happened => {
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

            let previous = guard.insert(event.token(), Status::Happened);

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
