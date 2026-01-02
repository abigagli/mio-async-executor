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
        // while let Ok(task) = self.todo.recv() {
        //     let mut future = task.future.lock().unwrap();

        //     // make a context (explained later)
        //     let waker = Arc::clone(&task).waker();
        //     let mut context = Context::from_waker(&waker);

        //     // Allow the future some CPU time to make progress
        //     let _ = future.as_mut().poll(&mut context);
        // }
    }
    fn poll_task(&mut self, index: usize) {
        // Retrieve the task from the slab using the ID
        if let Some(task) = self.tasks.get_mut(index) {
            let waker = create_waker(index);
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

    // Initialize the global sender for wakers
    let _ = GLOBAL_SENDER.set(cmds_sender.clone());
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

static GLOBAL_SENDER: OnceLock<mpsc::SyncSender<ExecutorDo>> = OnceLock::new();
const WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    |ptr| RawWaker::new(ptr, &WAKER_VTABLE), // clone: just copy the index pointer
    |ptr| {
        // wake
        let index = ptr as usize;
        if let Some(sender) = GLOBAL_SENDER.get() {
            let _ = sender.send(ExecutorDo::Wake(index));
        }
    },
    |ptr| {
        // wake_by_ref
        let index = ptr as usize;
        if let Some(sender) = GLOBAL_SENDER.get() {
            let _ = sender.send(ExecutorDo::Wake(index));
        }
    },
    |_| {}, // drop: nothing to do for a usize
);
fn create_waker(index: usize) -> Waker {
    let ptr = index as *const ();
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
