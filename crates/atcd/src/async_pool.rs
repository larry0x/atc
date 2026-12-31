use {
    crate::error::DaemonError,
    nix::fcntl::{FcntlArg, FdFlag, OFlag, fcntl},
    std::{
        collections::VecDeque,
        io::{ErrorKind, Read, Write},
        os::{
            fd::{AsFd, BorrowedFd},
            unix::net::UnixStream,
        },
        sync::{Arc, Condvar, Mutex, mpsc},
        thread::{self, JoinHandle},
    },
};

/// Default number of off-thread worker threads in [`AsyncWorkerPool`].
pub const DEFAULT_WORKER_THREADS: usize = 4;

/// Default bounded queue depth of pending off-thread tasks in [`AsyncWorkerPool`].
pub const MAX_QUEUED_WORKER_TASKS: usize = 256;

type BoxedJob = Box<dyn FnOnce() + Send + 'static>;

struct SharedQueue {
    jobs: VecDeque<BoxedJob>,
    reserved: usize,
    shutdown: bool,
}

/// Owned RAII capacity reservation for one off-thread task in [`AsyncWorkerPool`].
///
/// Holds an [`Arc`] rather than borrowing `&AsyncWorkerPool`, allowing the coordinator to reserve
/// worker capacity **prior** to mutating tab or client collections without borrow-checker conflicts.
/// If dropped without calling [`Self::submit`], the reserved queue slot is released automatically.
pub struct WorkerPermit<T> {
    shared: Arc<(Mutex<SharedQueue>, Condvar)>,
    completed_tx: mpsc::Sender<T>,
    wakeup_writer: Arc<UnixStream>,
    max_queued_tasks: usize,
    consumed: bool,
}

impl<T: Send + 'static> WorkerPermit<T> {
    /// Consumes this reservation and infallibly enqueues `job` onto the worker pool.
    pub fn submit<F>(mut self, job: F)
    where
        F: FnOnce() -> T + Send + 'static,
    {
        self.consumed = true;
        let tx = self.completed_tx.clone();
        let wakeup = Arc::clone(&self.wakeup_writer);
        let wrapped: BoxedJob = Box::new(move || {
            let outcome = job();
            let _ = tx.send(outcome);
            let mut writer = wakeup.as_ref();
            let _ = writer.write(&[1_u8]);
        });

        let (lock, cvar) = &*self.shared;
        if let Ok(mut guard) = lock.lock() {
            guard.reserved = guard.reserved.saturating_sub(1);
            if !guard.shutdown {
                debug_assert!(guard.jobs.len() < self.max_queued_tasks);
                guard.jobs.push_back(wrapped);
                cvar.notify_one();
            }
        }
    }
}

impl<T> Drop for WorkerPermit<T> {
    fn drop(&mut self) {
        if !self.consumed
            && let Ok(mut guard) = self.shared.0.lock()
        {
            guard.reserved = guard.reserved.saturating_sub(1);
        }
    }
}

/// Bounded worker thread pool paired with a non-blocking `UnixStream` wakeup socketpair for `poll(2)`.
pub struct AsyncWorkerPool<T> {
    shared: Arc<(Mutex<SharedQueue>, Condvar)>,
    max_queued_tasks: usize,
    completed_tx: mpsc::Sender<T>,
    completed_rx: mpsc::Receiver<T>,
    wakeup_reader: UnixStream,
    wakeup_writer: Arc<UnixStream>,
    workers: Vec<JoinHandle<()>>,
}

impl<T: Send + 'static> AsyncWorkerPool<T> {
    /// Spawns `worker_threads` background workers (`>= 1`) with queue capacity `max_queued_tasks` (`>= 1`).
    pub fn new(worker_threads: usize, max_queued_tasks: usize) -> Result<Self, DaemonError> {
        let threads = worker_threads.max(1);
        let queue_cap = max_queued_tasks.max(1);

        let (wakeup_reader, wakeup_writer) =
            UnixStream::pair().map_err(|source| DaemonError::Io {
                context: "creating worker pool wakeup UnixStream socketpair",
                source,
            })?;
        configure_cloexec_nonblocking(&wakeup_reader)?;
        configure_cloexec_nonblocking(&wakeup_writer)?;

        let (completed_tx, completed_rx) = mpsc::channel();
        let shared = Arc::new((
            Mutex::new(SharedQueue {
                jobs: VecDeque::with_capacity(queue_cap.min(64)),
                reserved: 0,
                shutdown: false,
            }),
            Condvar::new(),
        ));

        let mut workers = Vec::with_capacity(threads);
        for idx in 0..threads {
            let worker_shared = Arc::clone(&shared);
            let handle = thread::Builder::new()
                .name(format!("atcd-worker-{idx}"))
                .spawn(move || worker_loop(&worker_shared))
                .map_err(|source| DaemonError::Io {
                    context: "spawning atcd worker thread",
                    source,
                })?;
            workers.push(handle);
        }

        Ok(Self {
            shared,
            max_queued_tasks: queue_cap,
            completed_tx,
            completed_rx,
            wakeup_reader,
            wakeup_writer: Arc::new(wakeup_writer),
            workers,
        })
    }

    /// Borrows the non-blocking readable half of the wakeup socketpair for `poll(2)` `POLLIN` registration.
    pub fn wakeup_fd(&self) -> BorrowedFd<'_> {
        self.wakeup_reader.as_fd()
    }

    /// Attempts to reserve one slot in the bounded task queue without blocking.
    ///
    /// Returns `Ok(None)` when `queued + reserved >= max_queued_tasks` or the pool is shutting down.
    pub fn try_reserve(&self) -> Result<Option<WorkerPermit<T>>, DaemonError> {
        let mut guard = self.shared.0.lock().map_err(|_| DaemonError::Io {
            context: "locking worker pool task queue",
            source: std::io::Error::other("worker pool mutex poisoned"),
        })?;
        if guard.shutdown
            || guard.jobs.len().saturating_add(guard.reserved) >= self.max_queued_tasks
        {
            return Ok(None);
        }
        guard.reserved += 1;
        drop(guard);

        Ok(Some(WorkerPermit {
            shared: Arc::clone(&self.shared),
            completed_tx: self.completed_tx.clone(),
            wakeup_writer: Arc::clone(&self.wakeup_writer),
            max_queued_tasks: self.max_queued_tasks,
            consumed: false,
        }))
    }

    /// Drains all wakeup notification bytes and returns all completed task results currently ready.
    pub fn drain_completed(&mut self) -> Vec<T> {
        drain_socket_nonblocking(&mut self.wakeup_reader);
        let mut out: Vec<T> = self.completed_rx.try_iter().collect();
        drain_socket_nonblocking(&mut self.wakeup_reader);
        out.extend(self.completed_rx.try_iter());
        out
    }

    /// Signals all worker threads to stop and joins them cleanly.
    pub fn shutdown_and_join(&mut self) {
        let (lock, cvar) = &*self.shared;
        if let Ok(mut guard) = lock.lock() {
            guard.shutdown = true;
            guard.jobs.clear();
            cvar.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl<T> Drop for AsyncWorkerPool<T> {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.shared;
        if let Ok(mut guard) = lock.lock() {
            guard.shutdown = true;
            guard.jobs.clear();
            cvar.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn worker_loop(shared: &(Mutex<SharedQueue>, Condvar)) {
    let (lock, cvar) = shared;
    loop {
        let job = {
            let Ok(mut guard) = lock.lock() else {
                return;
            };
            while !guard.shutdown && guard.jobs.is_empty() {
                let Ok(next_guard) = cvar.wait(guard) else {
                    return;
                };
                guard = next_guard;
            }
            if guard.shutdown {
                return;
            }
            guard.jobs.pop_front()
        };
        if let Some(task) = job {
            task();
        }
    }
}

fn drain_socket_nonblocking(stream: &mut UnixStream) {
    let mut scratch = [0_u8; 256];
    loop {
        match stream.read(&mut scratch) {
            Ok(0) => break,
            Ok(_) => continue,
            Err(err) if err.kind() == ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
}

fn configure_cloexec_nonblocking<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw_fd_flags = fcntl(&fd, FcntlArg::F_GETFD).map_err(|source| DaemonError::Nix {
        context: "reading wakeup socketpair FD flags",
        source,
    })?;
    let next_fd_flags = FdFlag::from_bits_retain(raw_fd_flags) | FdFlag::FD_CLOEXEC;
    fcntl(&fd, FcntlArg::F_SETFD(next_fd_flags)).map_err(|source| DaemonError::Nix {
        context: "setting FD_CLOEXEC on wakeup socketpair",
        source,
    })?;

    let raw_fl = fcntl(&fd, FcntlArg::F_GETFL).map_err(|source| DaemonError::Nix {
        context: "reading wakeup socketpair status flags",
        source,
    })?;
    let next_fl = OFlag::from_bits_retain(raw_fl) | OFlag::O_NONBLOCK;
    fcntl(&fd, FcntlArg::F_SETFL(next_fl)).map_err(|source| DaemonError::Nix {
        context: "setting O_NONBLOCK on wakeup socketpair",
        source,
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        nix::poll::{PollFd, PollFlags, PollTimeout, poll},
        std::sync::Barrier,
    };

    #[test]
    fn worker_permit_enforces_queue_bound_releases_on_drop_and_wakes_poll_fd()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut pool = AsyncWorkerPool::<u32>::new(1, 1)?;
        let started_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        // 1. Occupy the single worker thread deterministically via `started_barrier`.
        let p1 = pool.try_reserve()?.expect("slot 1 available");
        let sb = Arc::clone(&started_barrier);
        let rb = Arc::clone(&release_barrier);
        p1.submit(move || {
            sb.wait();
            rb.wait();
            10
        });
        started_barrier.wait();

        // 2. Reserve the single queued slot without submitting yet; a third reservation must return `None`,
        //    and dropping the unsubmitted permit must immediately free the slot!
        let unsubmitted = pool.try_reserve()?.expect("queued slot available");
        assert!(pool.try_reserve()?.is_none());
        drop(unsubmitted);

        let p2 = pool
            .try_reserve()?
            .expect("queued slot released after unsubmitted permit drop");
        assert!(pool.try_reserve()?.is_none());
        p2.submit(|| 20);

        // Release worker 1 and wait via `poll(2)` on `wakeup_fd()` until both results arrive.
        release_barrier.wait();
        let mut collected = Vec::new();
        while collected.len() < 2 {
            let mut pfd = [PollFd::new(pool.wakeup_fd(), PollFlags::POLLIN)];
            let _ = poll(&mut pfd, PollTimeout::from(1000_u16))?;
            collected.extend(pool.drain_completed());
        }
        assert_eq!(collected, vec![10, 20]);
        pool.shutdown_and_join();
        Ok(())
    }
}
