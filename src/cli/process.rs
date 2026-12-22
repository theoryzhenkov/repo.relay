//! Process and signal calls that std does not offer.

use std::{
    io,
    os::{fd::RawFd, unix::process::CommandExt},
    process::Command,
    sync::atomic::{AtomicI32, Ordering},
};

use libc::{c_int, c_void, pid_t, siginfo_t, sigset_t};

/// Signals a caller sends to a command to stop it or to tell it something.
pub const FORWARDED: &[c_int] = &[
    libc::SIGHUP,
    libc::SIGINT,
    libc::SIGQUIT,
    libc::SIGTERM,
    libc::SIGUSR1,
    libc::SIGUSR2,
];

/// The command that signals to this process are passed on to, or 0.
static COMMAND: AtomicI32 = AtomicI32::new(0);

/// Blocks these signals in this thread and returns the mask from before.
pub fn block(signals: &[c_int]) -> sigset_t {
    let set = set(signals);
    // SAFETY: a zeroed sigset_t is valid, and both pointers outlive the call.
    unsafe {
        let mut before = std::mem::zeroed();
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut before);
        before
    }
}

pub fn restore(mask: &sigset_t) {
    // SAFETY: `mask` is a valid signal set; the old mask is not wanted.
    unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, mask, std::ptr::null_mut()) };
}

fn set(signals: &[c_int]) -> sigset_t {
    // SAFETY: `sigemptyset` initializes the set before it is used.
    unsafe {
        let mut set = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for signal in signals {
            libc::sigaddset(&mut set, *signal);
        }
        set
    }
}

/// Waits for a signal that `block` holds back.
pub fn await_signal(signal: c_int) {
    let set = set(&[signal]);
    let mut received = 0;
    // SAFETY: both pointers outlive the call.
    while unsafe { libc::sigwait(&set, &mut received) } != 0 {}
}

/// Starts the command with this signal mask instead of the current one.
pub fn with_mask(command: &mut Command, mask: sigset_t) {
    // SAFETY: the closure only makes an async-signal-safe call.
    unsafe {
        command.pre_exec(move || {
            restore(&mask);
            Ok(())
        })
    };
}

/// Starts the command in its own session, away from the caller's terminal and
/// process group, and lets it inherit these descriptors.
pub fn detach(command: &mut Command, inherit: Vec<RawFd>) {
    // SAFETY: the closure only makes async-signal-safe calls and allocates nothing.
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            for fd in &inherit {
                if libc::fcntl(*fd, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        })
    };
}

/// Passes signals sent to this process on to the command. The terminal sends
/// its signals to the whole process group, so the command already has those.
pub fn forward_to(command: pid_t) {
    COMMAND.store(command, Ordering::Relaxed);
    for signal in FORWARDED {
        // SAFETY: `forward` has the signature SA_SIGINFO asks for and makes only
        // async-signal-safe calls; zeroed sigactions are valid.
        unsafe {
            let mut current: libc::sigaction = std::mem::zeroed();
            libc::sigaction(*signal, std::ptr::null(), &mut current);
            // What the caller ignores, such as SIGHUP under nohup, stays ignored.
            if current.sa_sigaction != libc::SIG_DFL {
                continue;
            }
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = forward as *const () as usize;
            action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
            libc::sigaction(*signal, &action, std::ptr::null_mut());
        }
    }
}

extern "C" fn forward(signal: c_int, info: *mut siginfo_t, _: *mut c_void) {
    let command = COMMAND.load(Ordering::Relaxed);
    // SAFETY: the kernel passes a valid siginfo_t; the sender is 0 for signals
    // that come from the terminal.
    unsafe {
        if command > 0 && (*info).si_pid() != 0 {
            libc::kill(command, signal);
        }
    }
}

/// Waits until the command ends without freeing its process id, then stops
/// passing signals on to it.
pub fn await_end(command: pid_t) {
    // SAFETY: a zeroed siginfo_t is valid and outlives the call.
    unsafe {
        let mut info: siginfo_t = std::mem::zeroed();
        while libc::waitid(
            libc::P_PID,
            command as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOWAIT,
        ) == -1
            && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
        {}
    }
    COMMAND.store(0, Ordering::Relaxed);
}

/// Sends a signal to a process, or to a process group if `target` is negative.
pub fn signal(target: pid_t, signal: c_int) -> io::Result<()> {
    // SAFETY: `kill` takes no pointers.
    match unsafe { libc::kill(target, signal) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

/// Ends this process by a signal, so that its parent sees what a parent of the
/// command would have seen.
pub fn die_by(signal: c_int) -> ! {
    // SAFETY: plain system calls on values that outlive them.
    unsafe {
        // The command left a core dump if it was to leave one.
        let none = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        libc::setrlimit(libc::RLIMIT_CORE, &none);
        libc::signal(signal, libc::SIG_DFL);
        libc::pthread_sigmask(libc::SIG_UNBLOCK, &set(&[signal]), std::ptr::null_mut());
        libc::raise(signal);
    }
    std::process::exit(128 + signal);
}

/// Closes every descriptor beyond stdio but these.
pub fn close_all_but(keep: &[RawFd]) -> io::Result<()> {
    let mut open: Vec<RawFd> = Vec::new();
    for entry in std::fs::read_dir("/dev/fd")? {
        open.extend(
            entry?
                .file_name()
                .to_str()
                .and_then(|fd| fd.parse::<RawFd>().ok()),
        );
    }
    for fd in open {
        if fd > 2 && !keep.contains(&fd) {
            // SAFETY: called before anything in this process owns a descriptor.
            unsafe { libc::close(fd) };
        }
    }
    Ok(())
}

/// Points stdin, stdout, and stderr at /dev/null.
pub fn drop_stdio() -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let null = std::fs::File::options()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    for fd in 0..=2 {
        // SAFETY: both descriptors are open, and std never assumes what 0 to 2 are.
        if unsafe { libc::dup2(null.as_raw_fd(), fd) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// How many bytes a pipe holds that nobody has read yet.
pub fn unread(pipe: RawFd) -> usize {
    let mut bytes: c_int = 0;
    // SAFETY: FIONREAD writes one int.
    unsafe { libc::ioctl(pipe, libc::FIONREAD, &mut bytes) };
    bytes.try_into().unwrap_or(0)
}

/// Waits until one of the descriptors is ready, and says which are.
pub fn poll<const N: usize>(wanted: [(RawFd, i16); N]) -> io::Result<[bool; N]> {
    let mut fds = wanted.map(|(fd, events)| libc::pollfd {
        fd,
        events,
        revents: 0,
    });
    // SAFETY: the array outlives the call and N is its length.
    while unsafe { libc::poll(fds.as_mut_ptr(), N as libc::nfds_t, -1) } == -1 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(fds.map(|fd| fd.revents != 0))
}

/// When a process started, which with its id and the boot tells it apart from
/// any later process with that id. Nothing if it has ended.
#[cfg(target_os = "macos")]
pub fn started(pid: pid_t) -> Option<String> {
    // SAFETY: the kernel writes at most `size` bytes into a plain struct.
    let info = unsafe {
        let mut info: libc::proc_bsdinfo = std::mem::zeroed();
        let size = size_of_val(&info) as c_int;
        let buffer = (&raw mut info).cast();
        if libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, buffer, size) != size {
            return None;
        }
        info
    };
    (info.pbi_status != libc::SZOMB)
        .then(|| format!("{}.{:06}", info.pbi_start_tvsec, info.pbi_start_tvusec))
}

#[cfg(not(target_os = "macos"))]
pub fn started(pid: pid_t) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The second field is the program's name, which can contain anything.
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    if matches!(fields.next()?, "Z" | "X") {
        return None;
    }
    // Field 22, in clock ticks since boot.
    fields.nth(18).map(str::to_owned)
}

/// An id of this machine's current boot.
#[cfg(target_os = "macos")]
pub fn boot() -> Option<String> {
    let mut buffer = [0_u8; 64];
    let mut size = buffer.len();
    // SAFETY: the kernel writes at most `size` bytes into the buffer.
    let failed = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            buffer.as_mut_ptr().cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if failed != 0 {
        return None;
    }
    let text = std::ffi::CStr::from_bytes_until_nul(&buffer).ok()?;
    Some(text.to_str().ok()?.to_owned())
}

#[cfg(not(target_os = "macos"))]
pub fn boot() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    Some(id.trim().to_owned())
}
