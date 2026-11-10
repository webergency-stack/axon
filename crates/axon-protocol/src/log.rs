use std::sync::atomic::{AtomicBool, Ordering};

static LOG_INITIALIZED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Error,
    Warn,
    Info,
    Debug,
}

impl Level {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
        }
    }
}

/// Initializes standard output/error structured logging.
pub fn init_fmt() {
    LOG_INITIALIZED.store(true, Ordering::Relaxed);
}

#[allow(non_snake_case)]
pub fn init_Fmt() {
    init_fmt();
}

#[inline]
pub fn is_enabled(_level: Level) -> bool {
    LOG_INITIALIZED.load(Ordering::Relaxed)
}

#[inline]
pub fn emit(level: Level, msg: &str) {
    if is_enabled(level) {
        eprintln!("[{}] {}", level.as_str(), msg);
    }
}

#[macro_export]
macro_rules! __axon_log_inner {
    ($level:expr, ($($kvs:tt)*), $k:ident = ?$v:expr, $($rest:tt)+) => {
        $crate::__axon_log_inner!($level, ($($kvs)* $k = format!("{:?}", $v);), $($rest)+)
    };
    ($level:expr, ($($kvs:tt)*), $k:ident = %$v:expr, $($rest:tt)+) => {
        $crate::__axon_log_inner!($level, ($($kvs)* $k = format!("{}", $v);), $($rest)+)
    };
    ($level:expr, ($($kvs:tt)*), $k:ident = $v:expr, $($rest:tt)+) => {
        $crate::__axon_log_inner!($level, ($($kvs)* $k = format!("{:?}", $v);), $($rest)+)
    };
    ($level:expr, ($($kvs:tt)*), ?$k:ident, $($rest:tt)+) => {
        $crate::__axon_log_inner!($level, ($($kvs)* $k = format!("{:?}", $k);), $($rest)+)
    };
    ($level:expr, ($($kvs:tt)*), %$k:ident, $($rest:tt)+) => {
        $crate::__axon_log_inner!($level, ($($kvs)* $k = format!("{}", $k);), $($rest)+)
    };
    ($level:expr, ($($k:ident = $v:expr;)*), $($fmt:tt)+) => {{
        if $crate::log::is_enabled($level) {
            let mut msg = format!($($fmt)+);
            $(
                msg.push_str(&format!(" {}={}", stringify!($k), $v));
            )*
            $crate::log::emit($level, &msg);
        } else if false {
            let _ = format!($($fmt)+);
            $(
                let _ = $v;
            )*
        }
    }};
}

#[macro_export]
macro_rules! info {
    ($($arg:tt)+) => {
        $crate::__axon_log_inner!($crate::log::Level::Info, (), $($arg)+)
    };
}

#[macro_export]
macro_rules! warn {
    ($($arg:tt)+) => {
        $crate::__axon_log_inner!($crate::log::Level::Warn, (), $($arg)+)
    };
}

#[macro_export]
macro_rules! error {
    ($($arg:tt)+) => {
        $crate::__axon_log_inner!($crate::log::Level::Error, (), $($arg)+)
    };
}

#[macro_export]
macro_rules! debug {
    ($($arg:tt)+) => {
        $crate::__axon_log_inner!($crate::log::Level::Debug, (), $($arg)+)
    };
}

pub use crate::{debug, error, info, warn};
