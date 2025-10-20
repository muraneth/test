use chrono::Local;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy)]
pub enum LogLevel {
    DEBUG,
    INFO,
    WARN,
    ERROR,
}

impl LogLevel {
    fn as_str(&self) -> &'static str {
        match self {
            LogLevel::DEBUG => "DEBUG",
            LogLevel::INFO => "INFO",
            LogLevel::WARN => "WARN",
            LogLevel::ERROR => "ERROR",
        }
    }
}

pub struct Logger;

impl Logger {
    pub fn log(level: LogLevel, message: &str, file: &str, line: u32) {
        let timestamp = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
        println!(
            "[{}] [{}] [{}:{}] {}",
            timestamp,
            level.as_str(),
            file,
            line,
            message
        );
    }

    pub fn debug(message: &str, file: &str, line: u32) {
        Self::log(LogLevel::DEBUG, message, file, line);
    }

    pub fn info(message: &str, file: &str, line: u32) {
        Self::log(LogLevel::INFO, message, file, line);
    }

    pub fn warn(message: &str, file: &str, line: u32) {
        Self::log(LogLevel::WARN, message, file, line);
    }

    pub fn error(message: &str, file: &str, line: u32) {
        Self::log(LogLevel::ERROR, message, file, line);
    }
}

#[macro_export]
macro_rules! log_debug {
    ($($arg:tt)*) => {
        $crate::utils::logger::Logger::debug(&format!($($arg)*), file!(), line!())
    };
}

#[macro_export]
macro_rules! log_info {
    () => {
        $crate::utils::logger::Logger::info("", file!(), line!())
    };
    ($($arg:tt)*) => {
        $crate::utils::logger::Logger::info(&format!($($arg)*), file!(), line!())
    };
}

#[macro_export]
macro_rules! log_warn {
    () => {
        $crate::utils::logger::Logger::warn("", file!(), line!())
    };
    ($($arg:tt)*) => {
        $crate::utils::logger::Logger::warn(&format!($($arg)*), file!(), line!())
    };
}

#[macro_export]
macro_rules! log_error {
    ($($arg:tt)*) => {
        $crate::utils::logger::Logger::error(&format!($($arg)*), file!(), line!())
    };
}
