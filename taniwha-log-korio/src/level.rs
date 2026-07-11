use korio::metadata::Severity;
use nixrs::log::Verbosity;

pub fn verbosity2severity(level: Verbosity) -> Severity {
    match level {
        Verbosity::Error => Severity::Error,
        Verbosity::Warn => Severity::Warn,
        Verbosity::Notice => Severity::Info2,
        Verbosity::Info => Severity::Info,
        Verbosity::Talkative => Severity::Debug3,
        Verbosity::Chatty => Severity::Debug2,
        Verbosity::Debug => Severity::Debug,
        Verbosity::Vomit => Severity::Trace,
    }
}

pub fn severity2verbosity(level: Severity) -> Verbosity {
    match level {
        Severity::Unspecified => Verbosity::default(),
        Severity::Trace => Verbosity::Vomit,
        Severity::Trace2 => Verbosity::Vomit,
        Severity::Trace3 => Verbosity::Vomit,
        Severity::Trace4 => Verbosity::Vomit,
        Severity::Debug => Verbosity::Debug,
        Severity::Debug2 => Verbosity::Chatty,
        Severity::Debug3 => Verbosity::Talkative,
        Severity::Debug4 => Verbosity::Talkative,
        Severity::Info => Verbosity::Info,
        Severity::Info2 => Verbosity::Notice,
        Severity::Info3 => Verbosity::Notice,
        Severity::Info4 => Verbosity::Notice,
        Severity::Warn => Verbosity::Warn,
        Severity::Warn2 => Verbosity::Warn,
        Severity::Warn3 => Verbosity::Warn,
        Severity::Warn4 => Verbosity::Warn,
        Severity::Error => Verbosity::Error,
        Severity::Error2 => Verbosity::Error,
        Severity::Error3 => Verbosity::Error,
        Severity::Error4 => Verbosity::Error,
        Severity::Fatal => Verbosity::Error,
        Severity::Fatal2 => Verbosity::Error,
        Severity::Fatal3 => Verbosity::Error,
        Severity::Fatal4 => Verbosity::Error,
    }
}
