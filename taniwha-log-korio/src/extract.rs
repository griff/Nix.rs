use std::ops::Add;

use http::Uri;
use korio::metadata::{Key, Visit};
use korio_capture::extract::{Convert, Extract, Parse};
use nixrs::ByteString;
use nixrs::log::{
    ActivityId, ActivityType, Field, Message, ParsedResultType, ResultType, StoreUri, Verbosity,
};
use nixrs::store_path::FullStorePath;
use tracing::error;

use crate::attrs::ATTR_PREFIX_NIX_LOG_FIELDS;

macro_rules! make_extractors {
    ($(attr($name:ident, $value:ty);)+) => {
        #[doc(hidden)]
        #[allow(non_snake_case, non_camel_case_types)]
        pub mod ValueTypes {
            use super::*;
            $(
                pub type $name = $value;
            )+
        }
    };
}

make_extractors! {
    attr(ATTR_BODY_RAW, Vec<u8>);
    attr(ATTR_FILE_SIZE, u64);
    attr(ATTR_FILE_BLOCKS, u64);
    attr(ATTR_MESSAGE, String);
    attr(ATTR_NIX_BUILD_DRV, Parse<FullStorePath>);
    attr(ATTR_NIX_BUILD_MACHINE, String);
    attr(ATTR_NIX_BUILD_RESOLVED, Parse<FullStorePath>);
    attr(ATTR_NIX_BUILD_ROUNDS_CURRENT, u64);
    attr(ATTR_NIX_BUILD_ROUNDS_TOTAL, u64);
    attr(ATTR_NIX_COPY_SOURCE_URI, Parse<StoreUri>);
    attr(ATTR_NIX_COPY_DEST_URI, Parse<StoreUri>);
    attr(ATTR_NIX_LOG_LEVEL, Convert<u16, Verbosity>);
    attr(ATTR_NIX_LOG_TEXT, Vec<u8>);
    attr(ATTR_NIX_LOG_ACTIVITY_ID, Convert<u64, ActivityId>);
    attr(ATTR_NIX_LOG_PARENT_ACTIVITY_ID, Convert<u64, ActivityId>);
    attr(ATTR_NIX_LOG_ACTIVITY_TYPE, Convert<u16, ActivityType>);
    attr(ATTR_NIX_LOG_RESULT_TYPE, Convert<u16, ResultType>);
    attr(ATTR_NIX_STORE_PATH, Parse<FullStorePath>);
    attr(ATTR_NIX_STORE_URI, Parse<StoreUri>);
    attr(ATTR_PROGRESS_DONE, u64);
    attr(ATTR_PROGRESS_EXPECTED, u64);
    attr(ATTR_PROGRESS_RUNNING, u64);
    attr(ATTR_PROGRESS_FAILED, u64);
    attr(ATTR_REMOTE, bool);
    attr(ATTR_REQUEST_URI, Parse<Uri>);
}

macro_rules! attr_type {
    ($name:ident) => {
        Extract<$crate::extract::ValueTypes::$name>
    };
}

macro_rules! attr_visitor {
    (
        pub struct $name:ident {
            $(
                $attr_vis:vis $attr_name:ident : $attr_const:ident,
            )+
        }
    ) => {
        pub struct $name {
            $($attr_vis $attr_name: attr_type!($attr_const),)+
        }
        impl Default for $name {
            fn default() -> Self {
                Self {
                    $(
                        $attr_name: Extract::new(),
                    )+
                }
            }
        }
        #[forbid(clippy::missing_trait_methods)]
        impl korio::metadata::Visit for $name {
            fn record_bool(&mut self, key: &korio::metadata::Key, value: bool) {
                tracing::trace!(%key, value, "record_bool");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_bool(key, value),)+
                    _ => {}
                }
            }

            fn record_i8(&mut self, key: &korio::metadata::Key, value: i8) {
                tracing::trace!(%key, value, "record_i8");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_i8(key, value),)+
                    _ => {}
                }
            }

            fn record_i16(&mut self, key: &korio::metadata::Key, value: i16) {
                tracing::trace!(%key, value, "record_i16");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_i16(key, value),)+
                    _ => {}
                }
            }

            fn record_i32(&mut self, key: &korio::metadata::Key, value: i32) {
                tracing::trace!(%key, value, "record_i32");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_i32(key, value),)+
                    _ => {}
                }
            }

            fn record_i64(&mut self, key: &korio::metadata::Key, value: i64) {
                tracing::trace!(%key, value, "record_i64");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_i64(key, value),)+
                    _ => {}
                }
            }

            fn record_i128(&mut self, key: &korio::metadata::Key, value: i128) {
                tracing::trace!(%key, value, "record_i128");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_i128(key, value),)+
                    _ => {}
                }
            }

            fn record_u8(&mut self, key: &korio::metadata::Key, value: u8) {
                tracing::trace!(%key, value, "record_u8");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_u8(key, value),)+
                    _ => {}
                }
            }

            fn record_u16(&mut self, key: &korio::metadata::Key, value: u16) {
                tracing::trace!(%key, value, "record_u16");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_u16(key, value),)+
                    _ => {}
                }
            }

            fn record_u32(&mut self, key: &korio::metadata::Key, value: u32) {
                tracing::trace!(%key, value, "record_u32");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_u32(key, value),)+
                    _ => {}
                }
            }

            fn record_u64(&mut self, key: &korio::metadata::Key, value: u64) {
                tracing::trace!(%key, value, "record_u64");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_u64(key, value),)+
                    _ => {}
                }
            }

            fn record_u128(&mut self, key: &korio::metadata::Key, value: u128) {
                tracing::trace!(%key, value, "record_u128");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_u128(key, value),)+
                    _ => {}
                }
            }

            fn record_f32(&mut self, key: &korio::metadata::Key, value: f32) {
                tracing::trace!(%key, value, "record_f32");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_f32(key, value),)+
                    _ => {}
                }
            }

            fn record_f64(&mut self, key: &korio::metadata::Key, value: f64) {
                tracing::trace!(%key, value, "record_f64");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_f64(key, value),)+
                    _ => {}
                }
            }

            fn record_str(&mut self, key: &korio::metadata::Key, value: &str) {
                tracing::trace!(%key, value, "record_str");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_str(key, value),)+
                    _ => {}
                }
            }

            fn record_byte_slice(&mut self, key: &korio::metadata::Key, value: &[u8]) {
                tracing::trace!(%key, value, "record_byte_slice");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_byte_slice(key, value),)+
                    _ => {}
                }
            }

            fn record_error(&mut self, key: &korio::metadata::Key, value: &(dyn std::error::Error + 'static)) {
                tracing::trace!(%key, value, "record_error");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_error(key, value),)+
                    _ => {}
                }
            }

            fn record_debug(&mut self, key: &korio::metadata::Key, value: &dyn std::fmt::Debug) {
                tracing::trace!(%key, ?value, "record_debug");
                match key.as_str() {
                    $($crate::attrs::names::$attr_const => self.$attr_name.record_debug(key, value),)+
                    _ => {}
                }
            }
        }
    };
}

attr_visitor! {
    pub struct ProgressAttrs {
        // Progress
        progress_done: ATTR_PROGRESS_DONE,
        progress_expected: ATTR_PROGRESS_EXPECTED,
        progress_running: ATTR_PROGRESS_RUNNING,
        progress_failed: ATTR_PROGRESS_FAILED,
    }
}

impl ProgressAttrs {
    pub fn take(&mut self) -> Option<Progress> {
        let done = self.progress_done.take();
        let expected = self.progress_expected.take();
        let running = self.progress_running.take();
        let failed = self.progress_failed.take();
        (done.is_some() || expected.is_some() || running.is_some() || failed.is_some()).then_some(
            Progress {
                done,
                expected,
                running,
                failed,
            },
        )
    }
}

attr_visitor! {
    pub struct ResultAttrs {
        pub log_activity_id: ATTR_NIX_LOG_ACTIVITY_ID,
        pub log_result_type: ATTR_NIX_LOG_RESULT_TYPE,
        pub log_level: ATTR_NIX_LOG_LEVEL,
        pub body_raw: ATTR_BODY_RAW,

        // FileLinked
        pub file_size: ATTR_FILE_SIZE,
        pub file_blocks: ATTR_FILE_BLOCKS,

        // UntrustedPath & CorruptedPath
        pub store_path: ATTR_NIX_STORE_PATH,

        // Progress
        pub progress_done: ATTR_PROGRESS_DONE,
        pub progress_expected: ATTR_PROGRESS_EXPECTED,
        pub progress_running: ATTR_PROGRESS_RUNNING,
        pub progress_failed: ATTR_PROGRESS_FAILED,

        // SetExpected
        pub log_activity_type: ATTR_NIX_LOG_ACTIVITY_TYPE,
    //    progress_expected: Extract<u64>,
    }
}

attr_visitor! {
    pub struct ActivityAttrs {
        pub message: ATTR_MESSAGE,
        pub body_raw: ATTR_BODY_RAW,
        pub remote: ATTR_REMOTE,
        pub log_level: ATTR_NIX_LOG_LEVEL,
        pub log_activity_id: ATTR_NIX_LOG_ACTIVITY_ID,
        pub log_parent_activity_id: ATTR_NIX_LOG_PARENT_ACTIVITY_ID,
        pub log_activity_type: ATTR_NIX_LOG_ACTIVITY_TYPE,

        // CopyPath
        pub store_path: ATTR_NIX_STORE_PATH,
        pub copy_source_uri: ATTR_NIX_COPY_SOURCE_URI,
        pub copy_dest_uri: ATTR_NIX_COPY_DEST_URI,

        // FileTransfer
        pub request_uri: ATTR_REQUEST_URI,

        // Build
        pub build_drv: ATTR_NIX_BUILD_DRV,
        pub build_machine: ATTR_NIX_BUILD_MACHINE,
        pub build_rounds_current: ATTR_NIX_BUILD_ROUNDS_CURRENT,
        pub build_rounds_total: ATTR_NIX_BUILD_ROUNDS_TOTAL,

        // Substitute & QueryPathInfo
        //pub store_path: ATTR_NIX_STORE_PATH,
        pub store_uri: ATTR_NIX_STORE_URI,

        // PostBuildHook
        //pub build_drv: ATTR_NIX_BUILD_DRV,

        // BuildWaitingCAResolved
        //pub build_drv: ATTR_NIX_BUILD_DRV,
        pub build_resolved: ATTR_NIX_BUILD_RESOLVED,
    }
}

#[derive(Default)]
pub struct FieldsVisitor {
    fields: Vec<Option<Field>>,
}
impl FieldsVisitor {
    pub fn build(self) -> Option<Vec<Field>> {
        let fields: Result<Vec<Field>, String> = self
            .fields
            .into_iter()
            .enumerate()
            .map(|(index, f)| {
                f.ok_or_else(|| format!("missing attribute {ATTR_PREFIX_NIX_LOG_FIELDS}{index}"))
            })
            .collect();
        match fields {
            Ok(value) => Some(value),
            Err(message) => {
                error!(name: "SpanCapture.on_start", message = message);
                None
            }
        }
    }

    fn set_field(&mut self, index: usize, field_value: Field) {
        if index >= self.fields.len() {
            self.fields.resize(index + 1, None);
        }
        self.fields[index] = Some(field_value);
    }
}
fn parse_field(field: &Key) -> Option<usize> {
    if let Some(num_s) = field.as_str().strip_prefix(ATTR_PREFIX_NIX_LOG_FIELDS) {
        let Ok(index) = num_s.parse::<usize>() else {
            error!(name: "ATTR_PREFIX_NIX_LOG_FIELDS",
                %field,
                "invalid attribute name: Not a field name");
            return None;
        };
        Some(index)
    } else {
        None
    }
}
impl Visit for FieldsVisitor {
    fn record_debug(&mut self, _key: &Key, _value: &dyn std::fmt::Debug) {}

    fn record_u64(&mut self, key: &Key, value: u64) {
        if let Some(index) = parse_field(key) {
            self.set_field(index, Field::Int(value));
        }
    }

    fn record_str(&mut self, key: &Key, value: &str) {
        if let Some(index) = parse_field(key) {
            self.set_field(
                index,
                Field::String(ByteString::copy_from_slice(value.as_bytes())),
            );
        }
    }

    fn record_byte_slice(&mut self, key: &Key, value: &[u8]) {
        if let Some(index) = parse_field(key) {
            self.set_field(index, Field::String(ByteString::copy_from_slice(value)));
        }
    }
}

attr_visitor! {
    pub struct MessageVisitor {
        pub body_raw: ATTR_BODY_RAW,
        pub message: ATTR_MESSAGE,
        pub remote: ATTR_REMOTE,
        pub log_level: ATTR_NIX_LOG_LEVEL,
    }
}

impl MessageVisitor {
    pub fn take(&mut self) -> Option<Message> {
        let body = self
            .body_raw
            .take()
            .or_else(|| self.message.take().map(|m| m.into_bytes()))?;
        let level = self.log_level.take().unwrap_or(Verbosity::Error);
        Some(Message {
            level,
            text: body.into(),
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Progress {
    done: Option<u64>,
    expected: Option<u64>,
    running: Option<u64>,
    failed: Option<u64>,
}

impl Progress {
    pub fn result(&self) -> ParsedResultType {
        ParsedResultType::Progress {
            done: self.done.unwrap_or_default(),
            expected: self.expected.unwrap_or_default(),
            running: self.running.unwrap_or_default(),
            failed: self.failed.unwrap_or_default(),
        }
    }
}

impl Add for Progress {
    type Output = Progress;

    fn add(self, rhs: Self) -> Self::Output {
        Progress {
            done: self.done.or(rhs.done),
            expected: self.expected.or(rhs.expected),
            running: self.running.or(rhs.running),
            failed: self.failed.or(rhs.failed),
        }
    }
}

impl Add<Option<Progress>> for Progress {
    type Output = Progress;

    fn add(self, rhs: Option<Progress>) -> Self::Output {
        rhs.map(|rhs| self + rhs).unwrap_or(self)
    }
}
