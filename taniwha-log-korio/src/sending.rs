use std::time::SystemTime;
use std::{collections::HashMap, pin::pin};

use futures_util::{Stream, StreamExt as _};
use korio::event::{NewEventData, NewEventDataEmit};
use korio::format_key;
use korio::metadata::{AttributeSet, Metadata, Severity, Visit, display};
use korio::span::{
    Id, NewSpanData, NewSpanDataCreate as _, SpanRecordData, SpanRecordDownstreamData,
    SpanRecordDownstreamDataRecord as _,
};
use nixrs::log::{
    ActivityId, LogMessage, Message, ParsedActivity, ParsedActivityResult, ParsedActivityType,
    ParsedLogMessage, ParsedResultType,
};
use tracing::warn;

use crate::attrs::{
    ATTR_BODY_RAW, ATTR_FILE_BLOCKS, ATTR_FILE_SIZE, ATTR_MESSAGE, ATTR_NIX_BUILD_DRV,
    ATTR_NIX_BUILD_MACHINE, ATTR_NIX_BUILD_RESOLVED, ATTR_NIX_BUILD_ROUNDS_CURRENT,
    ATTR_NIX_BUILD_ROUNDS_TOTAL, ATTR_NIX_COPY_DEST_URI, ATTR_NIX_COPY_SOURCE_URI,
    ATTR_NIX_LOG_ACTIVITY_ID, ATTR_NIX_LOG_ACTIVITY_TYPE, ATTR_NIX_LOG_LEVEL,
    ATTR_NIX_LOG_PARENT_ACTIVITY_ID, ATTR_NIX_LOG_RESULT_TYPE, ATTR_NIX_STORE_PATH,
    ATTR_NIX_STORE_URI, ATTR_PREFIX_NIX_LOG_FIELDS, ATTR_PROGRESS_DONE, ATTR_PROGRESS_EXPECTED,
    ATTR_PROGRESS_FAILED, ATTR_PROGRESS_RUNNING, ATTR_REMOTE, ATTR_REQUEST_URI,
    NIX_LOG_ACTIVITY_BUILD, NIX_LOG_ACTIVITY_BUILD_WAITING, NIX_LOG_ACTIVITY_BUILDS,
    NIX_LOG_ACTIVITY_COPY_PATH, NIX_LOG_ACTIVITY_COPY_PATHS, NIX_LOG_ACTIVITY_FETCH_TREE,
    NIX_LOG_ACTIVITY_FILE_TRANSFER, NIX_LOG_ACTIVITY_OPTIMISE_STORE,
    NIX_LOG_ACTIVITY_POST_BUILD_HOOK, NIX_LOG_ACTIVITY_QUERY_PATH_INFO, NIX_LOG_ACTIVITY_REALISE,
    NIX_LOG_ACTIVITY_SUBSTITUTE, NIX_LOG_ACTIVITY_TARGET, NIX_LOG_ACTIVITY_UNKNOWN,
    NIX_LOG_ACTIVITY_UNPARSABLE, NIX_LOG_ACTIVITY_VERIFY_PATHS, NIX_LOG_MESSAGE,
    NIX_LOG_RESULT_BUILD_LOG_LINE, NIX_LOG_RESULT_CORRUPTED_PATH, NIX_LOG_RESULT_FETCH_STATUS,
    NIX_LOG_RESULT_FILE_LINKED, NIX_LOG_RESULT_POST_BUILD_LOG_LINE, NIX_LOG_RESULT_SET_EXPECTED,
    NIX_LOG_RESULT_SET_PHASE, NIX_LOG_RESULT_TARGET, NIX_LOG_RESULT_UNPARSABLE,
    NIX_LOG_RESULT_UNTRUSTED_PATH, NIX_LOG_TARGET,
};
use crate::level::verbosity2severity;

struct Fields<'f>(&'f [nixrs::log::Field]);

impl AttributeSet for Fields<'_> {
    fn record(&self, visitor: &mut dyn Visit) {
        for (index, field) in self.0.iter().enumerate() {
            let field_key = format_key!("{ATTR_PREFIX_NIX_LOG_FIELDS}{index}");
            match field {
                nixrs::log::Field::Int(value) => visitor.record_u64(&field_key, *value),
                nixrs::log::Field::String(value) => {
                    if let Ok(str_value) = std::str::from_utf8(value) {
                        visitor.record_str(&field_key, str_value)
                    } else {
                        visitor.record_byte_slice(&field_key, value)
                    }
                }
            }
        }
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

struct Progress(u64, u64, u64, u64);

impl AttributeSet for Progress {
    fn record(&self, visitor: &mut dyn Visit) {
        visitor.record_u64(ATTR_PROGRESS_DONE, self.0);
        visitor.record_u64(ATTR_PROGRESS_EXPECTED, self.1);
        visitor.record_u64(ATTR_PROGRESS_RUNNING, self.2);
        visitor.record_u64(ATTR_PROGRESS_FAILED, self.3);
    }

    fn len(&self) -> usize {
        4
    }
}

struct WrapMessage {
    timestamp: std::time::SystemTime,
    message: Message,
}

impl Metadata for WrapMessage {
    fn name(&self) -> &str {
        NIX_LOG_MESSAGE
    }

    fn target(&self) -> &str {
        NIX_LOG_TARGET
    }

    fn severity_text(&self) -> &str {
        self.message.level.as_str()
    }

    fn severity_number(&self) -> Severity {
        verbosity2severity(self.message.level)
    }
}

impl NewEventData for WrapMessage {
    fn timestamp(&self) -> std::time::SystemTime {
        self.timestamp
    }

    fn attributes(&self) -> &dyn AttributeSet {
        self
    }
}

impl AttributeSet for WrapMessage {
    fn len(&self) -> usize {
        4
    }

    fn record(&self, visitor: &mut dyn Visit) {
        let text = String::from_utf8_lossy(&self.message.text);
        visitor.record_str(ATTR_MESSAGE, &text);
        visitor.record_byte_slice(ATTR_BODY_RAW, &self.message.text);
        visitor.record_bool(ATTR_REMOTE, true);
        visitor.record_u16(ATTR_NIX_LOG_LEVEL, self.message.level.as_u16());
    }
}

struct WrapParsedActivity {
    parent: Option<Id>,
    activity: ParsedActivity,
}

impl Metadata for WrapParsedActivity {
    fn target(&self) -> &str {
        NIX_LOG_ACTIVITY_TARGET
    }

    fn name(&self) -> &str {
        match &self.activity.activity_type {
            ParsedActivityType::Unknown => NIX_LOG_ACTIVITY_UNKNOWN,
            ParsedActivityType::CopyPath { .. } => NIX_LOG_ACTIVITY_COPY_PATH,
            ParsedActivityType::FileTransfer { .. } => NIX_LOG_ACTIVITY_FILE_TRANSFER,
            ParsedActivityType::Realise => NIX_LOG_ACTIVITY_REALISE,
            ParsedActivityType::CopyPaths => NIX_LOG_ACTIVITY_COPY_PATHS,
            ParsedActivityType::Builds => NIX_LOG_ACTIVITY_BUILDS,
            ParsedActivityType::Build { .. } => NIX_LOG_ACTIVITY_BUILD,
            ParsedActivityType::OptimiseStore => NIX_LOG_ACTIVITY_OPTIMISE_STORE,
            ParsedActivityType::VerifyPaths => NIX_LOG_ACTIVITY_VERIFY_PATHS,
            ParsedActivityType::Substitute { .. } => NIX_LOG_ACTIVITY_SUBSTITUTE,
            ParsedActivityType::QueryPathInfo { .. } => NIX_LOG_ACTIVITY_QUERY_PATH_INFO,
            ParsedActivityType::PostBuildHook { .. } => NIX_LOG_ACTIVITY_POST_BUILD_HOOK,
            ParsedActivityType::BuildWaiting => NIX_LOG_ACTIVITY_BUILD_WAITING,
            ParsedActivityType::BuildWaitingCAResolved { .. } => NIX_LOG_ACTIVITY_BUILD_WAITING,
            ParsedActivityType::FetchTree => NIX_LOG_ACTIVITY_FETCH_TREE,
            ParsedActivityType::Unparsable { .. } => NIX_LOG_ACTIVITY_UNPARSABLE,
        }
    }

    fn severity_text(&self) -> &str {
        self.activity.level.as_str()
    }

    fn severity_number(&self) -> Severity {
        verbosity2severity(self.activity.level)
    }
}

impl NewSpanData for WrapParsedActivity {
    fn parent(&self) -> Option<Id> {
        self.parent.clone()
    }

    fn attributes(&self) -> &dyn AttributeSet {
        self
    }
}

impl AttributeSet for WrapParsedActivity {
    fn len(&self) -> usize {
        const ADD_COMMON: usize = 7;
        match &self.activity.activity_type {
            ParsedActivityType::Unknown => ADD_COMMON,
            ParsedActivityType::CopyPath { .. } => ADD_COMMON + 3,
            ParsedActivityType::FileTransfer { .. } => ADD_COMMON + 1,
            ParsedActivityType::Realise => ADD_COMMON,
            ParsedActivityType::CopyPaths => ADD_COMMON,
            ParsedActivityType::Builds => ADD_COMMON,
            ParsedActivityType::Build { remote_machine, .. } => {
                ADD_COMMON + 3 + (if remote_machine.is_some() { 1 } else { 0 })
            }
            ParsedActivityType::OptimiseStore => ADD_COMMON,
            ParsedActivityType::VerifyPaths => ADD_COMMON,
            ParsedActivityType::Substitute { .. } => ADD_COMMON + 2,
            ParsedActivityType::QueryPathInfo { .. } => ADD_COMMON + 2,
            ParsedActivityType::PostBuildHook { .. } => ADD_COMMON + 1,
            ParsedActivityType::BuildWaiting => ADD_COMMON,
            ParsedActivityType::BuildWaitingCAResolved { .. } => ADD_COMMON + 2,
            ParsedActivityType::FetchTree => ADD_COMMON,
            ParsedActivityType::Unparsable { fields, .. } => ADD_COMMON + fields.len(),
        }
    }

    fn record(&self, visitor: &mut dyn Visit) {
        {
            let text = String::from_utf8_lossy(&self.activity.text);
            eprintln!(
                "sending start activity {:?} {text}",
                self.activity.activity_type
            );
            visitor.record_str(ATTR_MESSAGE, text.as_ref());
            visitor.record_byte_slice(ATTR_BODY_RAW, &self.activity.text[..]);
            visitor.record_bool(ATTR_REMOTE, true);
            visitor.record_u16(ATTR_NIX_LOG_LEVEL, self.activity.level.as_u16());
            visitor.record_u64(ATTR_NIX_LOG_ACTIVITY_ID, self.activity.id.as_u64());
            visitor.record_u64(
                ATTR_NIX_LOG_PARENT_ACTIVITY_ID,
                self.activity.parent.map(|p| p.as_u64()).unwrap_or_default(),
            );
            visitor.record_u16(
                ATTR_NIX_LOG_ACTIVITY_TYPE,
                self.activity.activity_type.as_activity_type().as_u16(),
            );
        }
        match &self.activity.activity_type {
            ParsedActivityType::Unknown => {}
            ParsedActivityType::CopyPath {
                store_path,
                source_uri,
                dest_uri,
            } => {
                visitor.record_debug(ATTR_NIX_STORE_PATH, &display(store_path));
                visitor.record_debug(ATTR_NIX_COPY_SOURCE_URI, &display(source_uri));
                visitor.record_debug(ATTR_NIX_COPY_DEST_URI, &display(dest_uri));
            }
            ParsedActivityType::FileTransfer { request_uri } => {
                visitor.record_debug(ATTR_REQUEST_URI, &display(request_uri));
            }
            ParsedActivityType::Realise => {}
            ParsedActivityType::CopyPaths => {}
            ParsedActivityType::Builds => {}
            ParsedActivityType::Build {
                drv_path,
                remote_machine,
                current_round,
                total_rounds,
            } => {
                visitor.record_debug(ATTR_NIX_BUILD_DRV, &display(drv_path));
                if let Some(remote_machine) = remote_machine.as_ref() {
                    visitor.record_str(ATTR_NIX_BUILD_MACHINE, remote_machine);
                }
                visitor.record_u64(ATTR_NIX_BUILD_ROUNDS_CURRENT, *current_round);
                visitor.record_u64(ATTR_NIX_BUILD_ROUNDS_TOTAL, *total_rounds);
            }
            ParsedActivityType::OptimiseStore => {}
            ParsedActivityType::VerifyPaths => {}
            ParsedActivityType::Substitute {
                store_path,
                store_uri,
            } => {
                visitor.record_debug(ATTR_NIX_STORE_PATH, &display(store_path));
                visitor.record_debug(ATTR_NIX_STORE_URI, &display(store_uri));
            }
            ParsedActivityType::QueryPathInfo {
                store_path,
                store_uri,
            } => {
                visitor.record_debug(ATTR_NIX_STORE_PATH, &display(store_path));
                visitor.record_debug(ATTR_NIX_STORE_URI, &display(store_uri));
            }
            ParsedActivityType::PostBuildHook { drv_path } => {
                visitor.record_debug(ATTR_NIX_BUILD_DRV, &display(drv_path));
            }
            ParsedActivityType::BuildWaiting => {}
            ParsedActivityType::BuildWaitingCAResolved {
                drv_path,
                path_resolved,
            } => {
                visitor.record_debug(ATTR_NIX_BUILD_DRV, &display(drv_path));
                visitor.record_debug(ATTR_NIX_BUILD_RESOLVED, &display(path_resolved));
            }
            ParsedActivityType::FetchTree => {}
            ParsedActivityType::Unparsable { fields, .. } => {
                Fields(fields).record(visitor);
            }
        }
    }
}

struct WrapParsedActivityResult {
    span: Id,
    timestamp: std::time::SystemTime,
    result: ParsedActivityResult,
}

impl Metadata for WrapParsedActivityResult {
    fn name(&self) -> &str {
        match &self.result.result_type {
            ParsedResultType::FileLinked { .. } => NIX_LOG_RESULT_FILE_LINKED,
            ParsedResultType::BuildLogLine(_) => NIX_LOG_RESULT_BUILD_LOG_LINE,
            ParsedResultType::UntrustedPath(_) => NIX_LOG_RESULT_UNTRUSTED_PATH,
            ParsedResultType::CorruptedPath(_) => NIX_LOG_RESULT_CORRUPTED_PATH,
            ParsedResultType::SetPhase(_) => NIX_LOG_RESULT_SET_PHASE,
            ParsedResultType::SetExpected { .. } => NIX_LOG_RESULT_SET_EXPECTED,
            ParsedResultType::PostBuildLogLine(_) => NIX_LOG_RESULT_POST_BUILD_LOG_LINE,
            ParsedResultType::FetchStatus(_) => NIX_LOG_RESULT_FETCH_STATUS,
            ParsedResultType::Progress { .. } | ParsedResultType::Unparsable { .. } => {
                NIX_LOG_RESULT_UNPARSABLE
            }
        }
    }

    fn target(&self) -> &str {
        NIX_LOG_RESULT_TARGET
    }

    fn severity_number(&self) -> Severity {
        Severity::Info
    }
}

impl NewEventData for WrapParsedActivityResult {
    fn timestamp(&self) -> std::time::SystemTime {
        self.timestamp
    }

    fn span(&self) -> Option<Id> {
        Some(self.span.clone())
    }

    fn attributes(&self) -> &dyn AttributeSet {
        self
    }
}

impl SpanRecordData for WrapParsedActivityResult {
    fn observed_timestamp(&self) -> SystemTime {
        SystemTime::now()
    }

    fn attributes(&self) -> &dyn AttributeSet {
        self
    }
}

impl SpanRecordDownstreamData for WrapParsedActivityResult {
    fn id(&self) -> &Id {
        &self.span
    }
}

impl AttributeSet for WrapParsedActivityResult {
    fn len(&self) -> usize {
        const ADD_COMMON: usize = 3;
        const TEXT_EVENT: usize = ADD_COMMON + 2;
        match &self.result.result_type {
            ParsedResultType::FileLinked {
                blocks: Some(_), ..
            } => ADD_COMMON + 2,
            ParsedResultType::FileLinked { .. } => ADD_COMMON + 1,
            ParsedResultType::BuildLogLine(_) => TEXT_EVENT,
            ParsedResultType::UntrustedPath(_) => ADD_COMMON + 1,
            ParsedResultType::CorruptedPath(_) => ADD_COMMON + 1,
            ParsedResultType::SetPhase(_) => TEXT_EVENT,
            ParsedResultType::Progress { .. } => 4,
            ParsedResultType::SetExpected { .. } => ADD_COMMON + 4,
            ParsedResultType::PostBuildLogLine(_) => TEXT_EVENT,
            ParsedResultType::FetchStatus(_) => TEXT_EVENT,
            ParsedResultType::Unparsable { fields, .. } => ADD_COMMON + fields.len(),
        }
    }

    fn record(&self, visitor: &mut dyn Visit) {
        let add_common = |visitor: &mut dyn Visit| {
            visitor.record_bool(ATTR_REMOTE, true);
            visitor.record_u64(ATTR_NIX_LOG_ACTIVITY_ID, self.result.id.as_u64());
            visitor.record_u16(
                ATTR_NIX_LOG_RESULT_TYPE,
                self.result.result_type.as_result_type().as_u16(),
            );
        };
        let text_event = |visitor: &mut dyn Visit, bytes| {
            add_common(visitor);
            let text = String::from_utf8_lossy(bytes);
            visitor.record_str(ATTR_MESSAGE, &text);
            visitor.record_byte_slice(ATTR_BODY_RAW, bytes);
        };
        match &self.result.result_type {
            ParsedResultType::FileLinked { size, blocks } => {
                add_common(visitor);
                visitor.record_u64(ATTR_FILE_SIZE, *size);
                if let Some(blocks) = *blocks {
                    visitor.record_u64(ATTR_FILE_BLOCKS, blocks);
                }
            }
            ParsedResultType::BuildLogLine(bytes) => {
                text_event(visitor, bytes);
            }
            ParsedResultType::UntrustedPath(store_path) => {
                add_common(visitor);
                visitor.record_debug(ATTR_NIX_STORE_PATH, &display(store_path));
            }
            ParsedResultType::CorruptedPath(store_path) => {
                add_common(visitor);
                visitor.record_debug(ATTR_NIX_STORE_PATH, &display(store_path));
            }
            ParsedResultType::SetPhase(bytes) => {
                text_event(visitor, bytes);
            }
            ParsedResultType::Progress {
                done,
                expected,
                running,
                failed,
            } => {
                eprintln!("recording progress {done} {expected} {running} {failed}");
                Progress(*done, *expected, *running, *failed).record(visitor);
            }
            ParsedResultType::SetExpected {
                activity_type,
                expected,
            } => {
                add_common(visitor);
                visitor.record_u16(ATTR_NIX_LOG_ACTIVITY_TYPE, activity_type.as_u16());
                visitor.record_u64(ATTR_PROGRESS_EXPECTED, *expected);
            }
            ParsedResultType::PostBuildLogLine(bytes) => {
                text_event(visitor, bytes);
            }
            ParsedResultType::FetchStatus(bytes) => {
                text_event(visitor, bytes);
            }
            ParsedResultType::Unparsable { fields, .. } => {
                add_common(visitor);
                Fields(fields).record(visitor);
            }
        }
    }
}

#[derive(Default)]
pub struct LogProcessor {
    id_map: HashMap<ActivityId, korio::Span>,
}

impl LogProcessor {
    pub fn process_log_message(&mut self, msg: LogMessage) {
        self.process_parsed_log_message(msg.into())
    }

    pub fn process_parsed_log_message(&mut self, msg: ParsedLogMessage) {
        match msg {
            ParsedLogMessage::Message(message) => {
                let text = String::from_utf8_lossy(&message.text);
                eprintln!("sending message {:?} {text}", message.level);
                WrapMessage {
                    timestamp: SystemTime::now(),
                    message,
                }
                .emit();
            }
            ParsedLogMessage::StartActivity(activity) => {
                let opt_parent: Option<ActivityId> = activity.parent.as_ref().cloned();
                let parent = opt_parent
                    .as_ref()
                    .and_then(|parent| self.id_map.get(parent).and_then(korio::Span::id));
                let activity_id = activity.id;
                let span = WrapParsedActivity { parent, activity }.create_started();
                self.id_map.insert(activity_id, span);
            }
            ParsedLogMessage::StopActivity(activity) => {
                if let Some(span) = self.id_map.remove(&activity.id) {
                    span.end();
                } else {
                    warn!(%activity.id, "Stop for unknown activity");
                }
            }
            ParsedLogMessage::Result(result) => {
                if let Some(span) = self.id_map.get(&result.id).and_then(korio::Span::id) {
                    let wrap = WrapParsedActivityResult {
                        span,
                        timestamp: SystemTime::now(),
                        result,
                    };
                    if matches!(wrap.result.result_type, ParsedResultType::Progress { .. }) {
                        wrap.record_all();
                    } else {
                        wrap.emit();
                    }
                } else {
                    warn!("Result for unknown activity {}", result.id);
                }
            }
        }
    }

    pub async fn process_logs<R, L>(&mut self, logs: L) -> R
    where
        L: Stream<Item = LogMessage> + Future<Output = R>,
    {
        let mut logs = pin!(logs);
        while let Some(msg) = logs.next().await {
            self.process_log_message(msg);
        }
        logs.await
    }

    pub fn end_logs(&mut self) {
        for _ in self.id_map.drain() {}
    }
}
