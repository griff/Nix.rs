use std::any::TypeId;
use std::time::SystemTime;

use korio::event::NewEventData;
use korio::metadata::{AttributeSet, Severity, Value};
use korio::span::{Id, NewSpanData, SpanRecordData};
use korio_capture::extract::Extract;
use korio_capture::{CaptureObserver, Exporter};
use korio_subscriber::layer::{Context, Observer};
use nixrs::log::{
    Activity, ActivityId, LogMessage, Message, ParsedActivity, ParsedActivityResult,
    ParsedActivityType, ParsedLogMessage, ParsedResultType, StopActivity, Verbosity,
};
use tracing::{error, trace};

use crate::attrs::{
    ATTR_BODY, ATTR_NIX_BUILD_DRV, ATTR_NIX_COPY_DEST_URI, ATTR_NIX_COPY_SOURCE_URI,
    ATTR_NIX_LOG_ACTIVITY_TYPE, ATTR_NIX_LOG_RESULT_TYPE, ATTR_NIX_STORE_PATH, ATTR_NIX_STORE_URI,
    ATTR_REQUEST_URI, NIX_LOG_ACTIVITY_BUILD, NIX_LOG_ACTIVITY_BUILD_WAITING,
    NIX_LOG_ACTIVITY_BUILDS, NIX_LOG_ACTIVITY_COPY_PATH, NIX_LOG_ACTIVITY_COPY_PATHS,
    NIX_LOG_ACTIVITY_FETCH_TREE, NIX_LOG_ACTIVITY_FILE_TRANSFER, NIX_LOG_ACTIVITY_OPTIMISE_STORE,
    NIX_LOG_ACTIVITY_POST_BUILD_HOOK, NIX_LOG_ACTIVITY_QUERY_PATH_INFO, NIX_LOG_ACTIVITY_REALISE,
    NIX_LOG_ACTIVITY_SUBSTITUTE, NIX_LOG_ACTIVITY_TARGET, NIX_LOG_ACTIVITY_UNKNOWN,
    NIX_LOG_ACTIVITY_UNPARSABLE, NIX_LOG_ACTIVITY_VERIFY_PATHS, NIX_LOG_MESSAGE,
    NIX_LOG_RESULT_BUILD_LOG_LINE, NIX_LOG_RESULT_CORRUPTED_PATH, NIX_LOG_RESULT_FETCH_STATUS,
    NIX_LOG_RESULT_FILE_LINKED, NIX_LOG_RESULT_POST_BUILD_LOG_LINE, NIX_LOG_RESULT_SET_EXPECTED,
    NIX_LOG_RESULT_SET_PHASE, NIX_LOG_RESULT_TARGET, NIX_LOG_RESULT_UNPARSABLE,
    NIX_LOG_RESULT_UNTRUSTED_PATH,
};
use crate::extract::{
    ActivityAttrs, FieldsVisitor, MessageVisitor, Progress, ProgressAttrs, ResultAttrs,
};
use crate::level::severity2verbosity;

#[derive(Debug)]
pub struct LogMessageCapture<E> {
    exporter: E,
}

impl<E: Exporter<LogMessage>> LogMessageCapture<E> {
    pub fn with_exporter(exporter: E) -> Self {
        Self { exporter }
    }

    fn export_event(
        &self,
        name: &str,
        target: &str,
        attributes: &dyn AttributeSet,
        event_body: Option<&dyn Value>,
    ) {
        eprintln!("Event {}:{}", target, name);
        if target == NIX_LOG_RESULT_TARGET {
            let mut visitor = ResultAttrs::default();
            attributes.record(&mut visitor);
            let body = visitor.body_raw.take().or_else(|| {
                event_body.and_then(|body| {
                    let mut e: Extract<Vec<u8>> = Extract::new();
                    body.record(ATTR_BODY, &mut e);
                    e.take()
                })
            });
            if name == NIX_LOG_MESSAGE {
                if let Some(body) = body {
                    let level = visitor.log_level.take().unwrap_or(Verbosity::Error);
                    let msg = LogMessage::Message(Message {
                        level,
                        text: body.into(),
                    });
                    self.exporter.export(msg);
                }
                return;
            }

            let Some(id) = visitor.log_activity_id.take() else {
                return;
            };
            match name {
                NIX_LOG_RESULT_SET_PHASE => {
                    if let Some(body) = body {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::SetPhase(body.into()),
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_FILE_LINKED => {
                    if let Some(size) = visitor.file_size.take() {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::FileLinked {
                                size,
                                blocks: visitor.file_blocks.take(),
                            },
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_SET_EXPECTED => {
                    if let Some(activity_type) = visitor.log_activity_type.take()
                        && let Some(expected) = visitor.progress_expected.take()
                    {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::SetExpected {
                                activity_type,
                                expected,
                            },
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_FETCH_STATUS => {
                    if let Some(body) = body {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::FetchStatus(body.into()),
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_BUILD_LOG_LINE => {
                    if let Some(body) = body {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::BuildLogLine(body.into()),
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_UNTRUSTED_PATH => {
                    if let Some(store_path) = visitor.store_path.take() {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::UntrustedPath(store_path),
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_CORRUPTED_PATH => {
                    if let Some(store_path) = visitor.store_path.take() {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::CorruptedPath(store_path),
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_POST_BUILD_LOG_LINE => {
                    if let Some(body) = body {
                        let msg = ParsedLogMessage::Result(ParsedActivityResult {
                            id,
                            result_type: ParsedResultType::PostBuildLogLine(body.into()),
                        });
                        self.exporter.export(msg.into());
                    }
                }
                NIX_LOG_RESULT_UNPARSABLE => {
                    let Some(result_type) = visitor.log_result_type.take() else {
                        error!("missing attribute {ATTR_NIX_LOG_RESULT_TYPE}");
                        return;
                    };

                    let mut fields = FieldsVisitor::default();
                    attributes.record(&mut fields);

                    let Some(fields) = fields.build() else {
                        error!("Missing fields");
                        return;
                    };
                    let msg = ParsedLogMessage::Result(ParsedActivityResult {
                        id,
                        result_type: ParsedResultType::Unparsable {
                            result_type,
                            fields,
                        },
                    });
                    self.exporter.export(msg.into());
                }
                _ => {}
            }
        } else {
            let mut visitor = MessageVisitor::default();
            attributes.record(&mut visitor);
            let Some(msg) = visitor.take() else {
                return;
            };
            let msg = LogMessage::Message(msg);
            self.exporter.export(msg);
        }
    }
}

impl<E: Exporter<LogMessage> + std::fmt::Debug + 'static> CaptureObserver for LogMessageCapture<E> {}

impl<E: Exporter<LogMessage> + std::fmt::Debug + 'static> Observer for LogMessageCapture<E> {
    fn on_new_span(&self, id: &Id, span: &dyn NewSpanData, ctx: &dyn Context) {
        trace!(span.id=%id, span.target=span.target(), span.name=span.name(), "on_new_span");
        convert_span(
            ctx,
            id,
            span.name(),
            span.target(),
            span.severity_number(),
            span.attributes(),
        );
    }

    fn on_downstream_span(&self, span: &dyn korio::span::SpanData, ctx: &dyn Context) {
        trace!(span.id=%span.id(), span.target=span.target(), span.name=span.name(), "on_downstream_span");
        convert_span(
            ctx,
            span.id(),
            span.name(),
            span.target(),
            span.severity_number(),
            span.attributes(),
        );
    }

    fn on_start(&self, id: &Id, _start_time: SystemTime, ctx: &dyn Context) {
        let mut span_ref = ctx.span(id).expect("Subscriber is missing provided span");
        trace!(span.id=%id, "on_start");
        if let Some(activity) = span_ref.extensions_mut().remove::<Activity>() {
            trace!(?activity.id, "sending activity");
            let msg = LogMessage::StartActivity(activity);
            self.exporter.export(msg);
        }
        trace!(span.id=%id, "on_start lookup ParsedActivity");
        if let Some(activity) = span_ref.extensions_mut().remove::<ParsedActivity>() {
            trace!(?activity.id, "sending parsed activity");
            let msg = LogMessage::StartActivity(activity.into());
            self.exporter.export(msg);
        }
        trace!(span.id=%id, "on_start export progress");
        let ext = span_ref.extensions();
        if let Some(activity_id) = ext.get::<ActivityId>()
            && let Some(progress) = ext.get::<Progress>()
        {
            let result = ParsedActivityResult {
                id: *activity_id,
                result_type: progress.result(),
            };
            self.exporter.export(LogMessage::Result(result.into()));
        }
    }

    fn on_end(&self, id: &Id, _end_time: SystemTime, ctx: &dyn Context) {
        trace!(span.id=%id, "on_end");
        let mut span_ref = ctx.span(id).expect("Subscriber is missing provided span");
        if let Some(id) = span_ref.extensions_mut().remove::<ActivityId>() {
            trace!(activity.id=?id, "sending activity stop");
            let msg = LogMessage::StopActivity(StopActivity { id });
            self.exporter.export(msg);
        }
    }

    fn on_record(&self, id: &Id, record: &dyn SpanRecordData, ctx: &dyn Context) {
        let mut span_ref = ctx.span(id).expect("Subscriber is missing provided span");
        let Some(activity_id) = span_ref.extensions().get::<ActivityId>().copied() else {
            return;
        };

        let mut progress_attrs = ProgressAttrs::default();
        record.attributes().record(&mut progress_attrs);
        if let Some(progress) = progress_attrs.take() {
            let new_progress = span_ref
                .extensions()
                .get::<Progress>()
                .copied()
                .map(|old| progress + old)
                .unwrap_or(progress);
            span_ref.extensions_mut().replace(new_progress);
            let result = ParsedActivityResult {
                id: activity_id,
                result_type: new_progress.result(),
            };
            self.exporter.export(LogMessage::Result(result.into()));
        }
    }

    fn on_new_event(&self, event: &dyn NewEventData, _ctx: &dyn Context) {
        self.export_event(
            event.name(),
            event.target(),
            event.attributes(),
            event.body(),
        );
    }

    fn on_downstream_event(&self, event: &dyn korio::event::EventData, _ctx: &dyn Context) {
        self.export_event(
            event.name(),
            event.target(),
            event.attributes(),
            event.body(),
        );
    }

    fn on_close(&self, id: &Id, _ctx: &dyn Context) {
        trace!(span.id=%id, "on_close");
    }

    // SAFETY: this is safe because `exporter` is valid for the lifetime of `&self`.
    unsafe fn downcast_raw(&self, id: TypeId) -> Option<*const ()> {
        if id == TypeId::of::<Self>() {
            Some(self as *const _ as *const ())
        } else if id == TypeId::of::<E>() {
            Some((&self.exporter) as *const _ as *const ())
        } else {
            None
        }
    }
}

fn convert_span(
    ctx: &dyn Context,
    id: &Id,
    name: &str,
    target: &str,
    severity: Severity,
    attributes: &dyn AttributeSet,
) {
    if target == NIX_LOG_ACTIVITY_TARGET {
        let mut visitor = ActivityAttrs::default();
        attributes.record(&mut visitor);
        let mut progress_attr = ProgressAttrs::default();
        attributes.record(&mut progress_attr);
        let progress = progress_attr.take();

        let Some(text) = visitor
            .body_raw
            .take()
            .or_else(|| visitor.message.take().map(|s| s.into_bytes()))
        else {
            error!("Missing body");
            return;
        };

        let activity_id = visitor
            .log_activity_id
            .take()
            .unwrap_or_else(|| id.span_id.into_non_zero_u64().into());
        let parent = visitor.log_parent_activity_id.take();
        let level = visitor
            .log_level
            .take()
            .unwrap_or_else(|| severity2verbosity(severity));

        let activity_type = match name {
            NIX_LOG_ACTIVITY_BUILD => {
                let Some(drv_path) = visitor.build_drv.take() else {
                    error!("Missing {ATTR_NIX_BUILD_DRV}");
                    return;
                };
                let remote_machine = visitor.build_machine.take();
                let current_round = visitor.build_rounds_current.take().unwrap_or(1);
                let total_rounds = visitor.build_rounds_total.take().unwrap_or(1);
                ParsedActivityType::Build {
                    drv_path,
                    remote_machine,
                    current_round,
                    total_rounds,
                }
            }
            NIX_LOG_ACTIVITY_BUILDS => ParsedActivityType::Builds,
            NIX_LOG_ACTIVITY_REALISE => ParsedActivityType::Realise,
            NIX_LOG_ACTIVITY_UNKNOWN => ParsedActivityType::Unknown,
            NIX_LOG_ACTIVITY_COPY_PATH => {
                let Some(store_path) = visitor.store_path.take() else {
                    error!("Missing {ATTR_NIX_STORE_PATH}");
                    return;
                };
                let Some(source_uri) = visitor.copy_source_uri.take() else {
                    error!("Missing {ATTR_NIX_COPY_SOURCE_URI}");
                    return;
                };
                let Some(dest_uri) = visitor.copy_dest_uri.take() else {
                    error!("Missing {ATTR_NIX_COPY_DEST_URI}");
                    return;
                };

                ParsedActivityType::CopyPath {
                    store_path,
                    source_uri,
                    dest_uri,
                }
            }
            NIX_LOG_ACTIVITY_COPY_PATHS => ParsedActivityType::CopyPaths,
            NIX_LOG_ACTIVITY_FETCH_TREE => ParsedActivityType::FetchTree,
            NIX_LOG_ACTIVITY_SUBSTITUTE => {
                let Some(store_path) = visitor.store_path.take() else {
                    error!("Missing {ATTR_NIX_STORE_PATH}");
                    return;
                };
                let Some(store_uri) = visitor.store_uri.take() else {
                    error!("Missing {ATTR_NIX_STORE_URI}");
                    return;
                };

                ParsedActivityType::Substitute {
                    store_path,
                    store_uri,
                }
            }
            NIX_LOG_ACTIVITY_VERIFY_PATHS => ParsedActivityType::VerifyPaths,
            NIX_LOG_ACTIVITY_FILE_TRANSFER => {
                let Some(request_uri) = visitor.request_uri.take() else {
                    error!("Missing {ATTR_REQUEST_URI}");
                    return;
                };

                ParsedActivityType::FileTransfer { request_uri }
            }
            NIX_LOG_ACTIVITY_BUILD_WAITING => ParsedActivityType::BuildWaiting,
            NIX_LOG_ACTIVITY_QUERY_PATH_INFO => {
                let Some(store_path) = visitor.store_path.take() else {
                    error!("Missing {ATTR_NIX_STORE_PATH}");
                    return;
                };
                let Some(store_uri) = visitor.store_uri.take() else {
                    error!("Missing {ATTR_NIX_STORE_URI}");
                    return;
                };

                ParsedActivityType::QueryPathInfo {
                    store_path,
                    store_uri,
                }
            }
            NIX_LOG_ACTIVITY_OPTIMISE_STORE => ParsedActivityType::OptimiseStore,
            NIX_LOG_ACTIVITY_POST_BUILD_HOOK => {
                let Some(drv_path) = visitor.build_drv.take() else {
                    error!("Missing {ATTR_NIX_BUILD_DRV}");
                    return;
                };

                ParsedActivityType::PostBuildHook { drv_path }
            }
            NIX_LOG_ACTIVITY_UNPARSABLE => {
                let mut fields = FieldsVisitor::default();
                attributes.record(&mut fields);

                let Some(fields) = fields.build() else {
                    error!("Missing fields");
                    return;
                };

                let Some(activity_type) = visitor.log_activity_type.take() else {
                    error!("Missing {ATTR_NIX_LOG_ACTIVITY_TYPE}");
                    return;
                };

                ParsedActivityType::Unparsable {
                    fields,
                    activity_type,
                }
            }
            _ => return,
        };
        let activity = ParsedActivity {
            id: activity_id,
            level,
            parent,
            text: text.into(),
            activity_type,
        };
        let mut span_ref = ctx.span(id).expect("Subscriber is missing provided span");
        span_ref.extensions_mut().insert(activity_id);
        span_ref.extensions_mut().insert(progress);
        span_ref.extensions_mut().insert(activity);
    }
}
