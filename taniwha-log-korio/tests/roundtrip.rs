mod unittests {
    use korio::korio_error_span;
    use korio_capture::default_capture_dispatch;
    use nixrs::ByteString;
    use nixrs::log::{
        ActivityId, ParsedActivity, ParsedActivityResult, ParsedLogMessage, StopActivity,
    };
    use rstest::rstest;
    use taniwha_log_korio::sending::LogProcessor;

    #[test_log::test(rstest)]
    #[case::empty(vec![])]
    #[case::message(vec![ParsedLogMessage::message("Hello")])]
    #[case::message_cr(vec![ParsedLogMessage::message("Hello\r")])]
    #[case::message_lncr(vec![ParsedLogMessage::message("Hello\n\r")])]
    #[case::message_crln(vec![ParsedLogMessage::message("Hello\r\n")])]
    #[case::messaage_lines(vec![ParsedLogMessage::message("Lines\n  More\n   ")])]
    #[case::start_activity(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(666),
            level: nixrs::log::Verbosity::Chatty,
            text: "Hello World".into(),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: Some(ActivityId::from_u64(555)),
        }), ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(666),
        })
    ])]
    #[case::complete_span(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(666),
            level: nixrs::log::Verbosity::Chatty,
            text: "Hello World".into(),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: Some(ActivityId::from_u64(555)),
        }),
        ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(666),
        })
    ])]
    #[case::result(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(666),
            level: nixrs::log::Verbosity::Chatty,
            text: "Hello World".into(),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: Some(ActivityId::from_u64(555)),
        }),
        ParsedLogMessage::Result(ParsedActivityResult {
            id: ActivityId::from_u64(666),
            result_type: nixrs::log::ParsedResultType::CorruptedPath("/nix/store/00000000000000000000000000000000-_".parse().unwrap()),
        }),
        ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(666),
        })
    ])]
    #[case::missing_nested_stop(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(5968978765494741651),
            level: nixrs::log::Verbosity::Error,
            parent: None,
            text: "".into(),
            activity_type: nixrs::log::ParsedActivityType::Unknown,
        }),
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(12443509800820621021),
            level: nixrs::log::Verbosity::Error,
            parent: Some(ActivityId::from_u64(5968978765494741651)),
            text: "".into(),
            activity_type: nixrs::log::ParsedActivityType::Unknown,
        }),
        ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(12443509800820621021),
        }),
        ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(5968978765494741651),
        }),
    ])]
    #[case::multiple(vec![ParsedLogMessage::message("Hello"), ParsedLogMessage::message("World")])]
    #[case::non_utf_8_message(vec![ParsedLogMessage::message(ByteString::from_static(b"\x80"))])]
    #[case::non_utf_8_activity_text(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(666),
            level: nixrs::log::Verbosity::Chatty,
            text: ByteString::from_static(b"\x80"),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: Some(ActivityId::from_u64(555)),
        }), ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(666),
        })
    ])]
    #[case::nested_activity(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(666),
            level: nixrs::log::Verbosity::Chatty,
            text: "".into(),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: None,
        }), ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(667),
            level: nixrs::log::Verbosity::Chatty,
            text: "".into(),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: Some(ActivityId::from_u64(666)),
        }), ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(667),
        }), ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(666),
        })
    ])]
    #[case::unparseable_activity(vec![ParsedLogMessage::StartActivity(ParsedActivity {
        id: ActivityId::from_u64(666),
        level: nixrs::log::Verbosity::Chatty,
        text: "Hello World".into(),
        activity_type: nixrs::log::ParsedActivityType::Unparsable {
            activity_type: nixrs::log::ActivityType::OptimiseStore,
            fields: vec![nixrs::log::Field::Int(44), nixrs::log::Field::String("More path".into())],
        },
        parent: Some(ActivityId::from_u64(555)),
    }), ParsedLogMessage::StopActivity(StopActivity {
        id: ActivityId::from_u64(666),
    })])]
    #[case::unparseable_result(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(666),
            level: nixrs::log::Verbosity::Chatty,
            text: "Hello World".into(),
            activity_type: nixrs::log::ParsedActivityType::OptimiseStore,
            parent: Some(ActivityId::from_u64(555)),
        }),
        ParsedLogMessage::Result(ParsedActivityResult {
            id: ActivityId::from_u64(666),
            result_type: nixrs::log::ParsedResultType::Unparsable {
                result_type: nixrs::log::ResultType::CorruptedPath,
                fields: vec![nixrs::log::Field::Int(44), nixrs::log::Field::String("More path".into())],
            },
        }),
        ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(666),
        })
    ])]
    #[case::weird_copy_path_dest(vec![
        ParsedLogMessage::StartActivity(ParsedActivity {
            id: ActivityId::from_u64(17172761494985901226),
            level: nixrs::log::Verbosity::Error,
            parent: None,
            text: "".into(),
            activity_type: nixrs::log::ParsedActivityType::CopyPath {
                store_path: "/nix/store/00000000000000000000000000000000-=".parse().unwrap(),
                source_uri: nixrs::log::StoreUri::Local,
                dest_uri: nixrs::log::StoreUri::Daemon,
            },
        }),
        ParsedLogMessage::StopActivity(StopActivity {
            id: ActivityId::from_u64(17172761494985901226),
        })
    ])]
    fn capture_sent(#[case] expected_msgs: Vec<ParsedLogMessage>) {
        use korio::dispatcher::set_default;
        use korio_capture::{Capture, SpanCaptureExt as _, export::Collector};
        use nixrs::log::LogMessage;
        use taniwha_log_korio::capture::LogMessageCapture;

        let subscriber = default_capture_dispatch();
        let _guard = set_default(&subscriber);

        let capture = Capture::new(LogMessageCapture::with_exporter(Collector::default()));
        let span = korio_error_span!("capture_sent");
        span.capture(&capture);
        let _enter = span.enter();

        // Send messages to be captured
        let mut processor = LogProcessor::default();
        for msg in expected_msgs.clone() {
            processor.process_parsed_log_message(msg);
        }

        let collector = capture
            .downcast_ref::<Collector<LogMessage>>()
            .expect("Should have collector");
        let actual_msgs = collector
            .take()
            .into_iter()
            .map(ParsedLogMessage::from)
            .collect::<Vec<_>>();
        pretty_assertions::assert_eq!(expected_msgs, actual_msgs);
    }
}

mod proptests {
    use korio::dispatcher::set_default;
    use korio::korio_error_span;
    use korio_capture::default_capture_dispatch;
    use korio_capture::{Capture, SpanCaptureExt as _, export::Collector};
    use nixrs::log::LogMessage;
    use nixrs::log::ParsedLogMessage;
    use nixrs::pretty_prop_assert_eq;
    use nixrs::test::arbitrary::log::parsed_log_messages;
    use proptest::test_runner::TestCaseResult;
    use taniwha_log_korio::capture::LogMessageCapture;
    use taniwha_log_korio::sending::LogProcessor;

    #[test_strategy::proptest]
    fn capture_sent(
        #[strategy(parsed_log_messages(4, 50, 10))] expected_msgs: Vec<ParsedLogMessage>,
    ) -> TestCaseResult {
        let subscriber = default_capture_dispatch();
        let _guard = set_default(&subscriber);

        let capture = Capture::new(LogMessageCapture::with_exporter(Collector::default()));
        let span = korio_error_span!("capture_sent");
        span.capture(&capture);
        let _enter = span.enter();

        // Send messages to be captured
        let mut processor = LogProcessor::default();
        for msg in expected_msgs.clone() {
            processor.process_parsed_log_message(msg);
        }

        let collector = capture
            .downcast_ref::<Collector<LogMessage>>()
            .expect("Should have collector");
        let actual_msgs = collector
            .take()
            .into_iter()
            .map(ParsedLogMessage::from)
            .collect::<Vec<_>>();
        pretty_prop_assert_eq!(expected_msgs, actual_msgs);
        Ok(())
    }
}
