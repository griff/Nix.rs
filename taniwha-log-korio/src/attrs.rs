use korio::metadata::Key;

pub const NIX_LOG_TARGET: &str = "nix.log";
pub const NIX_LOG_MESSAGE: &str = "message";

pub const NIX_LOG_ACTIVITY_TARGET: &str = "nix.log.activity";
pub const NIX_LOG_ACTIVITY_UNKNOWN: &str = "Unknkown";
pub const NIX_LOG_ACTIVITY_COPY_PATH: &str = "CopyPath";
pub const NIX_LOG_ACTIVITY_FILE_TRANSFER: &str = "FileTransfer";
pub const NIX_LOG_ACTIVITY_REALISE: &str = "Realise";
pub const NIX_LOG_ACTIVITY_COPY_PATHS: &str = "CopyPaths";
pub const NIX_LOG_ACTIVITY_BUILDS: &str = "Builds";
pub const NIX_LOG_ACTIVITY_BUILD: &str = "Build";
pub const NIX_LOG_ACTIVITY_OPTIMISE_STORE: &str = "OptimiseStore";
pub const NIX_LOG_ACTIVITY_VERIFY_PATHS: &str = "VerifyPaths";
pub const NIX_LOG_ACTIVITY_SUBSTITUTE: &str = "Substitute";
pub const NIX_LOG_ACTIVITY_QUERY_PATH_INFO: &str = "QueryPathInfo";
pub const NIX_LOG_ACTIVITY_POST_BUILD_HOOK: &str = "PostBuildHook";
pub const NIX_LOG_ACTIVITY_BUILD_WAITING: &str = "BuildWaiting";
pub const NIX_LOG_ACTIVITY_FETCH_TREE: &str = "FetchTree";
pub const NIX_LOG_ACTIVITY_UNPARSABLE: &str = "Unparsable";

pub const NIX_LOG_RESULT_TARGET: &str = "nix.log.result";
pub const NIX_LOG_RESULT_FILE_LINKED: &str = "FileLinked";
pub const NIX_LOG_RESULT_BUILD_LOG_LINE: &str = "BuildLogLine";
pub const NIX_LOG_RESULT_UNTRUSTED_PATH: &str = "UntrustedPath";
pub const NIX_LOG_RESULT_CORRUPTED_PATH: &str = "CorruptedPath";
pub const NIX_LOG_RESULT_SET_PHASE: &str = "SetPhase";
pub const NIX_LOG_RESULT_SET_EXPECTED: &str = "SetExpected";
pub const NIX_LOG_RESULT_POST_BUILD_LOG_LINE: &str = "PostBuildLogLine";
pub const NIX_LOG_RESULT_FETCH_STATUS: &str = "FetchStatus";
pub const NIX_LOG_RESULT_UNPARSABLE: &str = NIX_LOG_ACTIVITY_UNPARSABLE;

pub const ATTR_PREFIX_NIX_LOG_FIELDS: &str = "nix.log.fields.";

/*
pub const ATTR_STR_BODY_RAW: &str = "body.raw";
pub const ATTR_STR_FILE_SIZE: &str = "file.size";
pub const ATTR_STR_FILE_BLOCKS: &str = "file.blocks";
pub const ATTR_STR_MESSAGE: &str = "message";
pub const ATTR_STR_NIX_STORE_PATH: &str = "nix.store.path";
pub const ATTR_STR_PROGRESS_DONE: &str = "progress.done";
pub const ATTR_STR_PROGRESS_EXPECTED: &str = "progress.expected";
pub const ATTR_STR_PROGRESS_RUNNING: &str = "progress.running";
pub const ATTR_STR_PROGRESS_FAILED: &str = "progress.failed";
pub const ATTR_STR_REMOTE: &str = "remote";
pub const ATTR_STR_REQUEST_URI: &str = "request.uri";
*/

macro_rules! make_attrs {
    ($(attr($name:ident, $key:literal);)+) => {
        $(
            pub const $name : &Key = Key::new($key);
        )+
        #[doc(hidden)]
        #[allow(non_snake_case, non_camel_case_types)]
        pub mod names {
            $(
                pub const $name : &str = super::$name.as_str();
            )+
        }
    };
}

make_attrs! {
    attr(ATTR_BODY, "body");
    attr(ATTR_BODY_RAW, "body.raw");
    attr(ATTR_FILE_SIZE, "file.size");
    attr(ATTR_FILE_BLOCKS, "file.blocks");
    attr(ATTR_MESSAGE, "message");
    attr(ATTR_NIX_BUILD_DRV, "nix.build.drv");
    attr(ATTR_NIX_BUILD_MACHINE, "nix.build.machine");
    attr(ATTR_NIX_BUILD_RESOLVED, "nix.build.resolved");
    attr(ATTR_NIX_BUILD_ROUNDS_CURRENT, "nix.build.rounds.current");
    attr(ATTR_NIX_BUILD_ROUNDS_TOTAL, "nix.build.rounds.total");
    attr(ATTR_NIX_COPY_SOURCE_URI, "nix.copy.source.uri");
    attr(ATTR_NIX_COPY_DEST_URI, "nix.copy.dest.uri");
    attr(ATTR_NIX_LOG_LEVEL, "nix.log.level");
    attr(ATTR_NIX_LOG_TEXT, "nix.log.text");
    attr(ATTR_NIX_LOG_ACTIVITY_ID, "nix.log.activityId");
    attr(ATTR_NIX_LOG_PARENT_ACTIVITY_ID, "nix.log.parentActivityId");
    attr(ATTR_NIX_LOG_ACTIVITY_TYPE, "nix.log.activityType");
    attr(ATTR_NIX_LOG_RESULT_TYPE, "nix.log.resultType");
    attr(ATTR_NIX_STORE_PATH, "nix.store.path");
    attr(ATTR_NIX_STORE_URI, "nix.store.uri");
    attr(ATTR_PROGRESS_DONE, "progress.done");
    attr(ATTR_PROGRESS_EXPECTED, "progress.expected");
    attr(ATTR_PROGRESS_RUNNING, "progress.running");
    attr(ATTR_PROGRESS_FAILED, "progress.failed");
    attr(ATTR_REMOTE, "remote");
    attr(ATTR_REQUEST_URI, "request.uri");
}
