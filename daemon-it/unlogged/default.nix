{ project, ... }:
let
  crate = project.crates.workspaceMembers.daemon-it-unlogged.build;
  mkDaemonTest = project.daemon-it.mk-daemon-test;
  integration-tests = mkDaemonTest {
    name = "unlogged";
    config = {
      program = "${crate}/bin/daemon-it-unlogged";
      args = [];
      protocol_range = "1.10..1.37";
      quirks = [];
      skipped = [];
    };
  };
in crate.overrideAttrs (old: {
  meta.ci = {
    targets = [ "integration-tests" ];
  };
  passthru = (old.passthru or {}) // {
    inherit integration-tests;
  };
})
