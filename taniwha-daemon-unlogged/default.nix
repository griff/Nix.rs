{ project, ... }:
project.crates.workspaceMembers.taniwha-daemon-unlogged.build.override {
  runTests = true;
}
