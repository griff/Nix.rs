{ project, ... }:
project.crates.workspaceMembers.taniwha-daemon-pool.build.override {
  runTests = true;
}
