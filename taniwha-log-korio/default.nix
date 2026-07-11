{ project, ... }:
project.crates.workspaceMembers.taniwha-log-korio.build.override {
  runTests = true;
}
