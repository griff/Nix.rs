{ project, ... }:
project.crates.workspaceMembers.nix-build.build.override {
  runTests = true;
}
