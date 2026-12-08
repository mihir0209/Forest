# Forest and the retained 9Router CLI package

Use the native **`9r`** executable for the Forest master and worker. Start with the [Forest documentation](../docs/README.md), [Windows worker setup](../docs/workers/windows.md) and [CLI/script reference](../docs/scripts-and-cli.md).

This directory retains the inherited npm/Node CLI package and interactive tooling for compatibility. Installing the old `9router` npm package does not establish that you have the reviewed Forest build, enroll a worker, pin its deployment key, or install inference engines. It is not the documented Forest background worker installer.

Current release packaging uses the Rust workspace and embedded dashboard. See [development](../docs/development.md) for builds and [.github/workflows/release.yml](../.github/workflows/release.yml) for native artifacts. Existing package identifiers and executable compatibility names have not been renamed by the documentation update.
