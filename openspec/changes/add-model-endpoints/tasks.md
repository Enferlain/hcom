# Tasks

## 1. Endpoints and recipes

- [x] 1.1 Parse `endpoints.toml` and resolve `<endpoint>/<model>` with validation and helpful errors.
- [x] 1.2 Load embedded default recipes for Claude Code, Codex, OpenCode, OMP and Hermes, with overrides from the hcom directory, and render templates safely.

## 2. Launch integration

- [x] 2.1 Add `--hcom-model` to launch flags and apply rendered arguments and environment in the launcher without persisting them in resume arguments.
- [x] 2.2 Remember the selected model per instance and reapply it on resume unless overridden.

## 3. Verification

- [x] 3.1 Unit tests for parsing, rendering, validation, precedence and resume.
- [ ] 3.2 Launch each harness with a built-in recipe through hcom against a local endpoint and confirm a completed turn.
- [x] 3.3 Document endpoint and recipe setup.

## 4. Review follow-up

- [x] 4.1 Keep recipe values out of visible scripts on every launch backend and remove private files on failed launches.
- [x] 4.2 Bind the model to launch context and stopped snapshots, including pinned resumes.
- [x] 4.3 Recipe precedence, declared conflicting flags and key support, and strict structural URL checks.
- [x] 4.4 Reject missing, repeated and remote uses of `--hcom-model`; accept `--hcom-model=value`.
