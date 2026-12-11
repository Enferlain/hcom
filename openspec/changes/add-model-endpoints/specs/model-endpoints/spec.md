# Spec Delta

## Purpose

Let users point any supported harness at a named model endpoint with one launch flag, using data-defined recipes instead of per-harness code.

## ADDED Requirements

### Requirement: Named endpoints are defined once

The system SHALL read named endpoints from `endpoints.toml` in the hcom directory. Each endpoint MUST have a URL and MAY override its OpenAI-compatible and Anthropic-compatible base URLs and name an environment variable holding its API key. The file MUST NOT need to contain secrets.

#### Scenario: Local server without a key
- **WHEN** an endpoint names only a local URL
- **THEN** launches using it receive the derived base URLs and a placeholder key

#### Scenario: Endpoint key held in the environment
- **WHEN** an endpoint names an API key variable that is set in the launching environment
- **THEN** the key reaches the harness only through its environment

### Requirement: Harness recipes are data

Each harness's endpoint wiring SHALL be defined by a recipe file listing launch arguments and environment values as templates. Built-in recipes MUST be overridable, and recipes for further harnesses addable, by placing a file in the hcom directory, without code changes.

#### Scenario: User overrides a recipe
- **WHEN** a recipe file for a harness exists in the hcom directory
- **THEN** it replaces the built-in recipe for that harness

#### Scenario: Harness without a recipe
- **WHEN** a model is requested for a harness that has no recipe
- **THEN** the launch fails with an error naming the recipe path to create

### Requirement: Model selection is per launch

The system SHALL accept `--hcom-model <endpoint>/<model>` on launches and apply the rendered recipe only to that launch's arguments and environment. It MUST NOT modify the user's own tool configuration files. API keys MUST NOT appear in process arguments.

#### Scenario: Launch against a local model
- **WHEN** a user launches a supported harness with `--hcom-model local/<model>`
- **THEN** the harness starts against that endpoint and model with the user's configuration files unchanged

#### Scenario: Unknown endpoint
- **WHEN** the endpoint name is not defined
- **THEN** the launch fails and lists the defined endpoints

### Requirement: Resume keeps the selected model

The system SHALL remember the model selected for each launched instance and reapply it on resume unless a new selection is given.

#### Scenario: Resume without a flag
- **WHEN** an instance launched with a model is resumed without `--hcom-model`
- **THEN** it resumes against the same endpoint and model

#### Scenario: Resume of an earlier stopped session
- **WHEN** a specific earlier stop is resumed
- **THEN** it uses the model recorded with that stop, not a later one

#### Scenario: Failed launch
- **WHEN** a launch with a model fails
- **THEN** the instance's recorded model is unchanged

### Requirement: Credentials stay out of visible launch artifacts

The system SHALL deliver recipe values to the harness without writing them into visible launch scripts, command lines or logs, on every launch path. Any temporary file holding them MUST be readable only by the user and removed once used or when the launch fails.

#### Scenario: Print-mode or background launch with a keyed endpoint
- **WHEN** a harness that uses a generated terminal script is launched with an endpoint key
- **THEN** the script contains no key and the private file is removed after it is loaded

### Requirement: Recipes declare conflicting flags and key support

A recipe SHALL be able to declare the harness flags it sets and whether it can pass a key. The system MUST refuse a launch that also passes a declared flag, and MUST refuse a keyed endpoint for a recipe that cannot pass keys.

#### Scenario: Native model flag alongside --hcom-model
- **WHEN** a launch passes the harness's own model flag together with `--hcom-model`
- **THEN** the launch fails and names the conflicting flag
