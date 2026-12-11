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
