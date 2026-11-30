# UI contract artifacts

`tools.py` loads these files and registers `present`, `prompt_user`, and
`render_spec`. The client owns generation; do not hand-edit the artifacts after
the app-side generator lands.

## Format

- `manifest.json`
  - `schema`: `1`
  - `protocol`: `3`
  - `contract_version`: `"1"`
  - `sha256`: lowercase hex digest of the artifact set
  - `schemas`: object mapping each of `present`, `prompt_user`, and
    `render_spec` to a basename in this directory
  - `guidance`: `"guidance.txt"`
- Schema files: JSON objects with `name`, `description`, and a JSON Schema
  `parameters` object. `name` must match the mapped tool key.
- `guidance.txt`: plain-text platform-hint addition.

## Hash

The digest is SHA-256 over, in this order:

1. For each tool name in sorted order: the UTF-8 tool name, a `0x00` byte, then
   the raw schema file bytes.
2. The raw `guidance.txt` bytes.

Missing, malformed, oversized, mismatched-name, or hash-mismatched artifacts
disable the UI tools; text chat and platform registration keep working.
