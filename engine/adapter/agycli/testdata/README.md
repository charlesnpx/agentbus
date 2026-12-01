# Antigravity (agy) protocol fixture provenance

These fixtures are sanitized examples derived from live qualification runs
against `agy 1.5.21` (`agy acp --dangerously-skip-permissions`) in an isolated
temporary workspace and data directory:

- `session-new-1.5.21.json`: sanitized `session/new` result preserving the
  `models`, `modes`, and `configOptions` (`model`, `thought_level`, `mode`)
  structure. Session ID is illustrative.
- `unauthenticated-1.5.21.json`: sanitized `session/new` error envelope (`-32000`
  `"Authentication required"`) captured in an isolated home without credentials.
- `invalid-model-1.5.21.json`: sanitized `session/set_config_option` error
  envelope (`-32602` `"Unknown model ID: ..."`) for an unknown model selection.
- `unsupported-effort-1.5.21.json`: sanitized `session/set_config_option` error
  envelope (`-32602` `"Thinking level ... is not offered for model ..."`) for an
  effort value unsupported by the selected model.
