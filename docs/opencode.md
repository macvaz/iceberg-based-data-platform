# OpenCode

This repository includes a project-level OpenCode configuration at
`.opencode/opencode.json`. OpenCode loads it for sessions opened in this
repository, in addition to applicable global settings. Project settings override
matching global settings; unrelated settings are preserved.

## Configuration

The current configuration is:

```json
{
  "$schema": "https://opencode.ai/config.json",
  "compaction": {
    "auto": true,
    "keep": {
      "tokens": 12000
    },
    "buffer": "20%"
  },
  "providers": {
    "openai": {
      "models": {
        "gpt-6-luna": {
          "limit": {
            "input": 30000
          }
        }
      }
    }
  }
}
```

### Context and compaction

- `limit.input: 30000` sets the input window OpenCode uses for
  `openai/gpt-6-luna`. This value should not exceed the input capacity supported
  by the actual model or provider endpoint.
- `compaction.auto: true` enables automatic compaction when a session approaches
  its context limit.
- `compaction.buffer: "20%"` reserves 20% of the model's input window before
  compaction starts. With a 30,000-token window, that is approximately 24,000
  tokens of conversation context before compaction; actual prompt content and
  provider limits can affect the effective budget.
- `compaction.keep.tokens: 12000` tells compaction to retain approximately the
  most recent 12,000 tokens alongside the summary. It is not a 12,000-token cap
  on the total context window.

The configuration does not set a default model. Select the desired model in the
OpenCode session or configure a default separately if needed.

For details, see the [OpenCode configuration
documentation](https://opencode.ai/docs/config/) and
[compaction guide](https://opencode.ai/docs/compaction/).
