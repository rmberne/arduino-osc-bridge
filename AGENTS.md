# Agent Instructions

## IDE tooling

- When a JetBrains IDE MCP server is available (e.g. the IDEA or RustRover MCP tools such as `mcp__rustrover__*` or `mcp__jetbrains_air_ide__execute_tool`), prefer it over generic shell equivalents for project work:
  - Searching symbols, text, and files (`search_symbol`, `search_text`, `search_regex`, `search_file`).
  - Reading and editing files, and reformatting or optimizing imports.
  - Finding references, symbol info, and rename refactorings (`rename_refactoring`).
  - Checking problems and running inspections (`get_file_problems`, `lint_files`).
  - Building and running configurations (`build_project`, `get_run_configurations`, `execute_run_configuration`).
  - Git status and changelists (`git_status`, `get_changelists`).
- Fall back to the standard shell and file tools only when the IDE MCP is not available or does not support the operation.
- Do not modify files under `.idea/` or `target/` by hand.

## Project notes

- This is a Rust project (`Cargo.toml`, `src/`) that bridges Arduino and REAPER over OSC, with a web server and static UI in `static/`.
- REAPER integration scripts live in `reascripts/` (Lua).
- Arduino sketches live in `arduino/`.
- Run `cargo build` and `cargo test` after changing Rust code.
