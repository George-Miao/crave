# CraveDB Guideline

## Tool Chain

- We use nightly toolchain. Enable nightly features is necessary. Add documentation for nightly features in the codebase.

## Code Style and Formatting

- Follow `rustfmt.toml`
- **NEVER** write section headers in comments and docs, e.g.,

  ```rust
  // ------------------------
  // Section Header
  // ------------------------
  ```

## Documentation

- **MUST** include doc comments for all public functions, structs, enums, and methods
- Keep comments up-to-date with code changes
- Include examples in doc comments for complex functions
- Markdown fence codeblocks must specify the language, e.g. rust, mermaid, or plain
- Markdown paragraphs should be put in a single line, no matter how long it is

## Type System

- **MUST** leverage Rust's type system to prevent bugs at compile time
- **NEVER** use `.unwrap()` in library code; use `.expect()` only for invariant violations with a descriptive message
- **MUST** use meaningful, scoped custom error types with `snafu`
- Use newtypes to distinguish semantically different values of the same underlying type
- Prefer `Option<T>` over sentinel values

## Error Handling

- **NEVER** use `.unwrap()` in production code paths
- **MUST** use `Result<T, E>` for fallible operations
- **MUST** use `snafu` for defining error types
- **SHOULD** use `snafu`'s context (`.context(XxSnafu)`) instead of `map_err`
- **MUST** propagate errors with `?` operator where appropriate
- Provide meaningful error messages with context using `snafu`

## Function Design

- **MUST** keep functions focused on a single responsibility
- **MUST** prefer borrowing (`&T`, `&mut T`) over ownership for non-primitive types when possible
- Limit function parameters to 5 or fewer; use a config struct for more
- Return early to reduce nesting
- Use iterators and combinators over explicit loops where clearer

## Struct and Enum Design

- **MUST** keep types focused on a single responsibility
- **MUST** derive common traits: `Debug`, `Clone`, `PartialEq` where appropriate
- Use `#[derive(Default)]` when a sensible default exists
- Prefer composition over inheritance-like patterns
- Use builder pattern for complex struct construction
- Make fields private by default; provide accessor methods when needed

## Testing

- **MUST** write unit tests for all new functions and types
- **MUST** use the built-in `#[test]` attribute and `cargo nextest`
- Follow the Arrange-Act-Assert pattern
- Do not commit commented-out tests
- Use `#[cfg(test)]` modules for test code

## Imports and Dependencies

- **MUST** avoid wildcard imports (`use module::*`) except for preludes, test modules (`use super::*`), and prelude re-exports
- **MUST** document dependencies in `Cargo.toml` with version constraints
- Use `cargo` for dependency management
- Organize imports: standard library, external crates, local modules
- Use `rustfmt` to automate import formatting

## Rust Best Practices

- **MUST** call `.clone()` explicitly on non-`Copy` types; avoid hidden clones in closures and iterators
- **MUST** use `format!` macro for string formatting
- Prefer iterators and iterator adapters over manual loops
- Prefer `enumerate()` instead of manual counter variables
- Prefer `if let`, `let else` and `while let` for single-pattern matching

## Memory and Performance

- **MUST** avoid unnecessary allocations; prefer reference type over allocating type (String, Vec etc) when possible
- **MUST** use `Cow<'_, str>` when ownership is conditionally needed
- Use `with_capacity` when the size is known
- Prefer stack allocation over heap when appropriate
- Use `Arc` and `Rc` judiciously; prefer borrowing

## Benchmarking and Optimization

- **NEVER** run benchmarks in parallel, as the benchmarks will compete for resources and the results will be invalid
- **NEVER** game the benchmarks. Do not manipulate the benchmarks themselves to satisfy any required performance constraints
- **NEVER** run benchmarks with `target-cpu=native` or any other `RUSTFLAGS`
- If benchmarking against another crate or library, ensure the benchmarks are apples-to-apples comparisons
- Ensure benchmark tests are independent. If the tests are dependent due to a feature (e.g. caching), ensure the feature is disabled

## Version Control

- **MUST** make concise, well-scoped, atomic commits.
- **MUST** use conventional commits with clear, descriptive messages
- **NEVER** commit debug `println!` statements or `dbg!` macros
- **NEVER** commit credentials or sensitive data

## Tools

- **MUST** use `rustfmt` for code formatting
- **MUST** use `clippy` for linting and follow its suggestions
- **MUST** ensure code compiles with no warnings (use `-D warnings` flag in CI, not `#![deny(warnings)]` in source)
- Use `cargo` for building, testing, and dependency management
- Use `cargo nextest` for running tests
- Use `cargo doc` for generating documentation
- **NEVER** uses the `Explore` tool for `Cargo.lock`: it is large and irrelevant. Read `Cargo.lock` **ONLY** if it's extremely relevant.

## Before Committing

- [ ] All tests pass (`cargo nextest`)
- [ ] No compiler warnings (`cargo build`)
- [ ] Clippy passes (`cargo clippy --all-targets -- -D warnings`)
- [ ] Code is formatted (`cargo fmt --check`)
- [ ] All public items have doc comments
- [ ] No commented-out code or debug statements
- [ ] No hardcoded credentials
