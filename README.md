Atlas is a local-first distributed data synchronisation engine written primarily in Rust, with a React/TypeScript management interface and PostgreSQL-backed coordination services.

## Development rules

- Implement the project incrementally. Never attempt to implement multiple phases simultaneously.
- Before making changes, inspect the existing repository, understand its architecture and identify affected components.
- Do not rewrite working components unnecessarily.
- Do not introduce placeholder implementations, mock business logic, fake synchronisation or hardcoded demo results.
- Do not introduce unnecessary abstractions or over-engineer simple functionality.
- Prioritise correctness, durability, data integrity and clear separation of responsibilities.
- Keep Rust code idiomatic, modular and well documented.
- Use strongly typed interfaces and explicit error handling.
- All functionality must work offline, without external APIs or cloud dependencies.
- Do not add unit tests, integration tests, end-to-end tests or test frameworks. These are explicitly outside the scope of this project.
- Do not create test directories or placeholder test files.
- You may use compilation, formatting, linting and manual application execution to verify changes. These are not substitutes for correctness.
- Every completed implementation task must be committed to Git before proceeding.
- Never commit broken or uncompilable code.
- Never combine unrelated changes into one commit.
- Never proceed to the next task if the current task has unresolved compilation or runtime errors.
