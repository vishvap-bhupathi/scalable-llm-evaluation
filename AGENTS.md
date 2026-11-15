# Engineering and learning workflow

## Scope and collaboration
- Implement one approved, small task at a time; stop for review at its boundary.
- Explain the purpose of changes and significant choices in beginner-friendly language.
- State assumptions and tradeoffs. Ask when a decision changes the approved scope.
- Do not commit, push, or update external task statuses unless requested.
- Record only verified progress; never invent test results or performance claims.

## Python and architecture
- Use Python 3.12 and the `src/llm_eval` package layout.
- Keep modules focused. Introduce API, service, worker, and persistence modules when their behavior is implemented.
- Keep evaluation schemas provisional until the asynchronous job API is designed.
- Add dependencies only for implemented behavior. Avoid speculative abstractions.
- Use type hints for new functions and explicit validation at system boundaries.
- Keep HTTP handling separate from evaluation logic and future persistence code.
- Never commit secrets, local environments, datasets, or model artifacts.

## Development environment
Create a Python 3.12 virtual environment, then install the locked tools and package:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.lock
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
```

`pyproject.toml` is the source of dependency requirements. The development lock
includes packaging and lock-generation tools; the package currently has no runtime
dependencies. Hatchling builds the package without creating source-tree egg-info.
The `editables` development dependency supports Hatchling's editable installations.
The version in project metadata is the single source of package version information.

Regenerate the lock intentionally with Python 3.12 after changing dependencies:

```sh
.venv/bin/python -m piptools compile --extra dev --generate-hashes --allow-unsafe --strip-extras --output-file requirements-dev.lock pyproject.toml
```

Review lock changes. Use `--upgrade` only for an intentional dependency update.
`--allow-unsafe` includes pip and setuptools, which pip-tools needs, in the hashed lock.
The lock fixes Python package versions, not the Python interpreter or operating
system; regenerate and verify it when changing supported environments.

## Verification and review
- Verify installation and imports from outside the repository.
- Run checks relevant to the behavior changed; add meaningful tests as behavior arrives.
- Report exact commands, results, and any checks that could not run.
- Review the diff for scope, generated artifacts, secrets, and unrelated changes.
- Explain every new file, and update documentation when setup or behavior changes.
- Do not mark broad Notion tasks Done based on partial milestone work.
