# Contributing to oaf-orchestrator

Thank you for your interest in contributing to oaf-orchestrator, part of OpenAgenticFramework! We welcome contributions from the community.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [How to Contribute](#how-to-contribute)
- [Development Workflow](#development-workflow)
- [Coding Standards](#coding-standards)
- [Commit Guidelines](#commit-guidelines)
- [Pull Request Process](#pull-request-process)
- [Contributor License Agreement](#contributor-license-agreement)

## Code of Conduct

By participating in this project, you agree to maintain a respectful and inclusive environment. We expect all contributors to:

- Be respectful and constructive
- Welcome newcomers and help them get started
- Focus on what is best for the community
- Show empathy towards other community members

## Getting Started

1. **Fork the repository** on GitHub
2. **Clone your fork** locally:
   ```bash
   git clone https://github.com/<your-username>/oaf-orchestrator.git
   cd oaf-orchestrator
   ```
3. **Add upstream remote**:
   ```bash
   git remote add upstream https://github.com/OpenAgenticFramework/oaf-orchestrator.git
   ```
4. **Install dependencies** and run the checks: see [Commands](#commands) below.
5. **Create a branch** for your work:
   ```bash
   git checkout -b feature/your-feature-name
   ```

## How to Contribute

### Reporting Bugs

Before creating a bug report:
- Check the [existing issues](https://github.com/OpenAgenticFramework/oaf-orchestrator/issues) to avoid duplicates
- Collect information about the bug (version, OS, error messages, etc.)

When filing a bug report, include:
- Clear title and description
- Steps to reproduce
- Expected vs actual behavior
- Screenshots (if applicable)
- Environment details

### Suggesting Enhancements

Enhancement suggestions are welcome! Please:
- Check existing issues and discussions first
- Provide a clear use case
- Explain why this enhancement would be useful
- Consider backward compatibility

### Code Contributions

We welcome code contributions for:
- Bug fixes
- New features
- Performance improvements
- Documentation improvements
- Test coverage

## Development Workflow

1. **Sync with upstream**:
   ```bash
   git fetch upstream
   git checkout main
   git merge upstream/main
   ```

2. **Create a feature branch**:
   ```bash
   git checkout -b feature/your-feature-name
   ```

3. **Make your changes** following our coding standards

4. **Write tests** for new functionality

5. **Run tests and the linter** to ensure nothing breaks: see [Commands](#commands).


7. **Commit your changes** following commit guidelines

8. **Push to your fork**:
   ```bash
   git push origin feature/your-feature-name
   ```

9. **Open a Pull Request** on GitHub

### Commands

Run these from the repository root. CI runs the same ones.

```bash
uv sync                                     # setup; needs SSH access to oaf-kernel
uv run ruff check .                         # lint
uv run ruff format --check .                # format check
uv run mypy src                             # types
uv run oaf-lint src                         # the kernel's database lint
uv run pytest -q                            # tests that need no database
uv run pytest tests/contract -q             # the kernel contract suite (M09OrchestratorSuite)
```

Database tests need a Postgres bootstrapped from a pinned `oaf-api` image (its guard must know this
repository's revision), then this repository's own migrations:

```bash
# 1. roles, with the pinned oaf-api image; the password files stay on the host in ./.secrets
docker run --rm -v "$PWD/.secrets:/secrets" -e OAF_BOOTSTRAP_ADMIN_URL=postgresql://postgres:postgres@<host>:<port>/postgres \
  ghcr.io/openagenticframework/oaf-api:<pin> oaf-migrate bootstrap --secrets-dir /secrets
# 2. oaf-api's own migrations first (same image), then this repository's:
uv run oaf-migrate upgrade --module m09_orchestrator --migrations <this repository's migrations package> \
  --database-url postgresql://oaf_owner:<password from .secrets/oaf_owner.password>@<host>:<port>/oaf
CI=true OAF_TEST_DATABASE_URL=postgresql://… uv run pytest tests -v                 # 0 skipped required
```

The gate suites run alone on a machine with enough memory, nightly and on demand on the self-hosted runner
(`.github/workflows/gates.yml`): `OAF_GATES=1 OAF_GATE_PG_CONTAINER=<the database's container>
uv run pytest tests/gates -v`, against a database set up as above but **not on tmpfs**, with a fixed
host port (gate (e) restarts it). They are not collected without `OAF_GATES=1`. Each planted fault
with `OAF_GATE_MUTATION=<name>` (`tests/gates/mutations.py`) must fail its gate.
End-to-end tests need the whole compose stack (orchestrator, runner, API, Postgres, the diag-sink).
Run locally: `docker compose up` from the glue repository (services `orchestrator`, `orchestrator-worker`).
Build the image: `docker build --ssh default -t oaf-orchestrator .`

## Coding Standards

### General Guidelines

- Write clear, readable, and maintainable code
- Follow existing code style and patterns
- Add comments for complex logic
- Keep functions small and focused
- Avoid code duplication

### Language-Specific Standards

- Backend: Python, FastAPI. Frontend: React, TypeScript.
- Design rules specific to this repository are in [docs/development.md](docs/development.md).

### Testing

- Write unit tests for new functionality
- Maintain or improve test coverage
- Ensure all tests pass before submitting PR
- Include integration tests where appropriate

## Commit Guidelines

We follow the [Conventional Commits](https://www.conventionalcommits.org/) specification:

```
<type>(<scope>): <subject>

<body>

<footer>
```

### Types

- **feat**: New feature
- **fix**: Bug fix
- **docs**: Documentation changes
- **style**: Code style changes (formatting, missing semicolons, etc.)
- **refactor**: Code refactoring
- **perf**: Performance improvements
- **test**: Adding or updating tests
- **chore**: Maintenance tasks

### Examples

```
feat(auth): add OAuth2 authentication

Implement OAuth2 authentication flow using the authorization code grant.
Includes token refresh and revocation.

Closes #123
```

```
fix(api): handle null response in user endpoint

Add null check to prevent crash when API returns empty response.

Fixes #456
```

## Pull Request Process

1. **Update documentation** if needed
2. **Add tests** for new functionality
3. **Ensure CI passes** (all tests and linting)
4. **Update CHANGELOG.md** with your changes
5. **Request review** from maintainers
6. **Address feedback** promptly and professionally
7. **Squash commits** if requested (we may do this when merging)

### PR Checklist

- [ ] Code follows project style guidelines
- [ ] Tests added/updated and passing
- [ ] Documentation updated
- [ ] Commits follow commit guidelines
- [ ] No breaking changes (or documented if necessary)
- [ ] CHANGELOG.md updated

## Contributor License Agreement

Before we can merge your first pull request you must sign our Contributor License Agreement. A bot posts the agreement on your pull request; reply with the statement it asks for.

Everything here is under the **Apache License 2.0**. See [LICENSE](LICENSE).

Your contribution is licensed under that same license. You keep the copyright in what you
write; the agreement is a license grant, not an assignment.

## Questions?

If you have questions about contributing, please:
- Check existing documentation
- Search closed issues
- Ask in GitHub Discussions
- Contact us at contact@ainvirion.com

---

Thank you for contributing to OpenAgenticFramework!
