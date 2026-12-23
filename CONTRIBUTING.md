# Contributing

Contributions are welcome! Please follow these guidelines when opening a pull request:

1. **Set up a local virtual environment:**
   ```bash
   python -m venv .venv
   # Linux/macOS: source .venv/bin/activate
   # Windows:     .\.venv\Scripts\activate
   pip install -e ".[dev]"
   ```
2. **Run lint and tests before submitting:**
   ```bash
   ruff check src tests
   pytest -v
   ```
3. **Keep documentation in lockstep with code:**
   - Update `README.md`, `ROADMAP.md`, and relevant files in `docs/` (`architecture.md`, `api.md`, `database.md`, `deployment.md`, `testing.md`) in the same PR whenever adding or modifying routes, config flags, or schemas.
4. **Never commit secrets or real store data:**
   - Keep `.env`, `data/`, and store-specific CSV exports out of Git.
