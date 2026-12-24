# Contributing to fastmongosql

Thanks for wanting to contribute! Here's how to get started.

## Setup

```bash
git clone https://github.com/KozyPy/mongosql.git
cd mongosql
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Run Tests

```bash
pytest -q
```

## Code Style

We use `black` and `ruff`. Run before committing:

```bash
black src/ tests/
ruff check src/ tests/
```

## Submitting Changes

1. Fork the repo
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m "Add amazing feature"`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

MIT
