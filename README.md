# Calder Markets Python SDK

An explicit, account-scoped interface for timed limit requests and original-handle observation. Callers prepare detached immutable JSON, review the exact method/path/body, and choose when to send. There is no automatic write replay.
## Development

Python 3.11+; the sole runtime dependency is pinned `aiohttp==3.14.4`.

```sh
python -m pip install '.[dev]'
python -m mypy
python -m pytest -q
python -m build --no-isolation
```

## License

Apache-2.0. See [LICENSE](LICENSE).
