# Reproducing the checks

Recorded Linux environment: Python 3.13.5, NumPy 2.3.5. The core uses the Python standard library; NumPy is optional. To reproduce the recorded optional acceleration environment, install the exact NumPy version in a separate virtual environment.

```sh
python -m pip install -r requirements-reproduction.txt
python -m unittest discover -s tests
```

The original supported optional dependency range remains in requirements-accelerated.txt. This is a version record, not a platform-independent binary lockfile. Historical physical experiments and performance measurements are not repeated by this procedure.
