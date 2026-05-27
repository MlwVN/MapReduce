"""Load user-submitted mapper.py / reducer.py from source and return the callable.

=============================== SECURITY NOTE ================================
This executes arbitrary Python supplied by the user inside the worker pod. The
design doc does not address sandboxing at all — if you run this as-is on a
multi-tenant cluster you have a container escape / data-exfiltration problem.

Mitigations that should be layered in at the infra level (not in this file):

  1. Dedicated namespace per user (or at least per job) with a NetworkPolicy
     that denies all egress except to the SFS and the Manager Service.
  2. A ServiceAccount with automountServiceAccountToken: false on the worker
     pod spec. Workers must never be able to talk to the K8s API.
  3. securityContext: runAsNonRoot, runAsUser: 1000, allowPrivilegeEscalation:
     false, capabilities.drop: ["ALL"].
  4. Resource limits (cpu/memory) so a bad script can't take down the node.
  5. Ideally a sandboxed runtime such as gVisor (RuntimeClass: gvisor) or
     Kata Containers for the worker pods.

See `k8s_jobs.py::_container` for the pod-level hardening that is applied.
==============================================================================
"""
import importlib.util
import os
import tempfile
from types import ModuleType
from typing import Callable


def _load_module(source_code: str, module_name: str) -> ModuleType:
    # NamedTemporaryFile so importlib has a real path; delete on process exit.
    fd, path = tempfile.mkstemp(suffix=".py", prefix=f"{module_name}_")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(source_code)
        spec = importlib.util.spec_from_file_location(module_name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"could not build spec for {module_name}")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def load_mapper(source: str) -> Callable:
    mod = _load_module(source, "user_mapper")
    if not hasattr(mod, "map"):
        raise AttributeError(
            "mapper.py must define a top-level function `map(key, value)` that "
            "yields (key, value) tuples"
        )
    return mod.map


def load_reducer(source: str) -> Callable:
    mod = _load_module(source, "user_reducer")
    if not hasattr(mod, "reduce"):
        raise AttributeError(
            "reducer.py must define a top-level function `reduce(key, values)` "
            "that returns a value or yields (key, value) tuples"
        )
    return mod.reduce
