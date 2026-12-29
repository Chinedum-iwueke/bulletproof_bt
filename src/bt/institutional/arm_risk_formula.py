"""Linux-only arithmetic child. No model text is compiled to executable code."""

import ast
import ctypes
import json
import math
import operator
import resource
import sys
from decimal import Decimal, localcontext


def isolate():
    # Load Python codecs before revoking filesystem access.
    ast.parse("x", mode="eval")
    resource.setrlimit(resource.RLIMIT_CPU, (2, 2))
    resource.setrlimit(resource.RLIMIT_AS, (96 * 1024**2,) * 2)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_rule_add.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_int,
        ctypes.c_uint,
    ]
    lib.seccomp_load.argtypes = [ctypes.c_void_p]
    ctx = lib.seccomp_init(0x00050001)  # EPERM by default
    if not ctx:
        raise RuntimeError("No isolation")
    for name in "read write close exit exit_group brk mmap munmap mremap mprotect madvise futex rt_sigreturn rt_sigaction rt_sigprocmask clock_gettime getpid".split():
        nr = lib.seccomp_syscall_resolve_name(name.encode())
        if nr < 0 or lib.seccomp_rule_add(ctx, 0x7FFF0000, nr, 0):
            raise RuntimeError("Cannot install calculator filter")
    if lib.seccomp_load(ctx):
        raise RuntimeError("Cannot activate calculator filter")


OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
}
FUNCTIONS = {"min": min, "max": max, "abs": abs}


def arithmetic(node, x, y):
    if (
        isinstance(node, ast.Constant)
        and type(node.value) is int
        and abs(node.value) <= 1000000
    ):
        return Decimal(node.value)
    if isinstance(node, ast.Name) and node.id in ("x", "y"):
        return x if node.id == "x" else y
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        return -arithmetic(node.operand, x, y)
    if isinstance(node, ast.BinOp) and type(node.op) in OPS:
        return OPS[type(node.op)](
            arithmetic(node.left, x, y), arithmetic(node.right, x, y)
        )
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in FUNCTIONS
        and not node.keywords
        and len(node.args) == (1 if node.func.id == "abs" else 2)
    ):
        return FUNCTIONS[node.func.id](*(arithmetic(a, x, y) for a in node.args))
    raise ValueError("Unsupported expression")


def summarize(expression, rows):
    if (
        not 1 <= len(expression) <= 160
        or not expression.isascii()
        or not 1 <= len(rows) <= 10000
    ):
        raise ValueError("Out of bounds")
    root = ast.parse(expression, mode="eval")
    if sum(1 for _ in ast.walk(root)) > 48:
        raise ValueError("Complexity limit")
    with localcontext() as ctx:
        ctx.prec = 36
        values = sorted(arithmetic(root.body, Decimal(x), Decimal(y)) for x, y in rows)
        if max(abs(values[0]), abs(values[-1])) > 10**12:
            raise ValueError("Magnitude limit")
        n = len(rows)
        tail = math.ceil(n / 20)

        def show(v):
            return format(v, ".6f")

        return dict(
            observations=n,
            mean=show(sum(values) / n),
            minimum=show(values[0]),
            maximum=show(values[-1]),
            lower_tail_mean=show(sum(values[:tail]) / tail),
            negative=sum(v < 0 for v in values),
        )


if __name__ == "__main__":
    isolate()
    try:
        result = summarize(**json.loads(sys.stdin.buffer.read(524288)))
    except (TypeError, ValueError, ArithmeticError, SyntaxError, RecursionError):
        result = {"error": "invalid_expression"}
    print(json.dumps(result, allow_nan=False))
