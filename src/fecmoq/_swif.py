from __future__ import annotations

import ctypes
import ctypes.util
import functools
import os
from pathlib import Path


@functools.lru_cache(maxsize=1)
def swif_lib():
    cmd = "make -C native all"
    env_path = os.environ.get("FECMOQ_SWIF_LIB", "").strip()
    candidates: list[str] = []
    if env_path:
        candidates.append(env_path)
    pkg_dir = Path(__file__).resolve().parent
    candidates.append(str(pkg_dir / "libfecmoq_swif.so"))
    candidates.append(str(pkg_dir.parent.parent / "native" / "libfecmoq_swif.so"))
    found = ctypes.util.find_library("fecmoq_swif")
    if found:
        candidates.append(found)
    last_error: OSError | None = None
    for path in candidates:
        try:
            lib = ctypes.CDLL(path)
            break
        except OSError as e:
            last_error = e
    else:
        raise RuntimeError(f"SWIF shim not found. Build it with: {cmd}") from last_error

    u8p = ctypes.POINTER(ctypes.c_ubyte)
    u32p = ctypes.POINTER(ctypes.c_uint32)
    lib.fecmoq_swif_coefs.argtypes = [ctypes.c_uint32, ctypes.c_uint32, u8p]
    lib.fecmoq_swif_coefs.restype = ctypes.c_int
    lib.fecmoq_swif_encode.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_uint32, u8p, u8p]
    lib.fecmoq_swif_encode.restype = ctypes.c_int
    lib.fecmoq_swif_decode.argtypes = [
        ctypes.c_uint32, ctypes.c_uint32, u8p, u8p, ctypes.c_uint32, u32p, u8p, u8p, u8p
    ]
    lib.fecmoq_swif_decode.restype = ctypes.c_int
    return lib
