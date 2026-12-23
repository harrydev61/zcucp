"""Thin zero-copy Python wrapper for libzcucp."""

import ctypes

class UcpByteView(ctypes.Structure):
    _fields_ = [
        ("ptr", ctypes.POINTER(ctypes.c_uint8)),
        ("len", ctypes.c_size_t),
    ]
