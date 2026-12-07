"""Minimal columnar partition file format.

Layout (little-endian)::

    magic(4s) version(u16) ncols(u16) nrows(u64)
    per column: name_len(u8) name type(u8) data_offset(u64) data_len(u64)
    data sections, one per column:
      i64: nrows * int64
      str: (nrows+1) * u32 offsets, then concatenated utf-8 bytes

A reader opens the header once, then serves row-range reads per column with a
single seek per section -- scanning a query only touches the columns it needs.
"""

import os
import struct

MAGIC = b"COLQ"
VERSION = 1
TYPE_I64 = 0
TYPE_STR = 1

_HDR = struct.Struct("<4sHHQ")
_COL_FIXED = struct.Struct("<BBQQ")  # name_len, type, data_offset, data_len


class ColWriter:
    """Buffers columns in memory and writes one partition file on close()."""

    def __init__(self, path, schema):
        """schema: list of (name, TYPE_I64|TYPE_STR)."""
        self.path = path
        self.schema = list(schema)
        self.buffers = {name: [] for name, _ in self.schema}
        self.nrows = 0

    def write_rows(self, columns):
        """columns: dict name -> list of values (all same length)."""
        n = None
        for name, _ in self.schema:
            vals = columns[name]
            if n is None:
                n = len(vals)
            elif len(vals) != n:
                raise ValueError("ragged chunk")
            self.buffers[name].extend(vals)
        self.nrows += n or 0

    def close(self):
        sections = []
        for name, typ in self.schema:
            vals = self.buffers[name]
            if typ == TYPE_I64:
                import array

                sections.append(array.array("q", vals).tobytes())
            else:
                blob = "".join(vals).encode("utf-8")
                offs = array.array("I", [0])
                for v in vals:
                    offs.append(offs[-1] + len(v.encode("utf-8")))
                sections.append(offs.tobytes() + blob)
        header_len = _HDR.size + sum(
            _COL_FIXED.size + len(name.encode()) for name, _ in self.schema
        )
        offset = header_len
        metas = []
        for (name, typ), data in zip(self.schema, sections):
            metas.append((name, typ, offset, len(data)))
            offset += len(data)
        tmp = self.path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(_HDR.pack(MAGIC, VERSION, len(self.schema), self.nrows))
            for name, typ, off, dlen in metas:
                nb = name.encode()
                f.write(_COL_FIXED.pack(len(nb), typ, off, dlen))
                f.write(nb)
            for data in sections:
                f.write(data)
        os.replace(tmp, self.path)


class ColReader:
    """Opens a partition file and serves column range reads."""

    def __init__(self, path):
        self.path = path
        self.bytes_read = 0  # cumulative bytes actually fetched from disk
        self.f = open(path, "rb")
        hdr = self._read(0, _HDR.size)
        magic, version, ncols, self.nrows = _HDR.unpack(hdr)
        if magic != MAGIC:
            raise ValueError(f"not a colq file: {path}")
        self.columns = {}  # name -> (type, offset, len)
        pos = _HDR.size
        for _ in range(ncols):
            fixed = self._read(pos, _COL_FIXED.size)
            name_len, typ, off, dlen = _COL_FIXED.unpack(fixed)
            name = self._read(pos + _COL_FIXED.size, name_len).decode()
            self.columns[name] = (typ, off, dlen)
            pos += _COL_FIXED.size + name_len

    def _read(self, offset, n):
        self.f.seek(offset)
        buf = self.f.read(n)
        if len(buf) != n:
            raise IOError(f"short read at {offset}+{n} in {self.path}")
        self.bytes_read += n
        return buf

    def file_size(self):
        return os.path.getsize(self.path)

    def read_range(self, name, start, end):
        """Return values of column `name` for rows [start, end)."""
        start = max(0, start)
        end = min(end, self.nrows)
        typ, off, dlen = self.columns[name]
        n = end - start
        if n <= 0:
            return []
        if typ == TYPE_I64:
            buf = self._read(off + start * 8, n * 8)
            return list(struct.unpack(f"<{n}q", buf))
        # str: read offsets[start..end], then the blob slice
        offs_buf = self._read(off + start * 4, (n + 1) * 4)
        offs = struct.unpack(f"<{n + 1}I", offs_buf)
        blob_start = off + (self.nrows + 1) * 4
        blob = self._read(blob_start + offs[0], offs[-1] - offs[0])
        base = offs[0]
        return [
            blob[offs[i] - base : offs[i + 1] - base].decode("utf-8")
            for i in range(n)
        ]

    def close(self):
        self.f.close()
