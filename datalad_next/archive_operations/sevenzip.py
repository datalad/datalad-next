"""Handler for any archive type supported by the 7-Zip executable"""

from __future__ import annotations

import os
import shutil
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass
from functools import cached_property
from pathlib import (
    Path,
    PurePosixPath,
)
from tempfile import TemporaryFile
from typing import (
    Dict,
    Generator,
    IO,
)

from datalad_next.config import ConfigManager
from datalad_next.exceptions import CommandError
from datalad_next.iter_collections import (
    FileSystemItem,
    FileSystemItemType,
)
from .base import ArchiveOperations


@dataclass
class SevenZipItem(FileSystemItem):
    name: str

    @cached_property
    def path(self) -> PurePosixPath:
        """Returns the item name as a ``PurePosixPath`` instance"""
        return PurePosixPath(self.name)


class SevenZipArchiveOperations(ArchiveOperations):
    """Handler for an archive on a local file system, read via 7-Zip

    This handler supports any archive format the available 7-Zip executable
    can read (7z, RAR, CAB, ISO, ...). The format is detected by 7-Zip.
    The first executable found among ``7zz``, ``7z``, and ``7za`` is used.

    Any methods that take an archive item/member name as an argument
    accept a POSIX path string, or any `PurePosixPath` instance.
    """
    def __init__(self, location: Path, *, cfg: ConfigManager | None = None):
        """
        Parameters
        ----------
        location: Path
          Archive location
        cfg: ConfigManager, optional
          A config manager instance that is consulted for any supported
          configuration items
        """
        super().__init__(location, cfg=cfg)
        self._members: Dict[str, SevenZipItem] | None = None

    @cached_property
    def executable(self) -> str:
        """Path of the 7-Zip executable"""
        for name in ('7zz', '7z', '7za'):
            exe = shutil.which(name)
            if exe:
                return exe
        raise RuntimeError('No 7-Zip executable (7zz, 7z, 7za) found')

    @property
    def members(self) -> Dict[str, SevenZipItem]:
        """Mapping of POSIX member names to items, read on first access"""
        if self._members is None:
            self._members = {i.name: i for i in self._list()}
        return self._members

    def close(self) -> None:
        """Discards the cached archive member listing"""
        self._members = None

    @contextmanager
    def open(self, item: str | PurePosixPath) -> Generator[IO, None, None]:
        """Get a file-like to read an archive item

        The item is extracted by a 7-Zip process that writes to the
        returned file-like. The item content must be read completely.
        Closing the file-like early terminates the process, and leads
        to a ``CommandError``.

        Raises
        ------
        KeyError
          If no item with the name `item` can be found in the archive
        CommandError
          If 7-Zip fails to extract the item
        """
        name = _anyid2membername(item)
        # 7-Zip reports success with no output for a non-existing member
        if name not in self.members:
            raise KeyError(name)
        cmd = [
            self.executable, 'x', '-so', '-spd', '-bd', '-sccUTF-8',
            '--', str(self._location), name,
        ]
        # use a file for stderr, a pipe could fill up and block 7-Zip
        with TemporaryFile() as stderr:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=stderr,
            )
            assert proc.stdout is not None
            try:
                yield proc.stdout
            finally:
                proc.stdout.close()
                returncode = proc.wait()
            if returncode != 0:
                stderr.seek(0)
                raise CommandError(
                    cmd=cmd,
                    code=returncode,
                    stderr=stderr.read().decode(errors='replace'),
                )

    def __contains__(self, item: str | PurePosixPath) -> bool:
        return _anyid2membername(item) in self.members

    def __iter__(self) -> Generator[SevenZipItem, None, None]:
        yield from self.members.values()

    def _list(self) -> Generator[SevenZipItem, None, None]:
        cmd = [
            self.executable, 'l', '-slt', '-ba', '-sccUTF-8',
            '--', str(self._location),
        ]
        res = subprocess.run(
            cmd, stdin=subprocess.DEVNULL, capture_output=True)
        if res.returncode != 0:
            raise CommandError(
                cmd=cmd,
                code=res.returncode,
                stdout=res.stdout,
                stderr=res.stderr,
            )
        # the listing has one `key = value` block per member, each block
        # starts with the `Path` key
        props: Dict[str, str] = {}
        for line in res.stdout.decode('utf-8', errors='surrogateescape') \
                .splitlines():
            key, sep, value = line.partition(' = ')
            if not sep:
                continue
            if key == 'Path' and props:
                yield _props2item(props)
                props = {}
            props[key] = value
        if props:
            yield _props2item(props)


def _props2item(props: Dict[str, str]) -> SevenZipItem:
    # 7-Zip reports native paths
    name = props['Path'].replace(os.sep, '/')
    link_target = props.get('Symbolic Link') or None
    if link_target:
        itype = FileSystemItemType.symlink
    # depending on the format, directories are flagged by either property
    elif props.get('Folder') == '+' \
            or props.get('Attributes', '').startswith('D'):
        itype = FileSystemItemType.directory
    else:
        itype = FileSystemItemType.file
    return SevenZipItem(
        name=name,
        type=itype,
        size=int(props.get('Size') or 0),
        link_target=link_target,
    )


def _anyid2membername(item_id: str | PurePosixPath) -> str:
    if isinstance(item_id, PurePosixPath):
        return item_id.as_posix()
    else:
        return item_id
