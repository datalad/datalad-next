from __future__ import annotations

from pathlib import PurePosixPath
import shutil
import subprocess

import pytest

from datalad_next.exceptions import CommandError
from datalad_next.iter_collections import FileSystemItemType

from ..sevenzip import SevenZipArchiveOperations


def _get_7z_exe() -> str | None:
    for name in ('7zz', '7z', '7za'):
        exe = shutil.which(name)
        if exe:
            return exe
    return None


# members of the sample archive, with their content (None for directories)
sample_members = {
    'test-archive': None,
    'test-archive/subdir': None,
    'test-archive/onetwothree.txt': b'123\n',
    # a name with chars that 7-Zip would otherwise interpret as wildcards
    'test-archive/subdir/one two [1].txt': b'some content\n',
}


@pytest.fixture(scope='session')
def sample_7z(tmp_path_factory):
    exe = _get_7z_exe()
    if exe is None:
        pytest.skip('no 7-Zip executable found')
    wdir = tmp_path_factory.mktemp('sevenzip')
    for name, content in sample_members.items():
        path = wdir / PurePosixPath(name)
        if content is None:
            path.mkdir()
        else:
            path.write_bytes(content)
    archive = wdir / 'sample.7z'
    subprocess.run(
        [exe, 'a', '-bd', str(archive), 'test-archive'],
        cwd=wdir,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    return archive


def test_7zarchive_open(sample_7z):
    with SevenZipArchiveOperations(sample_7z) as archive_ops:
        for name, content in sample_members.items():
            if content is None:
                continue
            for member in (name, PurePosixPath(name)):
                with archive_ops.open(member) as fp:
                    assert fp.read() == content
        with pytest.raises(KeyError):
            with archive_ops.open('test-archive/bogus'):
                pass


def test_7zarchive_contain(sample_7z):
    with SevenZipArchiveOperations(sample_7z) as archive_ops:
        assert 'test-archive/onetwothree.txt' in archive_ops
        assert PurePosixPath('test-archive/onetwothree.txt') in archive_ops
        assert 'bogus' not in archive_ops


def test_7zarchive_iterator(sample_7z):
    with SevenZipArchiveOperations(sample_7z) as archive_ops:
        items = {item.name: item for item in archive_ops}
    assert set(items) == set(sample_members)
    for name, content in sample_members.items():
        item = items[name]
        assert item.path == PurePosixPath(name)
        if content is None:
            assert item.type == FileSystemItemType.directory
        else:
            assert item.type == FileSystemItemType.file
            assert item.size == len(content)


def test_7zarchive_broken(tmp_path):
    if _get_7z_exe() is None:
        pytest.skip('no 7-Zip executable found')
    notanarchive = tmp_path / 'some.7z'
    notanarchive.write_text('nothing to see here')
    with pytest.raises(CommandError):
        'any' in SevenZipArchiveOperations(notanarchive)
