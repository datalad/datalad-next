"""Type ENUMs"""

from enum import Enum


class ArchiveType(Enum):
    """Enumeration of archive types

    Each one should have an associated ArchiveOperations handler.
    """
    # TODO the values could also be handler classes ...
    tar = 'tar'
    zip = 'zip'
    # all types below are handled by the 7-Zip executable
    sevenzip = '7z'
    ar = 'ar'
    arj = 'arj'
    cab = 'cab'
    chm = 'chm'
    cpio = 'cpio'
    dmg = 'dmg'
    iso = 'iso'
    lzh = 'lzh'
    rar = 'rar'
    squashfs = 'squashfs'
    udf = 'udf'
    wim = 'wim'
    xar = 'xar'
