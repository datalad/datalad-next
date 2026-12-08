from __future__ import annotations

import pytest

from ..replace_ora_remote import (
    canonify_url,
    de_canonify_url,
)


@pytest.mark.parametrize("scheme", ['ria+file', 'file'])
def test_canonify(scheme, monkeypatch):
    url_uncanonified = scheme + '://C:/a/b/c'
    url_canonified = scheme + ':///C:/a/b/c'

    monkeypatch.setattr(
        'datalad_next.patches.replace_ora_remote.on_windows',
        True,
    )
    assert canonify_url(url_canonified) == url_canonified
    assert canonify_url(url_uncanonified) == url_canonified

    monkeypatch.setattr(
        'datalad_next.patches.replace_ora_remote.on_windows',
        False,
    )
    assert canonify_url(url_canonified) == url_canonified
    assert canonify_url(url_uncanonified) == url_uncanonified


@pytest.mark.parametrize("scheme", ['ria+file', 'file'])
def test_de_canonify(scheme, monkeypatch):
    url_uncanonified = scheme + '://C:/a/b/c'
    url_canonified = scheme + ':///C:/a/b/c'

    monkeypatch.setattr(
        'datalad_next.patches.replace_ora_remote.on_windows',
        True,
    )
    assert de_canonify_url(url_canonified) == url_uncanonified
    assert de_canonify_url(url_uncanonified) == url_uncanonified

    monkeypatch.setattr(
        'datalad_next.patches.replace_ora_remote.on_windows',
        False,
    )
    assert de_canonify_url(url_canonified) == url_canonified
    assert de_canonify_url(url_uncanonified) == url_uncanonified


def test_close_io_without_close_method():
    # only SSHRemoteIO has a `close()`; LocalIO and HTTPRemoteIO do not
    from datalad.distributed.ora_remote import LocalIO

    from ..replace_ora_remote import ORARemote

    class _Closable:
        closed = False

        def close(self):
            self.closed = True

    remote = ORARemote.__new__(ORARemote)
    remote._io = LocalIO()
    remote._push_io = closable = _Closable()
    remote.close()
    assert remote._io is None
    assert remote._push_io is None
    assert closable.closed
