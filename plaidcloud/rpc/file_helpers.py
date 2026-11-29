#!/usr/bin/env python
# coding=utf-8
"""
Useful functions for working with files.
"""

import os
import ctypes
import errno
import stat
import threading
import tempfile

__author__ = 'Paul Morel'
__copyright__ = 'Copyright 2010-2023, Tartan Solutions, Inc'
__credits__ = ['Paul Morel']
__license__ = 'Apache 2.0'
__maintainer__ = 'Paul Morel'
__email__ = 'paul.morel@tartansolutions.com'


def makedirs(path):
    """os.makedirs, but do nothing if the dirs already exist.

    Args:
        path (str): The path to create
    """
    try:
        os.makedirs(path)
    except OSError as e:
        if e.errno == errno.EEXIST:
            # Ignore "file already exists" errors
            pass
        else:
            # But not other OSErrors
            raise


_fallback_download_folder = None
_fallback_lock = threading.Lock()


def private_download_folder():
    """The per-user folder for streamed downloads, created 0700 if missing.

    A fixed shared path like /tmp/plaid/download lets another local user pre-create it (or swap in a symlink) and
    capture or redirect the files written there, so the name carries the uid and an existing folder is refused
    unless it is a real directory owned by this user with no group or other access.

    If the path was pre-created by someone else (or is not a private directory), a fresh mkdtemp folder, private
    by construction, is used instead, so a hostile neighbour cannot make this unusable.

    Returns:
        str: The path of the folder
    """
    global _fallback_download_folder
    if os.name != 'posix':
        path = os.path.join(tempfile.gettempdir(), 'plaid', 'download')
        os.makedirs(path, exist_ok=True)
        return path

    path = os.path.join(tempfile.gettempdir(), f'plaid-download-{os.geteuid()}')
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    info = os.lstat(path)
    if stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077:
        return path
    with _fallback_lock:
        if _fallback_download_folder is None:
            _fallback_download_folder = tempfile.mkdtemp(prefix='plaid-download-')
        return _fallback_download_folder


def set_windows_hidden(path):  # pragma: no cover
    """Set hidden flag on file using FILE_ATTRIBUTE_HIDDEN=0x2 according to
    http://msdn.microsoft.com/en-us/library/windows/desktop/aa365535.aspx

    If you're tempted to do this in UNIX, you probably just want to write a
    filename starting with a '.'

    Args:
        path (str): The path of the file to set the `hidden` attribute on

    Returns:
        int: The return code sent by the OS
    """
    FILE_ATTRIBUTES_HIDDEN = 0x2

    # API call requirements: Unicode, proper Windows backslashes
    windows_path = str(path.replace('/', '\\'))

    return_code = ctypes.windll.kernel32.SetFileAttributesW(
        windows_path, FILE_ATTRIBUTES_HIDDEN)

    return return_code
