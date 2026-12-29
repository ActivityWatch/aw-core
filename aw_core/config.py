import logging
import os
import re
import shutil
import stat
import tempfile
from collections.abc import Mapping
from contextlib import suppress
from typing import Union

import tomlkit
from deprecation import deprecated

from aw_core import dirs

logger = logging.getLogger(__name__)

# On top of every config file that sets nothing yet: it holds only defaults that
# are commented out, and changing one without removing the # has no effect.
_HOW_TO_CHANGE = """\
# These are the default settings, switched off by the # in front of them.
# To change one, remove the # in front of its line, change the value,
# save this file and restart ActivityWatch.

"""


def _merge(a: dict, b: dict, path=None):
    """
    Recursively merges b into a, with b taking precedence.

    From: https://stackoverflow.com/a/7205107/965332
    """
    if path is None:
        path = []
    for key in b:
        if key in a:
            if isinstance(a[key], dict) and isinstance(b[key], dict):
                _merge(a[key], b[key], path + [str(key)])
            elif a[key] == b[key]:
                pass  # same leaf value
            else:
                a[key] = b[key]
        else:
            a[key] = b[key]
    return a


def _comment_out_toml(s: str):
    # Only comment out keys, not headers, empty lines or what is a comment already
    return "\n".join(
        [
            "#" + line if line.strip() and line.strip()[0] not in "[#" else line
            for line in s.split("\n")
        ]
    )


def _read_toml_file(path: str) -> str:
    # TOML is UTF-8, but open() uses the system's encoding by default, which on
    # Windows is another one. "-sig" skips the mark that Notepad may put in front.
    try:
        with open(path, encoding="utf-8-sig") as f:
            return f.read()
    except UnicodeDecodeError:
        # Saved in the system's encoding, which was read correctly until now
        with open(path) as f:
            return f.read()


def _sets_nothing(config: Mapping) -> bool:
    return all(isinstance(v, Mapping) and _sets_nothing(v) for v in config.values())


def _add_how_to_change(path: str, config: str) -> None:
    """Put the explanation on top of a file from a version that didn't write it."""
    # Replace the file in one step: several modules load aw-client.toml at once,
    # and none may find it half-written. realpath() keeps a symlink a symlink.
    path = os.path.realpath(path)
    tmp_path = None
    try:
        old = os.stat(path)
        # Not os.access(): it lets root write to every file
        if not old.st_mode & stat.S_IWUSR:
            return
        fd, tmp_path = tempfile.mkstemp(dir=os.path.dirname(path), suffix=".tmp")
        with open(fd, "w", encoding="utf-8") as f:
            # Older versions wrote "## api_key": without one # it was still a comment
            f.write(_HOW_TO_CHANGE + re.sub(r"^##", "#", config, flags=re.MULTILINE))
        new = os.stat(tmp_path)
        if (new.st_uid, new.st_gid) != (old.st_uid, old.st_gid):
            return  # e.g. run with sudo: the user could no longer save the file
        shutil.copymode(path, tmp_path)
        unchanged = _read_toml_file(path) == config
        if unchanged:  # else somebody saved a setting since we read the file
            os.replace(tmp_path, path)
    except OSError as e:
        # The settings are loaded already, so this is no problem
        logger.debug(f"Could not add the explanation to {path}: {e}")
    finally:
        if tmp_path:
            with suppress(OSError):
                os.remove(tmp_path)


def load_config_toml(
    appname: str, default_config: str
) -> Union[dict, tomlkit.container.Container]:
    config_dir = dirs.get_config_dir(appname)
    config_file_path = os.path.join(config_dir, f"{appname}.toml")

    # Run early to ensure input is valid toml before writing
    default_config_toml = tomlkit.parse(default_config)

    # Override defaults from existing config file
    if os.path.isfile(config_file_path):
        config = _read_toml_file(config_file_path)
        config_toml = tomlkit.parse(config)
        if (
            config.strip()
            and _sets_nothing(config_toml)
            and not config.startswith(_HOW_TO_CHANGE)
        ):
            _add_how_to_change(config_file_path, config)
    else:
        # If file doesn't exist, write with commented-out default config
        with open(config_file_path, "w", encoding="utf-8") as f:
            f.write(_HOW_TO_CHANGE + _comment_out_toml(default_config))
        config_toml = dict()

    config = _merge(default_config_toml, config_toml)

    return config


def save_config_toml(appname: str, config: str) -> None:
    # Check that passed config string is valid toml
    assert tomlkit.parse(config)

    config_dir = dirs.get_config_dir(appname)
    config_file_path = os.path.join(config_dir, f"{appname}.toml")

    with open(config_file_path, "w", encoding="utf-8") as f:
        f.write(config)


@deprecated(
    details="Use the load_config_toml function instead",
    deprecated_in="0.5.3",
)
def load_config(appname, default_config):
    """
    Take the defaults, and if a config file exists, use the settings specified
    there as overrides for their respective defaults.
    """
    config = default_config

    config_dir = dirs.get_config_dir(appname)
    config_file_path = os.path.join(config_dir, f"{appname}.toml")

    # Override defaults from existing config file
    if os.path.isfile(config_file_path):
        with open(config_file_path) as f:
            config.read_file(f)

    # Overwrite current config file (necessary in case new default would be added)
    save_config(appname, config)

    return config


@deprecated(
    details="Use the save_config_toml function instead",
    deprecated_in="0.5.3",
)
def save_config(appname, config):
    config_dir = dirs.get_config_dir(appname)
    config_file_path = os.path.join(config_dir, f"{appname}.ini")
    with open(config_file_path, "w") as f:
        config.write(f)
        # Flush and fsync to lower risk of corrupted files
        f.flush()
        os.fsync(f.fileno())
