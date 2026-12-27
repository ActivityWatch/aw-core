import shutil
from configparser import ConfigParser
from pathlib import Path

import deprecation
import pytest
from aw_core import dirs
from aw_core.config import (
    load_config,
    load_config_toml,
    save_config,
    save_config_toml,
)

appname = "aw-core-test"
section = "section"
config_dir = dirs.get_config_dir(appname)

default_config_str = f"""# A default config file, with comments!
[{section}]
somestring = "Hello World!"    # A comment
somevalue = 12.3               # Another comment
somearray = ["asd", 123]"""


@pytest.fixture(autouse=True)
def clean_config():
    # Remove test config file if it already exists
    shutil.rmtree(config_dir, ignore_errors=True)

    # Rerun get_config dir to create config directory
    dirs.get_config_dir(appname)

    yield

    # Remove test config file if it already exists
    shutil.rmtree(config_dir)


def test_create():
    appname = "aw-core-test"
    config_dir = dirs.get_config_dir(appname)
    assert Path(config_dir).exists()


def test_config_defaults():
    # Load non-existing config (will create a out-commented default config file)
    config = load_config_toml(appname, default_config_str)

    # Check that load_config used defaults
    assert config[section]["somestring"] == "Hello World!"
    assert config[section]["somevalue"] == 12.3
    assert config[section]["somearray"] == ["asd", 123]


def test_config_no_defaults():
    # Write defaults to file
    save_config_toml(appname, default_config_str)

    # Load written defaults without defaults
    config = load_config_toml(appname, "")
    assert config[section]["somestring"] == "Hello World!"
    assert config[section]["somevalue"] == 12.3
    assert config[section]["somearray"] == ["asd", 123]


def test_config_override():
    # Create a minimal config file with one overridden value
    config_str = """[section]
somevalue = 1000.1"""
    save_config_toml(appname, config_str)

    # Open non-default config file and verify that values are correct
    config = load_config_toml(appname, default_config_str)
    assert config[section]["somevalue"] == 1000.1


@pytest.mark.parametrize("start", [b"", b"\xef\xbb\xbf"], ids=["plain", "with BOM"])
def test_config_is_read_as_utf8(start):
    # Without encoding= this fails on Windows, and with a BOM everywhere
    content = '[section]\nsomestring = "Économie & Hälsa"'.encode()
    (Path(config_dir) / f"{appname}.toml").write_bytes(start + content)
    config = load_config_toml(appname, default_config_str)
    assert config[section]["somestring"] == "Économie & Hälsa"


def test_config_is_written_as_utf8():
    save_config_toml(appname, '[section]\nsomestring = "Économie"')
    saved = (Path(config_dir) / f"{appname}.toml").read_bytes()
    assert "Économie".encode() in saved


def test_missing_config_is_written_as_utf8():
    path = Path(config_dir) / f"{appname}.toml"
    assert not path.exists()
    defaults = '[section]\nsomestring = "Économie & Hälsa"'

    config = load_config_toml(appname, defaults)

    assert config[section]["somestring"] == "Économie & Hälsa"
    assert path.read_bytes().replace(b"\r\n", b"\n") == (
        '[section]\n#somestring = "Économie & Hälsa"'.encode()
    )
    assert (
        load_config_toml(appname, defaults)[section]["somestring"] == "Économie & Hälsa"
    )


def test_config_in_the_system_encoding_still_loads(monkeypatch):
    # An older editor on Windows may have saved the file as cp1252
    path = Path(config_dir) / f"{appname}.toml"
    path.write_bytes('[section]\nsomestring = "Économie"'.encode("cp1252"))

    def windows_open(file, mode="r", encoding="cp1252"):
        return open(file, mode, encoding=encoding)

    monkeypatch.setattr("aw_core.config.open", windows_open, raising=False)
    config = load_config_toml(appname, default_config_str)
    assert config[section]["somestring"] == "Économie"


@deprecation.fail_if_not_removed
def test_config_ini():
    # Create default config
    default_config = ConfigParser()
    default_config[section] = {"somestring": "Hello World!", "somevalue": 12.3}  # type: ignore

    # Load non-existing config (will create a default config file)
    config = load_config(appname, default_config)

    # Check that current config file is same as default config file
    assert config[section]["somestring"] == default_config[section]["somestring"]
    assert config[section].getfloat("somevalue") == default_config[section].getfloat(
        "somevalue"
    )

    # Modify and save config file
    config[section]["somevalue"] = "1000.1"
    save_config(appname, config)

    # Open non-default config file and verify that values are correct
    new_config = load_config(appname, default_config)
    assert new_config[section]["somestring"] == config[section]["somestring"]
    assert new_config[section].getfloat("somevalue") == config[section].getfloat(
        "somevalue"
    )
