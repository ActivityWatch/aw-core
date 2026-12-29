import os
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
    assert (
        path.read_bytes()
        .replace(b"\r\n", b"\n")
        .endswith('[section]\n#somestring = "Économie & Hälsa"'.encode())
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


def config_file() -> Path:
    return Path(config_dir) / f"{appname}.toml"


def test_new_file_says_how_to_change_a_setting():
    load_config_toml(appname, default_config_str)
    text = config_file().read_text()
    assert text.startswith("# ")
    assert "remove the #" in text

    # Doing what it says works, for every setting in the file
    config_file().write_text(text.replace("#somevalue = 12.3", "somevalue = 600"))
    config = load_config_toml(appname, default_config_str)
    assert config[section]["somevalue"] == 600
    assert config[section]["somestring"] == "Hello World!"


def test_comments_in_the_defaults_get_no_second_hash():
    load_config_toml(appname, '[section]\n# api_key = ""\nport = 5600')
    text = config_file().read_text()
    assert text.endswith('[section]\n# api_key = ""\n#port = 5600')


def test_old_file_that_sets_nothing_gets_the_explanation_once():
    # Written by an older version, then changed without removing the #
    old = "[section]\n#somevalue = 600\n\n[section.auth]\n"
    config_file().write_text(old)
    config = load_config_toml(appname, default_config_str)
    assert config[section]["somevalue"] == 12.3

    text = config_file().read_text()
    assert "remove the #" in text
    assert text.endswith(old)

    load_config_toml(appname, default_config_str)
    assert config_file().read_text() == text
    assert [f.name for f in Path(config_dir).iterdir()] == [f"{appname}.toml"]


def test_old_file_loses_the_second_hash():
    # An older version put a # in front of comments in the defaults, too
    config_file().write_text('[section]\n## api_key = ""\n#port = 5600\n')
    load_config_toml(appname, "[section]\nport = 5600")
    text = config_file().read_text()
    assert text.endswith('[section]\n# api_key = ""\n#port = 5600\n')

    # Doing what the explanation says works
    config_file().write_text(text.replace('# api_key = ""', 'api_key = "x"'))
    assert load_config_toml(appname, "")["section"]["api_key"] == "x"


def test_explanation_goes_before_the_mark_and_in_utf8():
    # A BOM'd file that sets nothing: the mark must not end up in the middle,
    # and an accent in a comment must survive being rewritten on Windows
    old = '[section]\n#somestring = "Économie"\n'
    config_file().write_bytes(b"\xef\xbb\xbf" + old.encode())
    load_config_toml(appname, default_config_str)
    saved = config_file().read_bytes().replace(b"\r\n", b"\n")
    assert b"remove the #" in saved
    assert b"\xef\xbb\xbf" not in saved
    assert saved.endswith(old.encode())


@pytest.mark.parametrize("text", ["", "[section]\nsomevalue = 600\n#other = 1\n"])
def test_file_with_settings_or_empty_is_left_alone(text):
    config_file().write_text(text)
    load_config_toml(appname, default_config_str)
    assert config_file().read_text() == text


def test_write_protected_file_is_left_alone():
    old = "[section]\n#somevalue = 600\n"
    config_file().write_text(old)
    config_file().chmod(0o444)
    try:
        config = load_config_toml(appname, default_config_str)
        assert config[section]["somevalue"] == 12.3
        assert config_file().read_text() == old
    finally:
        config_file().chmod(0o644)


def test_file_of_another_owner_is_left_alone(monkeypatch):
    old = "[section]\n#somevalue = 600\n"
    config_file().write_text(old)
    real_stat = os.stat

    def stat_with_other_owner(path, *args, **kwargs):
        result = real_stat(path, *args, **kwargs)
        if str(path).endswith(".tmp"):
            fields = list(result)
            fields[4] += 1  # st_uid
            return os.stat_result(fields)
        return result

    monkeypatch.setattr("aw_core.config.os.stat", stat_with_other_owner)
    load_config_toml(appname, default_config_str)
    monkeypatch.undo()
    assert config_file().read_text() == old
    assert [f.name for f in Path(config_dir).iterdir()] == [f"{appname}.toml"]


def test_setting_saved_while_loading_is_kept(monkeypatch):
    saved = "[section]\nsomevalue = 600\n"
    config_file().write_text("[section]\n#somevalue = 600\n")

    # copymode() is the last step before the file is looked at again
    monkeypatch.setattr(
        "aw_core.config.shutil.copymode",
        lambda *args: config_file().write_text(saved),
    )
    load_config_toml(appname, default_config_str)
    assert config_file().read_text() == saved
    assert [f.name for f in Path(config_dir).iterdir()] == [f"{appname}.toml"]


def test_file_that_cannot_be_changed_still_loads(monkeypatch):
    def refuse(*args):
        raise PermissionError("read-only")

    old = "[section]\n#somevalue = 600\n"
    config_file().write_text(old)
    monkeypatch.setattr("aw_core.config.os.replace", refuse)
    config = load_config_toml(appname, default_config_str)
    assert config[section]["somevalue"] == 12.3
    assert config_file().read_text() == old
    assert [f.name for f in Path(config_dir).iterdir()] == [f"{appname}.toml"]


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
