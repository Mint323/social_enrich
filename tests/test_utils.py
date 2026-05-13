import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from _utils import clean_username, clean_username_list, redact_token, utcnow_iso


class TestCleanUsername:
    def test_normal(self):
        assert clean_username("elonmusk") == "elonmusk"

    def test_strip_at(self):
        assert clean_username("@elonmusk") == "elonmusk"

    def test_strip_whitespace(self):
        assert clean_username("  elonmusk  ") == "elonmusk"

    def test_non_string(self):
        assert clean_username(None) == ""
        assert clean_username(123) == ""

    def test_empty(self):
        assert clean_username("") == ""
        assert clean_username("@") == ""

    def test_too_long(self):
        assert clean_username("a" * 65) == ""
        assert clean_username("a" * 64) == "a" * 64

    def test_invalid_chars(self):
        assert clean_username("user name") == ""
        assert clean_username("user/name") == ""
        assert clean_username("user<script>") == ""

    def test_valid_special_chars(self):
        assert clean_username("user.name") == "user.name"
        assert clean_username("user-name") == "user-name"
        assert clean_username("user_name") == "user_name"


class TestCleanUsernameList:
    def test_basic(self):
        assert clean_username_list(["@a", "b", "", None]) == ["a", "b"]

    def test_empty(self):
        assert clean_username_list([]) == []


class TestRedactToken:
    def test_redact(self):
        assert redact_token("token=abc123&url=x") == "token=***&url=x"

    def test_empty(self):
        assert redact_token("") == ""
        assert redact_token(None) is None

    def test_no_token(self):
        assert redact_token("hello world") == "hello world"

    def test_multiple(self):
        text = "token=aaa&token=bbb"
        assert "aaa" not in redact_token(text)
        assert "bbb" not in redact_token(text)


class TestUtcnowIso:
    def test_format(self):
        result = utcnow_iso()
        assert "T" in result
        assert "+00:00" in result
