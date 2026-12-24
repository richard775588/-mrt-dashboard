"""Cleaning and escaping of third-party text."""
import pytest

from etl.text import clean_text, esc

HOSTILE = "A\n\n[mdlink](https://evil.example/md) ![t](http://evil.example/x.png)\n\n<img src=x onerror=alert(1)>"


def test_clean_text_removes_markup_newlines_and_control_characters():
    out = clean_text(HOSTILE)
    assert "\n" not in out and "<" not in out and ">" not in out
    assert clean_text("a\x00b\tc\r\nd") == "a b c d"
    assert clean_text("<a href='https://evil.example'>S</a>") == "a href='https://evil.example'S/a"
    assert clean_text(None) == "" and clean_text(12) == "12"
    assert len(clean_text("x" * 500)) == 80 and len(clean_text("x" * 500, 20)) == 20


def test_clean_text_keeps_ordinary_names():
    for name in ["捷運市政府站(1號出口)", "台北101/世貿", "大安區", "藍5", "R&D Center"]:
        assert clean_text(name) == name


def test_esc_neutralises_html_and_markdown():
    out = esc(HOSTILE)
    assert "\n" not in out                       # a blank line would end the HTML block
    for raw in ["<", ">", "[", "]", "(", ")", "!", "*", "_", "`", '"', "'"]:
        assert raw not in out, raw
    assert "&#91;mdlink&#93;&#40;https&#58;//evil.example/md&#41;" in out
    assert "&#60;img" in out


@pytest.mark.parametrize("raw", ["$x^2$", ":red[x]", "**b**", "a|b", "# h", "~~s~~", "\\[x\\]", "a & b"])
def test_esc_leaves_no_active_markdown(raw):
    out = esc(raw)
    assert not any(ch in out.replace("&#", "").replace(";", "") for ch in "$:[]*|~\\")
    assert "&" not in out.replace("&#", "")


def test_esc_keeps_plain_text_readable():
    assert esc("捷運市政府站") == "捷運市政府站"
    assert esc("31 良好（松山 測站）") == "31 良好（松山 測站）"
    assert esc(5) == "5"
