"""Cleaning of text that comes from outside (APIs, the browser).

Names from third parties end up in three kinds of output: HTML passed to
``st.markdown(..., unsafe_allow_html=True)``, Markdown, and Plotly labels
(Plotly renders a few HTML tags such as ``<a>``).  Two layers:

* ``clean_text`` when data enters the app (parsers, loaders): no angle
  brackets, no control characters or line breaks, bounded length.
* ``esc`` at the point where a value is put into HTML/Markdown: every
  character that HTML or Markdown gives a meaning to becomes a numeric
  entity, so the browser shows it literally.
"""

_ENTITY_CHARS = "&<>\"'[]()*_`!#~|$:\\{}=+-"
_ENTITIES = {ord(c): f"&#{ord(c)};" for c in _ENTITY_CHARS}


def clean_text(value, max_len=80):
    """Plain single-line text: no ``<``/``>``, control characters or newlines."""
    if value is None:
        return ""
    text = "".join(ch if ch.isprintable() else " " for ch in str(value))
    text = text.replace("<", "").replace(">", "")
    return " ".join(text.split())[:max_len]


def esc(value):
    """Escape a value for use inside HTML that Streamlit parses as Markdown.

    Whitespace is collapsed first: a blank line would end the HTML block and
    let the rest be parsed as Markdown (links, images).
    """
    return " ".join(str(value).split()).translate(_ENTITIES)
