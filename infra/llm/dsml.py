"""Strip DeepSeek DSML tool-call markup out of assistant content.

The model's native tool syntax is delimited by U+FF5C (FULLWIDTH VERTICAL LINE),
not ASCII '|'. On screen a token like <U+FF5C>DSML<U+FF5C>tool_calls> renders as
"<|<tool_calls>", which is why an ASCII search for "DSML" never matches and why
Open WebUI - which has no DSML awareness at all - prints the block verbatim.

The structured ``tool_calls`` object still arrives alongside this narration, so
the call executes either way; this filter only removes the text an OpenAI-shaped
client would otherwise show as the answer.

Usage: one stripper per response stream, ``feed()`` every content delta in
order, ``feed("")`` at the end to drop any unfinished block.
"""
import re

BAR = "\uff5c"                       # FULLWIDTH VERTICAL LINE
TAG = "<" + BAR + "DSML" + BAR       # opener of every DSML token

# The block that wraps a call, and the individual tags inside it.
# Openers carry no slash, closers require one: '<|DSML| calls>' vs '</|DSML| calls>'.
# Getting this wrong makes the opener act as its own closer and leaks the body.
_OPEN = re.compile(r"<" + BAR + r"DSML" + BAR + r"\s*(?:tool_calls|calls)\b[^>]*>")
_CLOSE = re.compile(r"</" + BAR + r"DSML" + BAR + r"\s*(?:tool_calls|calls)\b\s*>")
_ANYTAG = re.compile(r"</?" + BAR + r"DSML" + BAR + r"[^>]*>")

_NAMES = ("tool_calls", "calls", "invoke", "parameter")
_LEADS = (TAG, "</" + BAR + "DSML" + BAR)


def _is_partial_marker(text):
    """True when text is an unfinished start of any DSML marker.

    Fed one character at a time, an opener arrives as '<', '<|', '<|DSML',
    '<|DSML|', '<|DSML| ', '<|DSML| c' ... so the hold has to cover the space
    and a partial tag name, not just the DSML token itself.
    """
    for lead in _LEADS:
        if lead.startswith(text):
            return True
        if text.startswith(lead):
            rest = text[len(lead):].lstrip()
            if not rest:
                return True
            if any(n.startswith(rest) for n in _NAMES):
                return True
    return False


class DsmlStripper:
    """Incremental, stream-safe remover for DSML markup."""

    __slots__ = ("inside", "hold")

    def __init__(self):
        self.inside = False
        self.hold = ""

    def feed(self, text):
        data = self.hold + (text or "")
        self.hold = ""
        out = []
        guard = 0
        while data and guard < 500:
            guard += 1
            if self.inside:
                m = _CLOSE.search(data)
                if not m:
                    return "".join(out)          # still inside: drop the remainder
                data = data[m.end():]
                self.inside = False
                continue
            m = _OPEN.search(data)
            if m:
                out.append(data[:m.start()])
                data = data[m.start():]
                self.inside = True
                continue
            m = _ANYTAG.search(data)
            if m:
                out.append(data[:m.start()])
                data = data[m.end():]
                continue
            # A token split across chunks leaves an unfinished marker at the tail;
            # hold it instead of emitting half a marker.
            cut = data.rfind("<")
            if cut != -1 and _is_partial_marker(data[cut:]):
                self.hold = data[cut:]
                out.append(data[:cut])
                return "".join(out)
            out.append(data)
            data = ""
        return "".join(out)

    def flush(self):
        """End of stream: drop a block that never closed."""
        self.hold = ""
        was_inside, self.inside = self.inside, False
        return was_inside
