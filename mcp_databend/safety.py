"""SQL Safety module - Code-enforced constraints for AI SQL operations.

Session-level isolation ensures each MCP session can only modify objects
with its unique sandbox prefix: mcp_sandbox_{session_id}_

DEFENSE STRATEGY: Database-level permissions + MCP validation
1. Database user should have LIMITED permissions (only on sandbox databases)
2. MCP validates SQL as additional safety layer
3. Default DENY - only explicitly allowed patterns pass

ARCHITECTURE: Tokenized structural validation + modular rule-based system
- SQL is lexed according to Databend's lexical rules (comments, optimizer hints,
  single/double/backtick/dollar-quoted literals, stage literals)
- Multi-statement inputs and malformed SQL are rejected fail-closed
- Prefix wrappers (SETTINGS, EXPLAIN, WITH CTEs) are structurally unwrapped so
  every underlying statement and CTE body is validated
- Rules are anchored to the statement verb and checked in order, first match wins
"""

import re
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from functools import lru_cache

# Session ID: generated at server startup, constant for process lifetime
SESSION_ID = secrets.token_hex(4)
SANDBOX_PREFIX = "mcp_sandbox_"

INDEX_TYPES = frozenset({"AGGREGATING", "INVERTED", "NGRAM", "VECTOR"})

CREATE_OR_REPLACE_OBJECT_TUPLES: tuple[tuple[str, ...], ...] = (
    ("TRANSIENT", "DYNAMIC", "TABLE"),
    ("DYNAMIC", "TABLE"),
    ("FILE", "FORMAT"),
    ("NETWORK", "POLICY"),
    ("PASSWORD", "POLICY"),
    ("TABLE",),
    ("VIEW",),
    ("FUNCTION",),
    ("STAGE",),
    ("TASK",),
    ("PIPE",),
    ("STREAM",),
    ("WAREHOUSE",),
    ("SEQUENCE",),
    ("PROCEDURE",),
    ("DICTIONARY",),
)

CREATE_DROP_OBJECT_TUPLES: tuple[tuple[str, ...], ...] = (
    ("TRANSIENT", "DYNAMIC", "TABLE"),
    ("ROW", "ACCESS", "POLICY"),
    ("DYNAMIC", "TABLE"),
    ("FILE", "FORMAT"),
    ("NETWORK", "POLICY"),
    ("PASSWORD", "POLICY"),
    ("MASKING", "POLICY"),
    ("NOTIFICATION", "INTEGRATION"),
    ("WORKLOAD", "GROUP"),
    ("CATALOG",),
    ("DATABASE",),
    ("TABLE",),
    ("VIEW",),
    ("STAGE",),
    ("FUNCTION",),
    ("USER",),
    ("ROLE",),
    ("TASK",),
    ("PIPE",),
    ("STREAM",),
    ("CONNECTION",),
    ("WAREHOUSE",),
    ("SEQUENCE",),
    ("PROCEDURE",),
    ("DICTIONARY",),
    ("TAG",),
)

ALTER_OBJECT_TUPLES: tuple[tuple[str, ...], ...] = (
    ("NETWORK", "POLICY"),
    ("PASSWORD", "POLICY"),
    ("NOTIFICATION", "INTEGRATION"),
    ("WORKLOAD", "GROUP"),
    ("TABLE",),
    ("DATABASE",),
    ("VIEW",),
    ("STAGE",),
    ("USER",),
    ("ROLE",),
    ("WAREHOUSE",),
    ("FUNCTION",),
)

TAG_TARGET_OBJECT_TUPLES: tuple[tuple[str, ...], ...] = (
    ("DATABASE",),
    ("TABLE",),
    ("STAGE",),
    ("CONNECTION",),
)

GRANT_OBJECT_TUPLES: tuple[tuple[str, ...], ...] = (
    ("ROW", "ACCESS", "POLICY"),
    ("MASKING", "POLICY"),
    ("DATABASE",),
    ("WAREHOUSE",),
    ("TABLE",),
    ("STAGE",),
    ("UDF",),
    ("CONNECTION",),
    ("SEQUENCE",),
    ("PROCEDURE",),
)

EXPLAIN_OPTION_WORDS = frozenset({"VERBOSE", "LOGICAL", "OPTIMIZED", "DECORRELATED"})
EXPLAIN_KIND_WORDS = frozenset(
    {
        "AST",
        "SYNTAX",
        "PIPELINE",
        "JOIN",
        "GRAPH",
        "FRAGMENTS",
        "RAW",
        "OPTIMIZED",
        "MEMO",
        "DECORRELATED",
        "GRAPHICAL",
        "PERF",
    }
)
QUERY_CONTINUATION_WORDS = frozenset(
    {
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "FORMAT",
        "IGNORE_RESULT",
    }
)
FROM_CLAUSE_TERMINATORS = frozenset(
    {
        "WHERE",
        "GROUP",
        "HAVING",
        "WINDOW",
        "QUALIFY",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "UNION",
        "EXCEPT",
        "INTERSECT",
        "SET",
        "VALUES",
        "ON",
        "USING",
        "RETURNING",
        "FORMAT",
        "SETTINGS",
    }
)
WRITE_OR_ADMIN_VERBS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "REPLACE",
        "COPY",
        "TRUNCATE",
        "CREATE",
        "DROP",
        "ALTER",
        "GRANT",
        "REVOKE",
        "REMOVE",
        "OPTIMIZE",
        "VACUUM",
        "ANALYZE",
        "CALL",
        "EXECUTE",
        "KILL",
        "UNDROP",
        "ATTACH",
        "REFRESH",
        "PRESIGN",
        "RENAME",
        "RESUME",
        "SUSPEND",
        "SYSTEM",
        "SET",
        "UNSET",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "ABORT",
        "USE",
    }
)
FUNCTION_OVERLAP_VERBS = frozenset({"INSERT", "REPLACE", "TRUNCATE"})

# Lexical patterns aligned with Databend's query/ast/src/parser/token.rs
_WS_RE = re.compile(r"[ \t\r\n\f]+")
_LINE_COMMENT_RE = re.compile(r"--[^\n\f]*")
_HEX_STR_RE = re.compile(r"[xX]'[0-9a-fA-F]*'")
_SINGLE_QUOTE_RE = re.compile(r"'[^'\\]*(?:(?:\\.|'')[^'\\]*)*'")
_DOUBLE_QUOTE_RE = re.compile(r'"[^"\\]*(?:(?:\\.|"")[^"\\]*)*"')
_BACKTICK_RE = re.compile(r"`[^`]*(?:``[^`]*)*`")
_STAGE_RE = re.compile(r"""@(?:[^\s,`;'"()]|\\\s|\\'|\\"|\\\\)+""")
_VAR_RE = re.compile(r"\$(?:[_a-zA-Z][_$a-zA-Z0-9]*|[0-9]+)")
_HEX_NUM_RE = re.compile(r"0[xX][0-9a-fA-F]+")
_NUM_RE = re.compile(
    r"(?:[0-9]+(?:_[0-9]+)*(?:\.[0-9]*(?:[eE][+-]?[0-9]+)?)?(?:[eE][+-]?[0-9]+)?"
    r"|\.[0-9]+(?:[eE][+-]?[0-9]+)?)"
)
_SIMPLE_IDENT_RE = re.compile(r"^\w+$")


@dataclass
class SafetyResult:
    """Result of safety check."""

    allowed: bool
    reason: str = ""


@dataclass(frozen=True)
class _Token:
    """A single SQL lexical token."""

    kind: str
    value: str
    upper: str = ""


@dataclass(frozen=True)
class _ParsedSQL:
    """Tokenized and unwrapped representation of a single SQL statement."""

    valid: bool
    error_reason: str = ""
    is_empty: bool = False
    full_tokens: tuple[_Token, ...] = ()
    main_tokens: tuple[_Token, ...] = ()
    has_leading_with: bool = False
    with_ctes_read_only: bool = True
    cte_names: frozenset[str] = frozenset()


def get_session_prefix() -> str:
    """Return current session's sandbox prefix."""
    return f"{SANDBOX_PREFIX}{SESSION_ID}_"


# ============================================================================
# LEXER & STRUCTURAL PARSER
# ============================================================================


def _unescape_quoted(raw: str, quote: str) -> str:
    inner = raw[1:-1].replace(quote + quote, quote)
    if quote != "`" and "\\" in inner:
        inner = re.sub(r"\\(.)", r"\1", inner)
    return inner


def _skip_optimizer_hint(sql: str, pos: int) -> int | None:
    """Skip interior of /*+ ... */ respecting quotes and comments like Databend."""
    n = len(sql)
    while pos < n:
        ws = _WS_RE.match(sql, pos)
        if ws:
            pos = ws.end()
            continue
        lc = _LINE_COMMENT_RE.match(sql, pos)
        if lc:
            pos = lc.end()
            continue
        if sql.startswith("*/", pos):
            return pos + 2
        if sql.startswith("/*+", pos):
            nested_end = _skip_optimizer_hint(sql, pos + 3)
            if nested_end is None:
                return None
            pos = nested_end
            continue
        if sql.startswith("/*", pos):
            end = sql.find("*/", pos + 2)
            if end == -1:
                return None
            pos = end + 2
            continue
        if sql.startswith("$$", pos):
            end = sql.find("$$", pos + 2)
            if end == -1:
                return None
            pos = end + 2
            continue
        ch = sql[pos]
        if ch == "'":
            m = _SINGLE_QUOTE_RE.match(sql, pos)
            if not m:
                return None
            pos = m.end()
            continue
        if ch == '"':
            m = _DOUBLE_QUOTE_RE.match(sql, pos)
            if not m:
                return None
            pos = m.end()
            continue
        if ch == "`":
            m = _BACKTICK_RE.match(sql, pos)
            if not m:
                return None
            pos = m.end()
            continue
        pos += 1
    return None


def _tokenize_sql(sql: str) -> tuple[_Token, ...] | None:
    """Tokenize SQL matching Databend's lexer. Returns None on lexical error."""
    tokens: list[_Token] = []
    pos = 0
    n = len(sql)

    while pos < n:
        ws = _WS_RE.match(sql, pos)
        if ws:
            pos = ws.end()
            continue

        if sql.startswith("--", pos):
            lc = _LINE_COMMENT_RE.match(sql, pos)
            pos = lc.end() if lc else n
            continue

        if sql.startswith("/*+", pos):
            end = _skip_optimizer_hint(sql, pos + 3)
            if end is None:
                return None
            pos = end
            continue

        if sql.startswith("/*", pos):
            end = sql.find("*/", pos + 2)
            if end == -1:
                return None
            pos = end + 2
            continue

        if sql.startswith("*/", pos):
            # Stray comment/hint terminator outside a comment is invalid
            return None

        if sql.startswith("$$", pos):
            end = sql.find("$$", pos + 2)
            if end == -1:
                return None
            tokens.append(_Token("STRING", sql[pos : end + 2]))
            pos = end + 2
            continue

        hex_str = _HEX_STR_RE.match(sql, pos)
        if hex_str:
            tokens.append(_Token("STRING", hex_str.group(0)))
            pos = hex_str.end()
            continue

        ch = sql[pos]
        if ch == "'":
            m = _SINGLE_QUOTE_RE.match(sql, pos)
            if not m:
                return None
            tokens.append(_Token("STRING", m.group(0)))
            pos = m.end()
            continue

        if ch == '"':
            m = _DOUBLE_QUOTE_RE.match(sql, pos)
            if not m:
                return None
            tokens.append(_Token("QUOTED_IDENT", _unescape_quoted(m.group(0), '"')))
            pos = m.end()
            continue

        if ch == "`":
            m = _BACKTICK_RE.match(sql, pos)
            if not m:
                return None
            tokens.append(_Token("QUOTED_IDENT", _unescape_quoted(m.group(0), "`")))
            pos = m.end()
            continue

        if ch == "@":
            m = _STAGE_RE.match(sql, pos)
            if m:
                tokens.append(_Token("STAGE", m.group(0)[1:]))
                pos = m.end()
            else:
                tokens.append(_Token("PUNCT", "@", "@"))
                pos += 1
            continue

        if ch == "$":
            m = _VAR_RE.match(sql, pos)
            if m:
                tokens.append(_Token("VAR", m.group(0)))
                pos = m.end()
            else:
                tokens.append(_Token("PUNCT", "$", "$"))
                pos += 1
            continue

        if ch.isdigit() or (ch == "." and pos + 1 < n and sql[pos + 1].isdigit()):
            m = _HEX_NUM_RE.match(sql, pos) or _NUM_RE.match(sql, pos)
            if m:
                tokens.append(_Token("NUMBER", m.group(0)))
                pos = m.end()
                continue

        if ch == "_" or ch.isalpha():
            start = pos
            pos += 1
            while pos < n and (
                sql[pos] == "_" or sql[pos] == "$" or sql[pos].isalnum()
            ):
                pos += 1
            word = sql[start:pos]
            tokens.append(_Token("WORD", word, word.upper()))
            continue

        tokens.append(_Token("PUNCT", ch, ch))
        pos += 1

    return tuple(tokens)


def _find_matching_paren(tokens: tuple[_Token, ...], open_idx: int) -> int | None:
    """Find matching ')' for '(' at open_idx."""
    if open_idx >= len(tokens) or tokens[open_idx].kind != "PUNCT":
        return None
    if tokens[open_idx].value != "(":
        return None
    depth = 0
    for i in range(open_idx, len(tokens)):
        tok = tokens[i]
        if tok.kind == "PUNCT":
            if tok.value == "(":
                depth += 1
            elif tok.value == ")":
                depth -= 1
                if depth == 0:
                    return i
    return None


def _has_balanced_parens(tokens: tuple[_Token, ...]) -> bool:
    depth = 0
    for tok in tokens:
        if tok.kind == "PUNCT":
            if tok.value == "(":
                depth += 1
            elif tok.value == ")":
                depth -= 1
                if depth < 0:
                    return False
    return depth == 0


def _is_explain_options_group(inner: tuple[_Token, ...]) -> bool:
    if not inner:
        return False
    expect_word = True
    for tok in inner:
        if expect_word:
            if tok.kind != "WORD" or tok.upper not in EXPLAIN_OPTION_WORDS:
                return False
            expect_word = False
        else:
            if tok.kind != "PUNCT" or tok.value != ",":
                return False
            expect_word = True
    return not expect_word


def _is_query_continuation(tok: _Token) -> bool:
    return tok.kind == "WORD" and tok.upper in QUERY_CONTINUATION_WORDS


def _unwrap_prefixes(
    tokens: tuple[_Token, ...],
) -> tuple[tuple[_Token, ...] | None, str]:
    """Unwrap Databend SETTINGS(...) and EXPLAIN ... wrappers."""
    while tokens:
        first = tokens[0]
        if first.kind == "WORD" and first.upper == "SETTINGS":
            if len(tokens) < 4 or tokens[1].kind != "PUNCT" or tokens[1].value != "(":
                return None, "Malformed SQL: invalid SETTINGS clause."
            close_idx = _find_matching_paren(tokens, 1)
            if close_idx is None or close_idx + 1 >= len(tokens):
                return None, "Malformed SQL: invalid SETTINGS clause."
            tokens = tokens[close_idx + 1 :]
            continue

        if first.kind == "WORD" and first.upper == "EXPLAIN":
            idx = 1
            if idx < len(tokens) and tokens[idx].kind == "WORD":
                if tokens[idx].upper == "ANALYZE":
                    idx += 1
                    if idx < len(tokens) and tokens[idx].upper in {
                        "PARTIAL",
                        "GRAPHICAL",
                    }:
                        idx += 1
                elif tokens[idx].upper == "PERF":
                    idx += 1
                    if (
                        idx < len(tokens)
                        and tokens[idx].kind == "PUNCT"
                        and tokens[idx].value == "("
                    ):
                        close_idx = _find_matching_paren(tokens, idx)
                        if (
                            close_idx is not None
                            and close_idx + 1 < len(tokens)
                            and not _is_query_continuation(tokens[close_idx + 1])
                        ):
                            idx = close_idx + 1
                else:
                    if tokens[idx].upper == "VERBOSE":
                        idx += 1
                    if (
                        idx < len(tokens)
                        and tokens[idx].kind == "WORD"
                        and tokens[idx].upper in EXPLAIN_KIND_WORDS
                    ):
                        kind_upper = tokens[idx].upper
                        idx += 1
                        if (
                            kind_upper == "PERF"
                            and idx < len(tokens)
                            and tokens[idx].kind == "PUNCT"
                            and tokens[idx].value == "("
                        ):
                            close_idx = _find_matching_paren(tokens, idx)
                            if (
                                close_idx is not None
                                and close_idx + 1 < len(tokens)
                                and not _is_query_continuation(tokens[close_idx + 1])
                            ):
                                idx = close_idx + 1
            elif (
                idx < len(tokens)
                and tokens[idx].kind == "PUNCT"
                and tokens[idx].value == "("
            ):
                close_idx = _find_matching_paren(tokens, idx)
                if (
                    close_idx is not None
                    and close_idx + 1 < len(tokens)
                    and _is_explain_options_group(tokens[idx + 1 : close_idx])
                ):
                    idx = close_idx + 1
                    if (
                        idx < len(tokens)
                        and tokens[idx].kind == "WORD"
                        and tokens[idx].upper in EXPLAIN_KIND_WORDS
                    ):
                        idx += 1

            if idx >= len(tokens):
                return None, "Malformed SQL: incomplete EXPLAIN statement."
            tokens = tokens[idx:]
            continue

        break

    return tokens, ""


def _parse_with_clause(
    tokens: tuple[_Token, ...],
) -> tuple[list[tuple[_Token, ...]], tuple[_Token, ...], set[str]] | None:
    """Parse leading WITH [RECURSIVE] cte_list and return (cte_bodies, rest, names)."""
    if not tokens or tokens[0].kind != "WORD" or tokens[0].upper != "WITH":
        return None

    idx = 1
    if idx < len(tokens) and tokens[idx].kind == "WORD":
        if tokens[idx].upper == "RECURSIVE":
            idx += 1

    cte_names: set[str] = set()
    cte_bodies: list[tuple[_Token, ...]] = []

    while True:
        if idx >= len(tokens) or tokens[idx].kind not in {"WORD", "QUOTED_IDENT"}:
            return None
        cte_names.add(tokens[idx].value.lower())
        idx += 1

        # Optional column alias list: cte_name(col1, col2)
        if (
            idx < len(tokens)
            and tokens[idx].kind == "PUNCT"
            and tokens[idx].value == "("
        ):
            col_close = _find_matching_paren(tokens, idx)
            if col_close is None or col_close == idx + 1:
                return None
            idx = col_close + 1

        # Must be followed by AS
        if (
            idx >= len(tokens)
            or tokens[idx].kind != "WORD"
            or tokens[idx].upper != "AS"
        ):
            return None
        idx += 1

        # Optional [NOT] MATERIALIZED
        if (
            idx + 1 < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "NOT"
            and tokens[idx + 1].kind == "WORD"
            and tokens[idx + 1].upper == "MATERIALIZED"
        ):
            idx += 2
        elif (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "MATERIALIZED"
        ):
            idx += 1

        # Must be followed by ( <cte_query> )
        if (
            idx >= len(tokens)
            or tokens[idx].kind != "PUNCT"
            or tokens[idx].value != "("
        ):
            return None
        body_close = _find_matching_paren(tokens, idx)
        if body_close is None or body_close == idx + 1:
            return None
        cte_bodies.append(tokens[idx + 1 : body_close])
        idx = body_close + 1

        if (
            idx < len(tokens)
            and tokens[idx].kind == "PUNCT"
            and tokens[idx].value == ","
        ):
            idx += 1
            continue
        break

    rest = tokens[idx:]
    if not rest:
        return None
    return cte_bodies, rest, cte_names


def _is_forbidden_substatement_start(tokens: tuple[_Token, ...]) -> bool:
    if not tokens or tokens[0].kind != "WORD":
        return False
    verb = tokens[0].upper
    if verb not in WRITE_OR_ADMIN_VERBS:
        return False
    # Distinguish scalar function call e.g. REPLACE(x, 'a', 'b') vs statement
    if (
        verb in FUNCTION_OVERLAP_VERBS
        and len(tokens) > 1
        and tokens[1].kind == "PUNCT"
        and tokens[1].value == "("
    ):
        return False
    return True


def _validate_read_only_tail(tokens: tuple[_Token, ...], start_idx: int) -> bool:
    """Validate tokens of a SELECT/VALUES body and any nested subqueries."""
    i = start_idx
    n = len(tokens)
    while i < n:
        tok = tokens[i]

        if tok.kind == "PUNCT" and tok.value == "(":
            close_idx = _find_matching_paren(tokens, i)
            if close_idx is None:
                return False
            inner = tokens[i + 1 : close_idx]
            is_func_call = (
                i > 0
                and tokens[i - 1].kind in {"WORD", "QUOTED_IDENT"}
                and (
                    tokens[i - 1].kind == "QUOTED_IDENT"
                    or tokens[i - 1].upper
                    not in {
                        "IN",
                        "EXISTS",
                        "NOT",
                        "ANY",
                        "SOME",
                        "ALL",
                        "FROM",
                        "JOIN",
                        "AS",
                        "UNION",
                        "INTERSECT",
                        "EXCEPT",
                        "WHERE",
                        "AND",
                        "OR",
                        "ON",
                        "HAVING",
                        "QUALIFY",
                        "SELECT",
                        "VALUES",
                        "CASE",
                        "WHEN",
                        "THEN",
                        "ELSE",
                    }
                )
            )
            if inner:
                first_inner = inner[0]
                if not is_func_call and first_inner.kind == "WORD":
                    if first_inner.upper in {"SELECT", "WITH", "VALUES"}:
                        if not _is_read_only_query_tokens(inner):
                            return False
                    elif _is_forbidden_substatement_start(inner):
                        return False
                if not _validate_read_only_tail(inner, 0):
                    return False
            i = close_idx + 1
            continue

        if tok.kind == "WORD":
            # Reject SELECT ... INTO ...
            if tok.upper == "INTO":
                return False
            # Reject locking SELECT ... FOR UPDATE / FOR SHARE
            if (
                tok.upper == "FOR"
                and i + 1 < n
                and tokens[i + 1].kind == "WORD"
                and tokens[i + 1].upper in {"UPDATE", "SHARE"}
            ):
                return False
            # Validate right-hand side of set operations recursively
            if tok.upper in {"UNION", "INTERSECT", "EXCEPT"}:
                next_idx = i + 1
                if (
                    next_idx < n
                    and tokens[next_idx].kind == "WORD"
                    and tokens[next_idx].upper in {"ALL", "DISTINCT"}
                ):
                    next_idx += 1
                return _is_read_only_query_tokens(tokens[next_idx:])

        i += 1

    return True


def _is_read_only_query_tokens(tokens: tuple[_Token, ...]) -> bool:
    """Return True iff tokens form a pure read-only SELECT / VALUES / CTE query."""
    if not tokens:
        return False

    first = tokens[0]
    if first.kind == "WORD" and first.upper == "WITH":
        parsed_with = _parse_with_clause(tokens)
        if parsed_with is None:
            return False
        cte_bodies, rest, _ = parsed_with
        for body in cte_bodies:
            if not _is_read_only_query_tokens(body):
                return False
        return _is_read_only_query_tokens(rest)

    if first.kind == "PUNCT" and first.value == "(":
        close_idx = _find_matching_paren(tokens, 0)
        if close_idx is None:
            return False
        inner = tokens[1:close_idx]
        if not _is_read_only_query_tokens(inner):
            return False
        if close_idx + 1 == len(tokens):
            return True
        if not _is_query_continuation(tokens[close_idx + 1]):
            return False
        return _validate_read_only_tail(tokens, close_idx + 1)

    if first.kind == "WORD" and first.upper in {"SELECT", "VALUES"}:
        return _validate_read_only_tail(tokens, 1)

    return False


@lru_cache(maxsize=256)
def _parse_sql(sql: str) -> _ParsedSQL:
    raw_tokens = _tokenize_sql(sql)
    if raw_tokens is None:
        return _ParsedSQL(
            valid=False, error_reason="Malformed SQL: unclosed quote or comment."
        )

    if not raw_tokens:
        return _ParsedSQL(valid=True, is_empty=True)

    # Allow a single optional trailing semicolon, reject multiple statements
    if raw_tokens[-1].kind == "PUNCT" and raw_tokens[-1].value == ";":
        raw_tokens = raw_tokens[:-1]
    if not raw_tokens:
        return _ParsedSQL(valid=True, is_empty=True)

    for tok in raw_tokens:
        if tok.kind == "PUNCT" and tok.value == ";":
            return _ParsedSQL(
                valid=False,
                error_reason=(
                    "Multiple SQL statements are not allowed in a single query."
                ),
            )

    if not _has_balanced_parens(raw_tokens):
        return _ParsedSQL(
            valid=False, error_reason="Malformed SQL: unbalanced parentheses."
        )

    unwrapped, err = _unwrap_prefixes(raw_tokens)
    if unwrapped is None:
        return _ParsedSQL(valid=False, error_reason=err)

    if unwrapped[0].kind == "WORD" and unwrapped[0].upper == "WITH":
        parsed_with = _parse_with_clause(unwrapped)
        if parsed_with is None:
            return _ParsedSQL(
                valid=False, error_reason="Malformed SQL: invalid WITH clause."
            )
        cte_bodies, main_tokens, cte_names = parsed_with
        ctes_ro = all(_is_read_only_query_tokens(body) for body in cte_bodies)
        return _ParsedSQL(
            valid=True,
            full_tokens=unwrapped,
            main_tokens=main_tokens,
            has_leading_with=True,
            with_ctes_read_only=ctes_ro,
            cte_names=frozenset(cte_names),
        )

    return _ParsedSQL(
        valid=True,
        full_tokens=unwrapped,
        main_tokens=unwrapped,
        has_leading_with=False,
    )


# ============================================================================
# IDENTIFIER & OBJECT HELPERS
# ============================================================================


def _read_identifier_parts(
    tokens: tuple[_Token, ...],
    idx: int,
    allow_string_ident: bool = False,
) -> tuple[list[str], int] | None:
    """Read 1..3 dot-separated identifier parts starting at idx."""
    if idx >= len(tokens):
        return None

    tok = tokens[idx]
    if tok.kind in {"WORD", "QUOTED_IDENT"}:
        # Function calls like USER() are not object identifiers
        if (
            tok.kind == "WORD"
            and idx + 1 < len(tokens)
            and tokens[idx + 1].kind == "PUNCT"
            and tokens[idx + 1].value == "("
            and tok.upper in {"USER", "CURRENT_USER", "CURRENT_ROLE"}
        ):
            return None
        parts = [tok.value]
        next_idx = idx + 1
    elif allow_string_ident and tok.kind == "STRING" and tok.value.startswith("'"):
        unquoted = _unescape_quoted(tok.value, "'")
        if not unquoted or not _SIMPLE_IDENT_RE.match(unquoted):
            return None
        return [unquoted], idx + 1
    else:
        return None

    while (
        next_idx + 1 < len(tokens)
        and tokens[next_idx].kind == "PUNCT"
        and tokens[next_idx].value == "."
        and tokens[next_idx + 1].kind in {"WORD", "QUOTED_IDENT"}
    ):
        parts.append(tokens[next_idx + 1].value)
        next_idx += 2

    return parts, next_idx


def _check_sandbox_parts(parts: list[str], session_prefix: str) -> tuple[str, bool]:
    """Validate identifier parts (object, db.object, or catalog.db.object)."""
    prefix_lower = session_prefix.lower()
    if not parts or len(parts) > 3:
        joined = ".".join(parts)
        return joined, False

    if len(parts) == 1:
        name = parts[0]
        return name, name.lower().startswith(prefix_lower)

    if len(parts) == 2:
        db_name = parts[0]
        return db_name, db_name.lower().startswith(prefix_lower)

    # 3-part catalog.db.object: require both catalog and db to be sandboxed
    cat_name, db_name = parts[0], parts[1]
    if not cat_name.lower().startswith(prefix_lower):
        return cat_name, False
    if not db_name.lower().startswith(prefix_lower):
        return db_name, False
    return cat_name, True


def _match_object_type(
    tokens: tuple[_Token, ...],
    idx: int,
    candidates: tuple[tuple[str, ...], ...],
) -> tuple[str, int] | None:
    """Match longest multi-word object type starting at idx."""
    for cand in candidates:
        end = idx + len(cand)
        if end <= len(tokens) and all(
            tokens[idx + offset].kind == "WORD" and tokens[idx + offset].upper == word
            for offset, word in enumerate(cand)
        ):
            return " ".join(cand), end
    return None


def _skip_if_exists_clause(tokens: tuple[_Token, ...], idx: int) -> int:
    if (
        idx + 2 < len(tokens)
        and tokens[idx].kind == "WORD"
        and tokens[idx].upper == "IF"
        and tokens[idx + 1].kind == "WORD"
        and tokens[idx + 1].upper == "NOT"
        and tokens[idx + 2].kind == "WORD"
        and tokens[idx + 2].upper == "EXISTS"
    ):
        return idx + 3
    if (
        idx + 1 < len(tokens)
        and tokens[idx].kind == "WORD"
        and tokens[idx].upper == "IF"
        and tokens[idx + 1].kind == "WORD"
        and tokens[idx + 1].upper == "EXISTS"
    ):
        return idx + 2
    return idx


def _find_top_level_word(
    tokens: tuple[_Token, ...], word_upper: str, start_idx: int = 0
) -> int | None:
    depth = 0
    for i in range(start_idx, len(tokens)):
        tok = tokens[i]
        if tok.kind == "PUNCT":
            if tok.value == "(":
                depth += 1
            elif tok.value == ")":
                depth -= 1
        elif depth == 0 and tok.kind == "WORD" and tok.upper == word_upper:
            return i
    return None


def _is_non_sandbox_table_ref(
    tokens: tuple[_Token, ...],
    idx: int,
    session_prefix: str,
    cte_names: frozenset[str],
) -> bool:
    if idx >= len(tokens):
        return False

    # Skip STAGE (@stage) or parenthesized subquery (handled when scanning interior)
    tok = tokens[idx]
    if tok.kind == "STAGE" or (tok.kind == "PUNCT" and tok.value == "("):
        return False

    if tok.kind == "WORD" and tok.upper in {"SELECT", "VALUES", "USING"}:
        return False

    if tok.kind == "WORD" and tok.upper in {"TABLE", "LATERAL"}:
        idx += 1
        if idx >= len(tokens):
            return False
        if tokens[idx].kind == "PUNCT" and tokens[idx].value == "(":
            return False

    ident = _read_identifier_parts(tokens, idx)
    if ident is None:
        return False
    parts, _ = ident

    # Single-part reference matching a CTE alias defined in this statement's WITH clause
    if len(parts) == 1 and tokens[idx].kind == "WORD" and parts[0].lower() in cte_names:
        return False

    _, is_sandbox = _check_sandbox_parts(parts, session_prefix)
    return not is_sandbox


def _contains_non_sandbox_reference_tokens(
    tokens: tuple[_Token, ...],
    session_prefix: str,
    cte_names: frozenset[str] = frozenset(),
) -> bool:
    """Check if tokens contain FROM/JOIN/INTO/UPDATE references outside sandbox."""
    n = len(tokens)
    depths = [0] * n
    depth = 0
    for idx, tok in enumerate(tokens):
        if tok.kind == "PUNCT" and tok.value == "(":
            depths[idx] = depth
            depth += 1
        elif tok.kind == "PUNCT" and tok.value == ")":
            depth -= 1
            depths[idx] = depth
        else:
            depths[idx] = depth

    for i, tok in enumerate(tokens):
        if tok.kind != "WORD":
            continue
        kw = tok.upper
        if kw in {"JOIN", "INTO", "UPDATE"}:
            if _is_non_sandbox_table_ref(tokens, i + 1, session_prefix, cte_names):
                return True
        elif kw == "FROM":
            if _is_non_sandbox_table_ref(tokens, i + 1, session_prefix, cte_names):
                return True
            # Also check comma-joined tables in the same FROM clause: FROM t1, t2
            base_depth = depths[i]
            j = i + 1
            while j < n:
                if depths[j] < base_depth:
                    break
                if depths[j] == base_depth:
                    t_j = tokens[j]
                    if t_j.kind == "PUNCT" and t_j.value == ")":
                        break
                    if t_j.kind == "WORD" and t_j.upper in FROM_CLAUSE_TERMINATORS:
                        break
                    if t_j.kind == "PUNCT" and t_j.value == ",":
                        if _is_non_sandbox_table_ref(
                            tokens, j + 1, session_prefix, cte_names
                        ):
                            return True
                j += 1

    return False


def _validate_nested_as_sql(
    nested_tokens: tuple[_Token, ...],
    session_prefix: str,
    require_read_only_query: bool,
) -> bool:
    """Validate nested SQL after AS for TASK, PIPE, DYNAMIC TABLE, or INDEX."""
    if not nested_tokens:
        return False
    if _contains_non_sandbox_reference_tokens(nested_tokens, session_prefix):
        return False
    if require_read_only_query:
        return _is_read_only_query_tokens(nested_tokens)
    nested_result = _evaluate_tokens_safety(nested_tokens, session_prefix)
    return nested_result.allowed


# ============================================================================
# RULE CHECKERS - Each function checks one specific rule
# ============================================================================


def _is_index_after_create(tokens: tuple[_Token, ...], idx: int) -> bool:
    if (
        idx < len(tokens)
        and tokens[idx].kind == "WORD"
        and tokens[idx].upper == "ASYNC"
    ):
        idx += 1
    if (
        idx < len(tokens)
        and tokens[idx].kind == "WORD"
        and tokens[idx].upper in INDEX_TYPES
    ):
        idx += 1
    return (
        idx < len(tokens)
        and tokens[idx].kind == "WORD"
        and tokens[idx].upper == "INDEX"
    )


def _check_create_or_replace(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: CREATE OR REPLACE must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if (
        len(tokens) < 4
        or tokens[0].kind != "WORD"
        or tokens[0].upper != "CREATE"
        or tokens[1].kind != "WORD"
        or tokens[1].upper != "OR"
        or tokens[2].kind != "WORD"
        or tokens[2].upper != "REPLACE"
    ):
        return None

    # Delegate CREATE OR REPLACE ... INDEX to _check_index
    if _is_index_after_create(tokens, 3):
        return None

    obj_match = _match_object_type(tokens, 3, CREATE_OR_REPLACE_OBJECT_TUPLES)
    if obj_match is None:
        return None

    obj_type, idx = obj_match
    idx = _skip_if_exists_clause(tokens, idx)
    ident = _read_identifier_parts(tokens, idx, allow_string_ident=(obj_type == "USER"))
    if ident is None:
        return SafetyResult(
            allowed=False,
            reason=(
                f"CREATE OR REPLACE blocked: object must start with {session_prefix}"
            ),
        )

    parts, next_idx = ident
    name, is_sandbox = _check_sandbox_parts(parts, session_prefix)
    if not is_sandbox:
        return SafetyResult(
            allowed=False,
            reason=(
                f"CREATE OR REPLACE blocked: '{name}' must start with {session_prefix}"
            ),
        )

    if obj_type in {"TASK", "PIPE"} or "DYNAMIC TABLE" in obj_type:
        as_idx = _find_top_level_word(tokens, "AS", next_idx)
        if as_idx is None or not _validate_nested_as_sql(
            tokens[as_idx + 1 :],
            session_prefix,
            require_read_only_query=("DYNAMIC TABLE" in obj_type),
        ):
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE OR REPLACE {obj_type} blocked: Referenced object "
                    f"in nested SQL must start with {session_prefix}"
                ),
            )

    if obj_type == "VIEW":
        as_idx = _find_top_level_word(tokens, "AS", next_idx)
        if as_idx is None or not _is_read_only_query_tokens(tokens[as_idx + 1 :]):
            return SafetyResult(
                allowed=False,
                reason="CREATE OR REPLACE VIEW blocked: VIEW query must be read-only.",
            )

    if obj_type == "STREAM":
        on_idx = _find_top_level_word(tokens, "ON", next_idx)
        if (
            on_idx is None
            or on_idx + 1 >= len(tokens)
            or tokens[on_idx + 1].kind != "WORD"
            or tokens[on_idx + 1].upper != "TABLE"
        ):
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE OR REPLACE STREAM blocked: target table must start with "
                    f"{session_prefix}"
                ),
            )
        t_ident = _read_identifier_parts(tokens, on_idx + 2)
        if t_ident is None:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE OR REPLACE STREAM blocked: target table must start with "
                    f"{session_prefix}"
                ),
            )
        t_name, t_sandbox = _check_sandbox_parts(t_ident[0], session_prefix)
        if not t_sandbox:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE OR REPLACE STREAM blocked: Referenced object '{t_name}' "
                    f"must start with {session_prefix}"
                ),
            )

    return SafetyResult(allowed=True)


def _check_replace_into(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: REPLACE INTO must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty:
        return None

    tokens = parsed.main_tokens
    if (
        len(tokens) < 3
        or tokens[0].kind != "WORD"
        or tokens[0].upper != "REPLACE"
        or tokens[1].kind != "WORD"
        or tokens[1].upper != "INTO"
    ):
        return None

    if parsed.has_leading_with and not parsed.with_ctes_read_only:
        return SafetyResult(
            allowed=False,
            reason="REPLACE INTO blocked: CTE contains non-read-only operation.",
        )

    idx = 2
    if (
        idx < len(tokens)
        and tokens[idx].kind == "WORD"
        and tokens[idx].upper == "TABLE"
    ):
        idx += 1

    ident = _read_identifier_parts(tokens, idx)
    if ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"REPLACE INTO blocked: target must start with {session_prefix}",
        )

    name, is_sandbox = _check_sandbox_parts(ident[0], session_prefix)
    if not is_sandbox:
        return SafetyResult(
            allowed=False,
            reason=f"REPLACE INTO blocked: '{name}' must start with {session_prefix}",
        )

    if _contains_non_sandbox_reference_tokens(
        parsed.full_tokens, session_prefix, parsed.cte_names
    ):
        return SafetyResult(
            allowed=False,
            reason=(
                f"REPLACE INTO blocked: SQL references non-sandbox objects. "
                f"All objects must start with {session_prefix}"
            ),
        )

    return SafetyResult(allowed=True)


def _check_read_only(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: Allow read-only queries on ANY object."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty:
        return None

    if parsed.has_leading_with:
        if parsed.with_ctes_read_only and _is_read_only_query_tokens(
            parsed.main_tokens
        ):
            return SafetyResult(allowed=True)
        return None

    tokens = parsed.main_tokens
    if _is_read_only_query_tokens(tokens):
        return SafetyResult(allowed=True)

    first = tokens[0]
    if first.kind == "WORD":
        if first.upper in {"SHOW", "DESCRIBE", "DESC"} and len(tokens) >= 2:
            return SafetyResult(allowed=True)
        if first.upper == "LIST" and len(tokens) >= 2 and tokens[1].kind == "STAGE":
            return SafetyResult(allowed=True)

    return None


def _check_index(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: INDEX operations must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if tokens[0].kind != "WORD":
        return None

    verb = tokens[0].upper
    if verb == "CREATE":
        idx = 1
        if (
            idx + 1 < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "OR"
            and tokens[idx + 1].kind == "WORD"
            and tokens[idx + 1].upper == "REPLACE"
        ):
            idx += 2
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "ASYNC"
        ):
            idx += 1
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper in INDEX_TYPES
        ):
            idx += 1
        if (
            idx >= len(tokens)
            or tokens[idx].kind != "WORD"
            or tokens[idx].upper != "INDEX"
        ):
            return None
        idx += 1
        idx = _skip_if_exists_clause(tokens, idx)

        ident = _read_identifier_parts(tokens, idx)
        if ident is None:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE INDEX blocked: index name must start with {session_prefix}"
                ),
            )
        parts, next_idx = ident
        name, is_sandbox = _check_sandbox_parts(parts, session_prefix)
        if not is_sandbox:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE INDEX blocked: '{name}' must start with {session_prefix}"
                ),
            )

        as_idx = _find_top_level_word(tokens, "AS", next_idx)
        prefix_limit = len(tokens) if as_idx is None else as_idx
        on_idx = _find_top_level_word(tokens[:prefix_limit], "ON", next_idx)
        if on_idx is not None:
            t_ident = _read_identifier_parts(tokens, on_idx + 1)
            if t_ident is None:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE INDEX blocked: target table must start with "
                        f"{session_prefix}"
                    ),
                )
            t_name, t_sandbox = _check_sandbox_parts(t_ident[0], session_prefix)
            if not t_sandbox:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE INDEX blocked: Referenced object '{t_name}' "
                        f"must start with {session_prefix}"
                    ),
                )

        if as_idx is not None and not _validate_nested_as_sql(
            tokens[as_idx + 1 :], session_prefix, require_read_only_query=True
        ):
            return SafetyResult(
                allowed=False,
                reason=(
                    f"CREATE INDEX blocked: Referenced object in nested SQL "
                    f"must start with {session_prefix}"
                ),
            )

        return SafetyResult(allowed=True)

    if verb == "DROP":
        idx = 1
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper in INDEX_TYPES
        ):
            idx += 1
        if (
            idx >= len(tokens)
            or tokens[idx].kind != "WORD"
            or tokens[idx].upper != "INDEX"
        ):
            return None
        idx += 1
        idx = _skip_if_exists_clause(tokens, idx)

        ident = _read_identifier_parts(tokens, idx)
        if ident is None:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"DROP INDEX blocked: index name must start with {session_prefix}"
                ),
            )
        parts, next_idx = ident
        name, is_sandbox = _check_sandbox_parts(parts, session_prefix)
        if not is_sandbox:
            return SafetyResult(
                allowed=False,
                reason=f"DROP INDEX blocked: '{name}' must start with {session_prefix}",
            )

        on_idx = _find_top_level_word(tokens, "ON", next_idx)
        if on_idx is not None:
            t_ident = _read_identifier_parts(tokens, on_idx + 1)
            if t_ident is None:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"DROP INDEX blocked: target table must start with "
                        f"{session_prefix}"
                    ),
                )
            t_name, t_sandbox = _check_sandbox_parts(t_ident[0], session_prefix)
            if not t_sandbox:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"DROP INDEX blocked: Referenced object '{t_name}' "
                        f"must start with {session_prefix}"
                    ),
                )

        return SafetyResult(allowed=True)

    return None


def _check_create_drop(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: CREATE/DROP operations must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if tokens[0].kind != "WORD" or tokens[0].upper not in {"CREATE", "DROP"}:
        return None

    action = tokens[0].upper
    obj_match = _match_object_type(tokens, 1, CREATE_DROP_OBJECT_TUPLES)
    if obj_match is None:
        return None

    obj_type, idx = obj_match
    idx = _skip_if_exists_clause(tokens, idx)

    ident = _read_identifier_parts(tokens, idx, allow_string_ident=(obj_type == "USER"))
    if ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"Operation blocked: target must start with {session_prefix}",
        )

    parts, next_idx = ident
    name, is_sandbox = _check_sandbox_parts(parts, session_prefix)
    if not is_sandbox:
        return SafetyResult(
            allowed=False,
            reason=f"Operation blocked: '{name}' must start with {session_prefix}",
        )

    if action == "CREATE":
        if obj_type in {"TASK", "PIPE"}:
            as_idx = _find_top_level_word(tokens, "AS", next_idx)
            if as_idx is None or not _validate_nested_as_sql(
                tokens[as_idx + 1 :], session_prefix, require_read_only_query=False
            ):
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE {obj_type} blocked: Referenced object in nested SQL "
                        f"must start with {session_prefix}"
                    ),
                )

        if "DYNAMIC TABLE" in obj_type:
            as_idx = _find_top_level_word(tokens, "AS", next_idx)
            if as_idx is None or not _validate_nested_as_sql(
                tokens[as_idx + 1 :], session_prefix, require_read_only_query=True
            ):
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE {obj_type} blocked: Referenced object in nested SQL "
                        f"must start with {session_prefix}"
                    ),
                )

        if obj_type == "VIEW":
            as_idx = _find_top_level_word(tokens, "AS", next_idx)
            if as_idx is None or not _is_read_only_query_tokens(tokens[as_idx + 1 :]):
                return SafetyResult(
                    allowed=False,
                    reason="CREATE VIEW blocked: VIEW query must be read-only.",
                )

        if obj_type == "STREAM":
            on_idx = _find_top_level_word(tokens, "ON", next_idx)
            if (
                on_idx is None
                or on_idx + 1 >= len(tokens)
                or tokens[on_idx + 1].kind != "WORD"
                or tokens[on_idx + 1].upper != "TABLE"
            ):
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE STREAM blocked: target table must start with "
                        f"{session_prefix}"
                    ),
                )
            t_ident = _read_identifier_parts(tokens, on_idx + 2)
            if t_ident is None:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE STREAM blocked: target table must start with "
                        f"{session_prefix}"
                    ),
                )
            t_name, t_sandbox = _check_sandbox_parts(t_ident[0], session_prefix)
            if not t_sandbox:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"CREATE STREAM blocked: Referenced object '{t_name}' "
                        f"must start with {session_prefix}"
                    ),
                )

    return SafetyResult(allowed=True)


def _find_tag_action_index(tokens: tuple[_Token, ...], start_idx: int) -> int | None:
    depth = 0
    for i in range(start_idx, len(tokens) - 1):
        tok = tokens[i]
        if tok.kind == "PUNCT":
            if tok.value == "(":
                depth += 1
            elif tok.value == ")":
                depth -= 1
        elif (
            depth == 0
            and tok.kind == "WORD"
            and tok.upper in {"SET", "UNSET"}
            and tokens[i + 1].kind == "WORD"
            and tokens[i + 1].upper == "TAG"
        ):
            return i
    return None


def _check_tag_actions(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: ALTER ... SET/UNSET TAG must be on sandbox objects and tags."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if tokens[0].kind != "WORD" or tokens[0].upper != "ALTER":
        return None

    tag_action_idx = _find_tag_action_index(tokens, 1)
    if tag_action_idx is None:
        return None

    obj_match = _match_object_type(tokens, 1, TAG_TARGET_OBJECT_TUPLES)
    if obj_match is None:
        return SafetyResult(
            allowed=False,
            reason=f"ALTER TAG blocked: target object must start with {session_prefix}",
        )

    _, idx = obj_match
    idx = _skip_if_exists_clause(tokens, idx)
    target_ident = _read_identifier_parts(tokens, idx)
    if target_ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"ALTER TAG blocked: target object must start with {session_prefix}",
        )

    target_name, target_sandbox = _check_sandbox_parts(target_ident[0], session_prefix)
    if not target_sandbox:
        return SafetyResult(
            allowed=False,
            reason=(
                f"ALTER TAG blocked: '{target_name}' must start with {session_prefix}"
            ),
        )

    tag_tokens = tokens[tag_action_idx + 2 :]
    if not tag_tokens:
        return SafetyResult(
            allowed=False,
            reason=f"ALTER TAG blocked: tag names must start with {session_prefix}",
        )

    # Split tag assignments by top-level commas
    items: list[tuple[_Token, ...]] = []
    cur: list[_Token] = []
    depth = 0
    for tok in tag_tokens:
        if tok.kind == "PUNCT" and tok.value == "(":
            depth += 1
        elif tok.kind == "PUNCT" and tok.value == ")":
            depth -= 1
        elif depth == 0 and tok.kind == "PUNCT" and tok.value == ",":
            items.append(tuple(cur))
            cur = []
            continue
        cur.append(tok)
    items.append(tuple(cur))

    if any(not item for item in items):
        return SafetyResult(
            allowed=False,
            reason=f"ALTER TAG blocked: tag names must start with {session_prefix}",
        )

    for item in items:
        t_ident = _read_identifier_parts(item, 0)
        if t_ident is None:
            return SafetyResult(
                allowed=False,
                reason=f"ALTER TAG blocked: tag names must start with {session_prefix}",
            )
        t_name, t_sandbox = _check_sandbox_parts(t_ident[0], session_prefix)
        if not t_sandbox:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"ALTER TAG blocked: '{t_name}' must start with {session_prefix}"
                ),
            )

    return SafetyResult(allowed=True)


def _check_alter(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: ALTER operations must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if tokens[0].kind != "WORD" or tokens[0].upper != "ALTER":
        return None

    obj_match = _match_object_type(tokens, 1, ALTER_OBJECT_TUPLES)
    if obj_match is None:
        return None

    obj_type, idx = obj_match
    idx = _skip_if_exists_clause(tokens, idx)

    ident = _read_identifier_parts(tokens, idx, allow_string_ident=(obj_type == "USER"))
    if ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"ALTER blocked: target must start with {session_prefix}",
        )

    parts, next_idx = ident
    name, is_sandbox = _check_sandbox_parts(parts, session_prefix)
    if not is_sandbox:
        return SafetyResult(
            allowed=False,
            reason=f"ALTER blocked: '{name}' must start with {session_prefix}",
        )

    # Guard secondary targets in ALTER: SWAP WITH <target>, RENAME TO <target>
    for i in range(next_idx, len(tokens) - 1):
        if tokens[i].kind != "WORD" or tokens[i + 1].kind != "WORD":
            continue
        pair = (tokens[i].upper, tokens[i + 1].upper)
        if pair in {("SWAP", "WITH"), ("RENAME", "TO")}:
            other = _read_identifier_parts(tokens, i + 2)
            if other is None:
                return SafetyResult(
                    allowed=False,
                    reason=f"ALTER blocked: target must start with {session_prefix}",
                )
            other_name, other_sandbox = _check_sandbox_parts(other[0], session_prefix)
            if not other_sandbox:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"ALTER blocked: '{other_name}' must start with "
                        f"{session_prefix}"
                    ),
                )

    if obj_type == "VIEW":
        as_idx = _find_top_level_word(tokens, "AS", next_idx)
        if as_idx is not None and not _is_read_only_query_tokens(tokens[as_idx + 1 :]):
            return SafetyResult(
                allowed=False,
                reason="ALTER VIEW blocked: VIEW query must be read-only.",
            )

    return SafetyResult(allowed=True)


def _check_optimize_vacuum(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: OPTIMIZE/VACUUM/ANALYZE TABLE must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if (
        len(tokens) < 3
        or tokens[0].kind != "WORD"
        or tokens[0].upper not in {"OPTIMIZE", "VACUUM", "ANALYZE"}
        or tokens[1].kind != "WORD"
        or tokens[1].upper != "TABLE"
    ):
        return None

    op = tokens[0].value
    ident = _read_identifier_parts(tokens, 2)
    if ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"{op} blocked: target must start with {session_prefix}",
        )

    name, is_sandbox = _check_sandbox_parts(ident[0], session_prefix)
    if is_sandbox:
        return SafetyResult(allowed=True)
    return SafetyResult(
        allowed=False,
        reason=f"{op} blocked: '{name}' must start with {session_prefix}",
    )


def _check_grant_revoke(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: GRANT/REVOKE - all involved objects and principals must be sandbox."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if tokens[0].kind != "WORD" or tokens[0].upper not in {"GRANT", "REVOKE"}:
        return None

    verb = tokens[0].upper
    checked_parts: list[list[str]] = []

    on_idx = _find_top_level_word(tokens, "ON", 1)
    if on_idx is not None:
        obj_match = _match_object_type(tokens, on_idx + 1, GRANT_OBJECT_TUPLES)
        if obj_match is not None:
            _, target_idx = obj_match
            t_ident = _read_identifier_parts(tokens, target_idx)
            if t_ident is None:
                return SafetyResult(
                    allowed=False,
                    reason=(
                        f"GRANT/REVOKE blocked: target must start with {session_prefix}"
                    ),
                )
            checked_parts.append(t_ident[0])
        elif (
            on_idx + 3 < len(tokens)
            and tokens[on_idx + 1].kind in {"WORD", "QUOTED_IDENT"}
            and tokens[on_idx + 2].kind == "PUNCT"
            and tokens[on_idx + 2].value == "."
            and tokens[on_idx + 3].kind == "PUNCT"
            and tokens[on_idx + 3].value == "*"
        ):
            checked_parts.append([tokens[on_idx + 1].value])
        else:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"GRANT/REVOKE blocked: target object must start with "
                    f"{session_prefix}"
                ),
            )
    else:
        # Without ON, only GRANT/REVOKE ROLE <role> TO/FROM <principal> is valid
        if len(tokens) < 5 or tokens[1].kind != "WORD" or tokens[1].upper != "ROLE":
            return SafetyResult(
                allowed=False,
                reason=f"GRANT/REVOKE blocked: target must start with {session_prefix}",
            )
        role_ident = _read_identifier_parts(tokens, 2)
        if role_ident is None:
            return SafetyResult(
                allowed=False,
                reason=f"GRANT/REVOKE blocked: role must start with {session_prefix}",
            )
        checked_parts.append(role_ident[0])

    principal_kw = "TO" if verb == "GRANT" else "FROM"
    p_kw_idx = _find_top_level_word(tokens, principal_kw, 1)
    if p_kw_idx is None:
        return SafetyResult(
            allowed=False,
            reason=f"GRANT/REVOKE blocked: principal must start with {session_prefix}",
        )

    p_idx = p_kw_idx + 1
    if (
        p_idx < len(tokens)
        and tokens[p_idx].kind == "WORD"
        and tokens[p_idx].upper in {"ROLE", "USER", "SHARE"}
    ):
        p_idx += 1

    p_ident = _read_identifier_parts(tokens, p_idx, allow_string_ident=True)
    if p_ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"GRANT/REVOKE blocked: principal must start with {session_prefix}",
        )
    checked_parts.append(p_ident[0])

    for parts in checked_parts:
        name, is_sandbox = _check_sandbox_parts(parts, session_prefix)
        if not is_sandbox:
            return SafetyResult(
                allowed=False,
                reason=(
                    f"GRANT/REVOKE blocked: '{name}' must start with {session_prefix}"
                ),
            )

    return SafetyResult(allowed=True)


def _check_dml(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: DML operations must be on sandbox objects."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty:
        return None

    tokens = parsed.main_tokens
    if tokens[0].kind != "WORD":
        return None

    verb = tokens[0].upper
    op_name: str
    target_idx: int

    if verb == "INSERT":
        op_name = "INSERT"
        idx = 1
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "OVERWRITE"
        ):
            idx += 1
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper in {"FIRST", "ALL"}
        ):
            return SafetyResult(
                allowed=False,
                reason=(
                    "INSERT blocked: multi-table INSERT is not allowed in safe mode."
                ),
            )
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "INTO"
        ):
            idx += 1
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "TABLE"
        ):
            idx += 1
        target_idx = idx
    elif verb == "UPDATE":
        op_name = "UPDATE"
        target_idx = 1
    elif verb == "DELETE":
        if len(tokens) < 3 or tokens[1].kind != "WORD" or tokens[1].upper != "FROM":
            return None
        op_name = "DELETE"
        target_idx = 2
    elif verb == "TRUNCATE":
        if parsed.has_leading_with:
            return None
        op_name = "TRUNCATE"
        idx = 1
        if (
            idx < len(tokens)
            and tokens[idx].kind == "WORD"
            and tokens[idx].upper == "TABLE"
        ):
            idx += 1
        target_idx = idx
    elif verb == "COPY":
        if len(tokens) < 3 or tokens[1].kind != "WORD" or tokens[1].upper != "INTO":
            return None
        op_name = "COPY INTO"
        target_idx = 2
    elif verb == "MERGE":
        if len(tokens) < 3 or tokens[1].kind != "WORD" or tokens[1].upper != "INTO":
            return None
        op_name = "MERGE INTO"
        target_idx = 2
    else:
        return None

    if parsed.has_leading_with and not parsed.with_ctes_read_only:
        return SafetyResult(
            allowed=False,
            reason=f"{op_name} blocked: CTE contains non-read-only operation.",
        )

    ident = _read_identifier_parts(tokens, target_idx)
    if ident is None:
        return SafetyResult(
            allowed=False,
            reason=f"{op_name} blocked: target must start with {session_prefix}",
        )

    name, is_sandbox = _check_sandbox_parts(ident[0], session_prefix)
    if not is_sandbox:
        return SafetyResult(
            allowed=False,
            reason=f"{op_name} blocked: '{name}' must start with {session_prefix}",
        )

    if _contains_non_sandbox_reference_tokens(
        parsed.full_tokens, session_prefix, parsed.cte_names
    ):
        return SafetyResult(
            allowed=False,
            reason=(
                f"{op_name} blocked: SQL references non-sandbox objects. "
                f"All objects must start with {session_prefix}"
            ),
        )

    return SafetyResult(allowed=True)


def _check_remove_stage(sql: str, session_prefix: str) -> SafetyResult | None:
    """Rule: REMOVE @stage must be on sandbox stage."""
    parsed = _parse_sql(sql)
    if not parsed.valid or parsed.is_empty or parsed.has_leading_with:
        return None

    tokens = parsed.main_tokens
    if (
        len(tokens) < 2
        or tokens[0].kind != "WORD"
        or tokens[0].upper != "REMOVE"
        or tokens[1].kind != "STAGE"
    ):
        return None

    stage_name = tokens[1].value.split("/", 1)[0]
    if not stage_name or not _SIMPLE_IDENT_RE.match(stage_name):
        return SafetyResult(
            allowed=False,
            reason=f"REMOVE blocked: stage must start with {session_prefix}",
        )

    if stage_name.lower().startswith(session_prefix.lower()):
        return SafetyResult(allowed=True)
    return SafetyResult(
        allowed=False,
        reason=f"REMOVE blocked: stage '{stage_name}' must start with {session_prefix}",
    )


# ============================================================================
# MAIN ENTRY POINT
# ============================================================================

# Rule registry: order matters, first match wins
SAFETY_RULES: list[Callable[[str, str], SafetyResult | None]] = [
    _check_create_or_replace,  # CREATE OR REPLACE on sandbox objects
    _check_replace_into,  # REPLACE INTO on sandbox objects
    _check_read_only,  # Pure read-only queries (validated across CTEs/wrappers)
    _check_index,  # INDEX operations on sandbox objects
    _check_create_drop,  # DDL operations on sandbox objects
    _check_tag_actions,  # ALTER ... SET/UNSET TAG on sandbox objects
    _check_alter,  # ALTER operations on sandbox objects
    _check_optimize_vacuum,  # Maintenance operations on sandbox objects
    _check_grant_revoke,  # Permission operations on sandbox objects
    _check_dml,  # Data manipulation on sandbox objects
    _check_remove_stage,  # Stage file operations on sandbox stages
]


def _render_tokens_for_eval(tokens: tuple[_Token, ...]) -> str:
    parts: list[str] = []
    for tok in tokens:
        if tok.kind == "QUOTED_IDENT":
            escaped = tok.value.replace("`", "``")
            parts.append(f"`{escaped}`")
        elif tok.kind == "STAGE":
            parts.append(f"@{tok.value}")
        else:
            parts.append(tok.value)
    return " ".join(parts)


def _evaluate_tokens_safety(
    tokens: tuple[_Token, ...], session_prefix: str
) -> SafetyResult:
    rendered = _render_tokens_for_eval(tokens)
    for rule in SAFETY_RULES:
        result = rule(rendered, session_prefix)
        if result is not None:
            return result
    return SafetyResult(
        allowed=False,
        reason=(
            f"Operation not allowed. Only read operations and writes to "
            f"{session_prefix}* objects are permitted."
        ),
    )


def check_sql_safety(sql: str) -> SafetyResult:
    """
    Check if SQL is safe - STRICT whitelist approach.

    Rules are checked in order. First matching rule determines the result.
    If no rule matches, operation is REJECTED by default.

    Args:
        sql: SQL query string

    Returns:
        SafetyResult with allowed status and reason if blocked
    """
    session_prefix = get_session_prefix()
    parsed = _parse_sql(sql)

    if not parsed.valid:
        return SafetyResult(allowed=False, reason=parsed.error_reason)

    if parsed.is_empty:
        return SafetyResult(
            allowed=False,
            reason=(
                f"Operation not allowed. Only read operations and writes to "
                f"{session_prefix}* objects are permitted."
            ),
        )

    for rule in SAFETY_RULES:
        result = rule(sql, session_prefix)
        if result is not None:
            return result

    return SafetyResult(
        allowed=False,
        reason=(
            f"Operation not allowed. Only read operations and writes to "
            f"{session_prefix}* objects are permitted."
        ),
    )
