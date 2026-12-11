"""Parser for the supported subset of the OpenFGA modeling language.

The subset accepts this grammar; whitespace, line breaks and comments may
appear between any two tokens:

    model       := 'model' 'schema' '1.1' type*
    type        := 'type' NAME ('relations' relation+)?
    relation    := 'define' NAME ':' expression
    expression  := operand ('or' operand)*
                 | operand ('and' operand)*
                 | operand 'but' 'not' operand
    operand     := '[' restriction (',' restriction)* ']'
                 | '(' expression ')'
                 | NAME ('from' NAME)?
    restriction := NAME ('#' NAME)?

As in OpenFGA, an expression that mixes `or`, `and` and `but not` needs
parentheses. A comment starts with `#` at the start of a line or after
whitespace, and runs to the end of the line.

Names are lower-case words joined by single underscores (`can_view`), because
the compiler turns them into SQL identifiers. Wildcards (`user:*`), conditions
(`with`, `condition`) and modules (`module`, `extend type`) are outside the
subset and are rejected with an error that names them.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from minifga.model import (
    Computed,
    Direct,
    Exclusion,
    Intersection,
    Model,
    ModelError,
    Relation,
    Rewrite,
    TupleToUserset,
    TypeDefinition,
    TypeRestriction,
    Union,
)

KEYWORDS = frozenset(
    {
        "model",
        "schema",
        "type",
        "relations",
        "define",
        "or",
        "and",
        "but",
        "not",
        "from",
        "with",
        "condition",
        "module",
        "extend",
    }
)

# The form of type and relation names, which become parts of SQL identifiers.
NAME = re.compile(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*")

_TOKEN = re.compile(
    r"""
      (?P<space>[ \t\r\f]+)
    | (?P<newline>\n)
    | (?P<word>[A-Za-z_][A-Za-z0-9_-]*)
    | (?P<number>[0-9]+(?:\.[0-9]+)*)
    | (?P<punct>[:\[\],\#()*])
    | (?P<other>.)
    """,
    re.VERBOSE,
)


@dataclass(frozen=True)
class _Token:
    """A word, a number or a punctuation character, with its line."""

    kind: str
    text: str
    line: int

    def __str__(self) -> str:
        return "end of input" if self.kind == "end" else f"'{self.text}'"


def _tokenize(text: str) -> list[_Token]:
    """Split a model into tokens, dropping whitespace and comments.

    Args:
        text: the model source.

    Returns:
        The tokens, ending with a token of kind `end`. A character that
        starts no other token is a token of kind `other`, which the parser
        rejects where it finds it.
    """
    tokens = []
    line = 1
    pos = 0
    while pos < len(text):
        if text[pos] == "#" and (pos == 0 or text[pos - 1].isspace()):
            end = text.find("\n", pos)
            pos = len(text) if end < 0 else end
            continue
        match = _TOKEN.match(text, pos)
        assert match is not None
        kind = match.lastgroup
        if kind == "newline":
            line += 1
        elif kind == "punct":
            tokens.append(_Token(match.group(), match.group(), line))
        elif kind != "space":
            tokens.append(_Token(kind, match.group(), line))
        pos = match.end()
    tokens.append(_Token("end", "", line))
    return tokens


class _Parser:
    """Recursive-descent parser over the tokens of one model."""

    def __init__(self, text: str) -> None:
        self.tokens = _tokenize(text)
        self.pos = 0

    @property
    def token(self) -> _Token:
        return self.tokens[self.pos]

    def advance(self) -> _Token:
        token = self.token
        self.pos += 1
        return token

    def at(self, text: str) -> bool:
        """Report whether the current token is the punctuation or keyword `text`."""
        return self.token.text == text

    def error(self, message: str) -> ModelError:
        return ModelError(message, self.token.line)

    def expect(self, text: str) -> _Token:
        if not self.at(text):
            raise self.error(f"expected '{text}', found {self.token}")
        return self.advance()

    def expect_name(self, what: str) -> str:
        """Consume a type or relation name.

        Args:
            what: what the name denotes, for the error message.

        Returns:
            The name.

        Raises:
            ModelError: the current token is not a valid name.
        """
        token = self.token
        if token.kind != "word" or token.text in KEYWORDS:
            raise self.error(f"expected {what}, found {token}")
        if not NAME.fullmatch(token.text):
            raise self.error(
                f"invalid name '{token.text}': names are lower-case letters and digits, "
                "with single underscores between words"
            )
        return self.advance().text

    def parse_model(self) -> Model:
        if self.at("module"):
            raise self.error("modules are not supported")
        self.expect("model")
        self.expect("schema")
        version = self.token
        if version.text != "1.1":
            raise self.error(f"unsupported schema version {version}: only 1.1 is supported")
        self.advance()
        types: dict[str, TypeDefinition] = {}
        while self.token.kind != "end":
            if self.at("condition"):
                raise self.error("conditions are not supported")
            if self.at("extend"):
                raise self.error("modules are not supported")
            if not self.at("type"):
                raise self.error(f"expected 'type' or 'define', found {self.token}")
            type_def = self.parse_type()
            if type_def.name in types:
                raise ModelError(f"type '{type_def.name}' is defined twice", type_def.line)
            types[type_def.name] = type_def
        return Model(types)

    def parse_type(self) -> TypeDefinition:
        line = self.expect("type").line
        name = self.expect_name("a type name")
        relations: dict[str, Relation] = {}
        if self.at("relations"):
            self.advance()
            if not self.at("define"):
                raise self.error(f"expected 'define', found {self.token}")
            while self.at("define"):
                relation = self.parse_relation()
                if relation.name in relations:
                    raise ModelError(
                        f"relation '{relation.name}' of type '{name}' is defined twice",
                        relation.line,
                    )
                relations[relation.name] = relation
        return TypeDefinition(name, relations, line)

    def parse_relation(self) -> Relation:
        line = self.expect("define").line
        name = self.expect_name("a relation name")
        self.expect(":")
        return Relation(name, self.parse_expression(), line)

    def parse_expression(self) -> Rewrite:
        first = self.parse_operand()
        if self.at("or") or self.at("and"):
            operator = self.token.text
            children = [first]
            while self.at(operator):
                self.advance()
                children.append(self.parse_operand())
            self.reject_mixed_operators()
            return Union(tuple(children)) if operator == "or" else Intersection(tuple(children))
        if self.at("but"):
            self.advance()
            self.expect("not")
            subtract = self.parse_operand()
            self.reject_mixed_operators()
            return Exclusion(first, subtract)
        return first

    def reject_mixed_operators(self) -> None:
        if self.at("or") or self.at("and") or self.at("but"):
            raise self.error("use parentheses to combine 'or', 'and' and 'but not'")

    def parse_operand(self) -> Rewrite:
        if self.at("["):
            return self.parse_direct()
        if self.at("("):
            self.advance()
            expression = self.parse_expression()
            self.expect(")")
            return expression
        relation = self.expect_name("a relation name, '[' or '('")
        if self.at("from"):
            self.advance()
            return TupleToUserset(relation, self.expect_name("a relation name"))
        return Computed(relation)

    def parse_direct(self) -> Direct:
        self.expect("[")
        restrictions = [self.parse_restriction()]
        while self.at(","):
            self.advance()
            restrictions.append(self.parse_restriction())
        self.expect("]")
        return Direct(tuple(restrictions))

    def parse_restriction(self) -> TypeRestriction:
        type_name = self.expect_name("a type name")
        if self.at(":"):
            raise self.error(f"wildcards ('{type_name}:*') are not supported")
        relation = None
        if self.at("#"):
            self.advance()
            relation = self.expect_name("a relation name")
        if self.at("with"):
            raise self.error("conditions are not supported")
        return TypeRestriction(type_name, relation)


def parse_model(text: str) -> Model:
    """Parse an authorization model.

    Args:
        text: the model in the OpenFGA modeling language.

    Returns:
        The model's syntax tree.

    Raises:
        ModelError: the text is not a valid model in the supported subset.
    """
    return _Parser(text).parse_model()
