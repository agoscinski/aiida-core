###########################################################################
# Copyright (c), The AiiDA team. All rights reserved.                     #
# This file is part of the AiiDA code.                                    #
#                                                                         #
# The code is hosted on GitHub at https://github.com/aiidateam/aiida-core #
# For further information on the license, see the LICENSE.txt file        #
# For further information please visit http://www.aiida.net               #
###########################################################################
"""Value expressions independent of graph source syntax and scheduling."""

from __future__ import annotations

import base64
import binascii
import math
import operator
import typing as t
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum

from typing_extensions import assert_never

from aiida.common.exceptions import GraphRuntimeError, GraphTypeCheckError
from aiida.engine.processes.graphs.inputs import _at
from aiida.engine.processes.graphs.shapes import LeafShape, NamespaceShape, Shape, shape_at
from aiida.orm.nodes.data.float import Float
from aiida.orm.nodes.data.int import Int

Scalar: t.TypeAlias = bool | int | float | str | bytes | None


@dataclass(frozen=True, kw_only=True)
class Literal:
    """A plain scalar value, without a serializer or executable payload."""

    value: Scalar

    def __post_init__(self) -> None:
        if self.value is None or type(self.value) in (bool, int, str, bytes):
            return
        if type(self.value) is float and math.isfinite(self.value):
            return
        msg = f'an inline literal must be a finite plain scalar, not {self.value!r}.'
        raise GraphTypeCheckError(msg)


@dataclass(frozen=True, kw_only=True)
class Reference:
    """A dotted path into the expression's bound inputs, read as an alias."""

    path: str

    def __post_init__(self) -> None:
        if any(not part for part in self.path.split('.')):
            msg = f'an expression reference names a dotted input path, not {self.path!r}.'
            raise GraphTypeCheckError(msg)


class BinaryOperator(str, Enum):
    """Stable names for the binary operations understood by the evaluator."""

    ADD = 'add'
    SUBTRACT = 'subtract'
    MULTIPLY = 'multiply'


@dataclass(frozen=True, kw_only=True)
class BinaryOperation:
    """Apply an operator to two Python expressions without scheduling either operand."""

    operation: BinaryOperator
    left: PythonExpression
    right: PythonExpression


PythonExpression: t.TypeAlias = Literal | Reference | BinaryOperation


def _numeric_types(shape: Shape) -> tuple[type, ...]:
    if (
        not isinstance(shape, LeafShape)
        or not shape.required
        or not shape.types
        or any(kind not in (int, float, Int, Float) for kind in shape.types)
    ):
        msg = 'inline arithmetic requires non-optional int or float operands.'
        raise GraphTypeCheckError(msg)
    return tuple(float if kind in (float, Float) else int for kind in shape.types)


def infer_binary_shape(left: Shape, right: Shape) -> LeafShape:
    """Check numeric operands and derive the result contract in either IR."""
    left_types, right_types = _numeric_types(left), _numeric_types(right)
    if float not in left_types and float not in right_types:
        return LeafShape(types=(int,))
    return LeafShape(types=(int, float) if int in left_types and int in right_types else (float,))


def infer_expression(expression: PythonExpression, scope: NamespaceShape) -> LeafShape:
    """Derive a leaf result from the expression and its declared input scope."""
    if isinstance(expression, Literal):
        return LeafShape(types=(type(expression.value),), required=expression.value is not None)
    if isinstance(expression, Reference):
        shape = shape_at(scope, expression.path)
        if shape is None:
            msg = f'inline reference `{expression.path}` does not name a declared input.'
            raise GraphTypeCheckError(msg)
        if not isinstance(shape, LeafShape):
            msg = f'inline reference `{expression.path}` must select a value, not a namespace.'
            raise GraphTypeCheckError(msg)
        return LeafShape(types=shape.types, required=shape.required)
    if isinstance(expression, BinaryOperation):
        return infer_binary_shape(infer_expression(expression.left, scope), infer_expression(expression.right, scope))
    assert_never(expression)


def dump_expression(expression: PythonExpression) -> dict[str, object]:
    """Serialize an expression as plain JSON data."""
    if isinstance(expression, Literal):
        if isinstance(expression.value, bytes):
            return {'kind': 'bytes', 'base64': base64.b64encode(expression.value).decode('ascii')}
        return {'kind': 'literal', 'value': expression.value}
    if isinstance(expression, Reference):
        return {'kind': 'ref', 'path': expression.path}
    if isinstance(expression, BinaryOperation):
        return {
            'kind': 'binary',
            'operation': expression.operation.value,
            'left': dump_expression(expression.left),
            'right': dump_expression(expression.right),
        }
    assert_never(expression)


def load_expression(data: object) -> PythonExpression:
    """Rebuild a known expression, without resolving any runtime callables."""
    if isinstance(data, Mapping):
        if data.get('kind') == 'literal' and 'value' in data:
            return Literal(value=data['value'])
        if data.get('kind') == 'ref' and isinstance(path := data.get('path'), str):
            return Reference(path=path)
        if data.get('kind') == 'binary' and 'left' in data and 'right' in data:
            try:
                operation = BinaryOperator(data.get('operation'))
            except ValueError as exception:
                msg = 'unsupported inline binary operator.'
                raise GraphTypeCheckError(msg) from exception
            return BinaryOperation(
                operation=operation, left=load_expression(data['left']), right=load_expression(data['right'])
            )
        if data.get('kind') == 'bytes' and isinstance(encoded := data.get('base64'), str):
            try:
                return Literal(value=base64.b64decode(encoded, validate=True))
            except (ValueError, binascii.Error) as exception:
                msg = 'malformed inline bytes literal; expected base64.'
                raise GraphTypeCheckError(msg) from exception
    msg = f'malformed or unsupported inline expression: {data!r}.'
    raise GraphTypeCheckError(msg)


def evaluate_expression(expression: PythonExpression, scope: Mapping[str, object]) -> object:
    """Evaluate an expression against already-bound step inputs."""
    if isinstance(expression, Literal):
        return expression.value
    if isinstance(expression, Reference):
        try:
            return _at(scope, expression.path)
        except KeyError:
            # An absent optional input simply binds nothing.
            return None
    if isinstance(expression, BinaryOperation):
        left = _number(evaluate_expression(expression.left, scope))
        right = _number(evaluate_expression(expression.right, scope))
        operations = {
            BinaryOperator.ADD: operator.add,
            BinaryOperator.SUBTRACT: operator.sub,
            BinaryOperator.MULTIPLY: operator.mul,
        }
        try:
            return _number(operations[expression.operation](left, right))
        except OverflowError as exception:
            msg = 'inline arithmetic result is outside the supported numeric range.'
            raise GraphRuntimeError(msg) from exception
    assert_never(expression)


def _number(value: object) -> int | float:
    """Normalize only known numeric nodes; never dispatch to user-defined numeric methods."""
    if type(value) in (Int, Float):
        value = t.cast(Int | Float, value).value
    if type(value) is int or (type(value) is float and math.isfinite(value)):
        return value
    msg = 'inline arithmetic requires finite int or float values.'
    raise GraphRuntimeError(msg)
