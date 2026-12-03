.. _reference:graph_python:

Python expressions in graphs
============================

A ``@graph`` body supports a subset of Python expressions.
The graph runner evaluates these expressions without launching child processes.
Module-level code and ``@task`` bodies still run as ordinary Python.
For process calls, port declarations, and workflow control flow, see :ref:`topics:workflows:graphs`.

Scalar operators
----------------

Arithmetic accepts plain integers and finite floats (or their corresponding AiiDA scalar nodes).
True division returns a float; other numeric operators return an integer for two integers and a float if either operand is a float.
``+`` also accepts two strings, or one integer and one boolean (producing an integer).
``**``, ``<<`` and ``>>`` require integer operands and an exponent or shift amount between 0 and 1024, inclusive.
Division by zero, non-finite numeric inputs or results, and out-of-range exponents or shift amounts fail at runtime.
Ordering compares only numbers; equality accepts two numbers, two booleans, or two strings.
Comparison results are native booleans, and arithmetic and comparison results can be restored from checkpoints without reevaluating their operands.
``is`` and ``is not`` also compare a present enum wire with a declared enum member; a stored ``EnumData`` is compared by enum identity and member name rather than node identity.
The registered ``.value`` projection exposes the native value of a declared ``orm.Int``, ``orm.Float``, ``orm.Bool`` or ``orm.Str`` without enabling arbitrary node attributes.

Short-circuit expressions
-------------------------

``not``, ``and`` and ``or`` accept non-nullable boolean operands and produce native booleans, not the original operands.
The condition of a ternary must be boolean, and both arms must have the same non-nullable scalar type (integer, float, boolean, string or bytes).
A ternary unwraps scalar nodes and produces a native value of that type.
A comparison chain evaluates each operand at most once and stops at the first false comparison.
Expressions that may be skipped cannot contain process calls; use a previously bound wire or a workflow branch instead.
Skipped inline operations cannot fail because they are not evaluated, and live computed results are saved normally at checkpoints.

Typed collections and builtins
------------------------------

Lists require integer indices and string-keyed mappings require string keys.
Neither untyped collections nor nullable collection unions declare enough information to index their elements.
List and string slices accept integer bounds and steps or ``None``; a list slice produces a new native list without changing the original.
Missing keys, out-of-range indices and a zero slice step fail at execution.
``in`` and ``not in`` support compatible scalar membership in typed lists, key membership in typed mappings, substring tests, and integer membership in ranges.
Booleans do not compare equal to integers in membership tests.
An inline display infers its member contract from its values.
When passing a dict display directly to a fixed port namespace, the namespace syntax still applies.

Builtins bind against the resolved Python builtin; merely naming a user function ``len``, for example, does not register it.
``len``, ``abs`` and ``sum`` each take one positional operand, and ``bytes(text, encoding)`` takes two.
``sum`` starts with integer zero and requires finite numbers; the result can be an integer even for a float list if it is empty.
``bytes`` permits only ``ascii``, ``utf-8`` and ``latin-1``, with strict encoding errors.
Live native lists, dicts, and bytes use the same checkpoints as other inline results.

Comprehensions
--------------

List and dict comprehensions support one synchronous iteration clause and any number of boolean filters.
The target is a local name; a typed mapping's registered ``items()`` supplies two local names in a pair.
Typed mappings iterate over their string keys by default, and ``range`` takes one to three integer arguments.
Sources are limited to 100,000 entries per comprehension.
Bodies and filters can use previously computed wires but cannot contain process calls.
The runner evaluates only entries passing the filters, producing a new native list or dict.
An items snapshot can be bound to a name and restored from a checkpoint; it is not a live view or a port type.

Formatting
----------

F-strings interpolate non-nullable integers, finite floats, booleans and strings, including their AiiDA node equivalents.
The format spec must be literal: an empty spec uses the native default, ``s`` accepts strings, ``d`` accepts integers, and ``.0f`` through ``.12f`` accept numbers.
Conversion flags and nested replacements in format specs are not supported.
Formatting produces native text that can feed a task input and survive a checkpoint.

Registered string methods
-------------------------

A registered string operation can consume the output of a task and supply an input to another task:

.. code-block:: python

   from aiida.engine import graph, task


   @task
   def read_label() -> str:
       return 'Ready'


   @task
   def is_ready(label: str) -> bool:
       return label == 'ready'


   @graph
   def check_label() -> bool:
       return is_ready(label=read_label().lower())

``lower()`` takes no arguments and returns a native ``str``.
``startswith(prefix)`` takes exactly one positional string and returns a native ``bool``; tuple prefixes, offsets and keyword arguments are not supported.
The receiver and prefix must be declared non-nullable strings (native ``str`` or ``orm.Str``).
Unsupported methods, argument syntax and declared types are rejected at build time.
Only the declared tasks run as child processes, and the graph returns the output node from ``is_ready``.
If an inline result is live at a checkpoint, resuming uses its saved native value without rerunning the producer.
