.. _reference:graph_python:

Python expressions in graphs
============================

A ``@graph`` body supports a subset of Python expressions.
The graph runner evaluates these expressions without launching child processes.
Module-level code and ``@task`` bodies still run as ordinary Python.
For process calls, port declarations, and workflow control flow, see :ref:`topics:workflows:graphs`.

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
