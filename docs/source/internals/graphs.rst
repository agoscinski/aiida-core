.. _internal_architecture:graphs:

Graph internals
===============

Ports and bindings
------------------

A **port** declares an input or output endpoint and its contract.
A **binding** records what supplies a value, such as a graph input or an earlier task output.

.. code-block:: python

    prepared = prepare(structure=original)
    return expand(structure=prepared)

``expand(structure=prepared)`` is a **call site**, meaning a particular call in the graph source.
The assignment to ``prepared`` binds a name to the result of a different call site.
The compiler lowers each call site to a graph step.
Branches and loops also become graph steps, but they are not call sites.

In the call to ``expand``, ``structure`` is the input port and ``prepared`` refers to the output of ``prepare``.
The compiler adds a **value dependency** to ``GraphIR`` from the output port of ``prepare`` to the input port of ``expand`` without running either task.
A value dependency can also come from a graph input, such as ``original`` supplying ``prepare``; in that case there is no producing step to wait for.
Literal inputs are stored directly on the step and do not need a dependency.
An **ordering dependency**, such as one added by ``after=``, has no ports: it enforces execution order without passing a value.

For writable inputs, the destination port declares ``PortField(mutable=True)``, but the graph checks permission on the binding that supplies it.
For example, a caller can pass the same node to two graph inputs even if only one is declared writable.
The two bindings still have different permissions even though they resolve to the same UUID.
If a branch selects between them, the scheduler checks the selected binding before dispatching the task.
The task receives an unstored copy, and its provenance input link still points to the original node.

Lowering graph source
---------------------

The compiler walks the Python abstract syntax tree (AST), resolving names, call targets, and types as it builds ``GraphIR``.
A task call becomes a process step; a computation such as ``prepare(x) + 1`` puts the addition in an expression step and adds a dependency on the output of ``prepare``.
Nested Python operations stay in the same expression step unless a process call needs one of their results as an input.
An assignment records the resulting reference under the assigned name so later statements can use it.

From source to ``GraphIR``
~~~~~~~~~~~~~~~~~~~~~~~~~~

This example combines all five step kinds: a task call, a subgraph call, an expression, a branch, and a loop.
Save it in an importable Python module so that the task definitions can be resolved when the graph runs.

.. code-block:: python

    from aiida.engine import graph, task


    @task
    def add(x: int, y: int) -> int:
        return x + y


    @task
    def above_zero(value: int) -> bool:
        return value > 0


    @graph
    def decrement(value: int) -> int:
        return add(x=value, y=-1)


    @graph
    def example(value: int, fallback: int, running: bool = False):
        initial = add(x=value * 2, y=1)
        if initial > 2:
            current = decrement(value=initial)
        else:
            current = fallback
        while running:
            current = decrement(value=current)
            running = above_zero(value=current)
        return {'summary': {'initial': initial, 'final': current}, 'fallback': fallback}


    template = example.build()

``build()`` parses the source and lowers the declarations without calling ``add``, ``above_zero``, or any graph body as ordinary Python.
It first builds ``input_declaration``, a port namespace with required ``value`` and ``fallback`` inputs and a ``running`` input defaulting to ``False``.
The lowering scope initially binds each parameter name to an endpoint at the graph boundary.

Steps and dependencies
^^^^^^^^^^^^^^^^^^^^^^

The top-level ``steps`` tuple contains the following entries in lowering order.
Names such as ``expression`` are generated step names, not the names of Python variables.

.. list-table::
   :header-rows: 1
   :widths: 22 22 56

   * - Step
     - IR kind
     - What it contains
   * - ``expression``
     - ``ExprStep``
     - An expression tree multiplying an input operand by the literal ``2``, with the operand's type in ``input_type``.
   * - ``add``
     - ``TaskCall``
     - A ``TaskIR`` with the executor reference and port contracts for ``add``, and the literal ``y=1`` in the step's ``inputs``.
   * - ``expression_2``
     - ``ExprStep``
     - An expression tree comparing the output of ``add`` with ``2`` and producing a boolean.
   * - ``branch_3``
     - ``BranchControl``
     - A predicate endpoint at ``expression_2.result`` and the two arm templates in ``body`` and ``otherwise``.
   * - ``loop_5``
     - ``LoopControl``
     - A body template that takes and returns ``current`` and ``running``, with ``condition_port='running'`` and a maximum iteration count.

``dependencies`` records where step inputs come from.
For example, the input ``value`` supplies ``expression.operand_0`` through a dependency with ``source=Source.GRAPH_INPUT``, and a dependency from ``expression.result`` supplies ``add.x``.
There is no dependency for ``add.y``: the value ``1`` is saved directly on the step.
Likewise, the literal ``2`` in ``value * 2`` is part of the expression tree, not a separate step.

The assignment to ``initial`` binds that name to ``add.result`` in the lowering scope; it does not create another step.
The comparison captures that same endpoint as an operand.
Unlike an ordinary step input, the branch predicate is stored on ``BranchControl`` itself, so the predicate producer still counts as a predecessor without being wired to either arm.

Nested templates and scopes
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Each branch arm has its own lowering scope and becomes its own ``GraphIR``.
The true arm reads ``initial`` from the enclosing scope, so lowering makes it a captured input and wires it to ``add.result`` in the enclosing graph.
The true arm contains a ``GraphCall`` for ``decrement``; that step in turn holds the lowered ``decrement`` template, with its own ``TaskCall`` to ``add``.
The false arm captures ``fallback`` instead and contains no steps: its output points straight to that arm's input.
Both arms expose the name ``current``, so lowering binds ``current`` in the outer scope to ``branch_3.current`` without exposing either arm's internal names.

The loop takes the initial ``current`` from the branch and ``running`` from the graph boundary.
Its body template first calls ``decrement`` and then supplies the updated ``current`` to ``above_zero``.
It returns both carried names, which must be compatible with their initial contracts: a loop might return the initial values without entering, or feed the body's values back into another iteration.
After lowering the loop, the outer scope binds both names to the loop's outputs, even though the graph's final return only uses ``current``.

Outputs, metadata, and execution
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``outputs`` is a tree of named endpoints, not a set of steps to run.
In this example ``summary.initial`` points to ``add.result``, ``summary.final`` points to ``loop_5.current``, and ``fallback`` points directly to the graph input of the same name.
A leaf ``Endpoint`` with no step name refers to a graph input; the nested ``summary`` mapping only groups the endpoints and does not create a data node.
The graph derives its output port declarations from this tree and the source contracts.

The remaining ``GraphIR`` fields describe the template itself.
``identifier`` identifies the source declaration as ``module:example``, and ``version`` identifies the serialized IR format.
``output_typehints`` is empty for this mapping return; by contrast, the nested ``decrement`` template carries the ``int`` return annotation as a type hint for its single ``result`` output.

Construction validates the finished template, including dependency endpoints, types, cycles, and the contracts of the nested bodies.
``GraphIR.to_dict()`` serializes it for storage, keeping boundary wiring under ``inputs`` and step-to-step wiring under ``dependencies``; the stored ``tasks`` key holds all step kinds, not just task calls.

The runner consumes the finished ``GraphIR`` without needing the Python AST.
It evaluates expression steps without launching processes and dispatches task and subgraph calls when their inputs are ready.
For a branch it resolves the predicate first and waits only for captures of the selected arm; for a loop it passes through the initial state when the condition is false and otherwise uses each completed body's outputs to decide whether to continue.
The final return resolves the output tree to existing nodes.
