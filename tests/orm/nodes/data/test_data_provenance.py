###########################################################################
# Copyright (c), The AiiDA team. All rights reserved.                     #
# This file is part of the AiiDA code.                                    #
#                                                                         #
# The code is hosted on GitHub at https://github.com/aiidateam/aiida-core #
# For further information on the license, see the LICENSE.txt file        #
# For further information please visit http://www.aiida.net               #
###########################################################################
"""Regression tests for data queries and container behavior at provenance boundaries."""

import pytest

from aiida.common.exceptions import IncompatibleStorageSchema
from aiida.orm import (
    CalcJobNode,
    Data,
    DataContainer,
    DataDict,
    DataList,
    Dict,
    Int,
    QueryBuilder,
    Str,
)


def test_load_node_class():
    """Type-string resolution keeps legacy strings."""
    from aiida.orm.utils.node import load_node_class

    assert load_node_class(DataList.class_node_type) is DataList
    assert load_node_class(DataDict.class_node_type) is DataDict
    assert load_node_class('data.Data.') is Data
    assert load_node_class('data.core.int.Int.') is Int
    # The removed ``Code`` plugin still raises instead of silently falling back.
    with pytest.raises(IncompatibleStorageSchema):
        load_node_class('data.core.code.Code.')
    # Unknown ``data.`` type strings keep the legacy ``Data`` fallback without warning.
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter('error')
        assert load_node_class('data.core.unknown.Unknown.') is Data


def test_querybuilder_data_includes_containers(aiida_profile_clean):
    """``Data`` matches all data nodes and ``DataContainer`` matches only containers."""
    Int(1).store()
    DataList([Int(2)]).store()
    DataDict({'a': Int(3)}).store()

    # Owned children are ``DbNode`` rows too, so they match data queries as well: one standalone ``Int`` plus
    # two containers plus their two owned ``Int`` children.
    assert QueryBuilder().append(Data).count() == 5
    containers = QueryBuilder().append(DataContainer, project='*').all(flat=True)
    assert len(containers) == 2
    assert {type(node) for node in containers} == {DataList, DataDict}
    assert QueryBuilder().append(DataList).count() == 1
    assert QueryBuilder().append(DataDict).count() == 1
    assert QueryBuilder().append(DataList, subclassing=False).count() == 1
    assert {type(node) for (node,) in QueryBuilder().append(Data, project='*').all()} == {
        Int,
        DataList,
        DataDict,
    }
    # Stored type strings are unchanged legacy identifiers.
    assert DataList.class_node_type == 'data.core.data_list.DataList.'
    assert DataDict.class_node_type == 'data.core.data_dict.DataDict.'
    assert Data.class_node_type == 'data.Data.'


def test_querybuilder_data_subclass_excludes_containers(aiida_profile_clean):
    """A ``Data`` subclass query never returns containers sharing the ``data.`` prefix."""
    Int(1).store()
    DataList([Int(2)]).store()

    # The owned ``Int`` child matches too, but no container ever matches a ``Data`` subclass query.
    assert QueryBuilder().append(Int).count() == 2
    assert {type(node) for (node,) in QueryBuilder().append(Int, project='*').all()} == {Int}
    assert QueryBuilder().append(Str).count() == 0
    assert QueryBuilder().append(Dict).count() == 0


def test_process_ports_accept_data_and_containers():
    """Process ports declared with ``Data`` accept data and containers alike."""
    from aiida.engine.processes.ports import InputPort

    port = InputPort('port', valid_type=Data)
    assert port.validate(Int(1)) is None
    assert port.validate(DataList([Int(1)])) is None
    assert port.validate(DataDict({'a': Int(1)})) is None


def test_infer_data_node_types():
    """Type inference preserves the declared data class."""
    from aiida.engine.processes.ports import _infer_node_types

    assert _infer_node_types(Data) == (Data,)
    assert _infer_node_types(Int) == (Int,)
    assert _infer_node_types(DataContainer) == (DataContainer,)


def test_links_accept_containers():
    """Provenance link validation treats containers like data at the boundary."""
    from aiida.common.links import LinkType
    from aiida.orm.utils.links import validate_link

    source = CalcJobNode()
    target = DataList([Int(1)])
    validate_link(source, target, LinkType.CREATE, 'result')
    validate_link(target, source, LinkType.INPUT_CALC, 'input')


def test_calcfunction_container_output(aiida_profile_clean):
    """A ``calcfunction`` can return a container and the launcher-equivalent filter finds it."""
    from aiida.engine import calcfunction, run_get_node

    @calcfunction
    def make_list():
        return DataList([Int(1), Int(2)])

    results, node = run_get_node(make_list)
    assert isinstance(results, DataList)
    assert results.is_stored

    # This mirrors ``ProcessLauncher`` for finished processes: outputs are collected as data nodes.
    outputs = {
        entry.link_label: entry.node
        for entry in node.base.links.get_outgoing(node_class=Data, include_container_members=False)
    }
    assert set(outputs) == {'result'}
    assert isinstance(outputs['result'], DataList)
    assert outputs['result'].uuid == results.uuid
    # The stored container plus its two owned children are all data-node rows.
    assert QueryBuilder().append(Data).count() == 3


def test_create_links_for_nested_members():
    """Every newly created member has its own CREATE link, but only the root is an output port."""
    from aiida.common.links import LinkType
    from aiida.engine import calcfunction, run_get_node
    from aiida.orm import load_node

    @calcfunction
    def make_summary():
        return DataDict({'numbers': DataList([Int(1)])})

    summary, calculation = run_get_node(make_summary)
    numbers = summary['numbers']
    leaf = load_node(numbers[0].pk)

    for node in (summary, numbers, leaf):
        assert node.base.links.get_incoming(link_type=LinkType.CREATE).one().node == calculation
        assert node.creator == calculation
    assert set(calculation.outputs) == {'result'}


def test_input_calc_links_for_nested_members():
    """Nested containers, owned leaves, and references are dependencies, not separate ports."""
    from aiida.common.links import LinkType
    from aiida.engine import calcfunction

    @calcfunction
    def consume(first, second):
        return Int(first[0][0].value + second[1].value)

    referenced = Int(2).store()
    container = DataList([DataList([Int(1)]), referenced])
    result, calculation = consume.run_get_node(container, container)

    assert result.value == 3
    assert set(calculation.inputs) == {'first', 'second'}
    assert calculation.inputs.first.uuid == calculation.inputs.second.uuid == container.uuid
    inputs = calculation.base.links.get_incoming(link_type=LinkType.INPUT_CALC).all_nodes()
    assert sorted(node.uuid for node in inputs) == sorted(
        [container.uuid, container.uuid, container[0].uuid, container[0][0].uuid, referenced.uuid]
    )


def test_ensure_standalone_rejects_deleted_node():
    """A retained handle to a deleted node is not a standalone input."""
    from aiida.common.exceptions import NotExistent
    from aiida.orm.nodes.data.container import ensure_standalone
    from aiida.tools import delete_nodes

    node = Int(1).store()
    pk = node.pk
    # Keep the handle's primary key even when the session deletes the row.
    node.backend.get_session().expunge(node.backend_entity.bare_model)
    assert delete_nodes([pk], dry_run=False) == ({pk}, True)

    assert node.is_stored
    with pytest.raises(NotExistent, match=f'Node {pk} does not exist'):
        ensure_standalone(node)


def test_ensure_standalone_propagates_ownership_query_failure(monkeypatch):
    """A failed ownership query must not pass an owned child through unchanged."""
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import Session

    from aiida.orm.nodes.data.container import ensure_standalone

    container = DataList([Int(1)]).store()
    child = container[0]
    error = OperationalError('SELECT owner_id', None, RuntimeError('database unavailable'))

    def fail_query(*args, **kwargs):
        raise error

    monkeypatch.setattr(Session, 'query', fail_query)
    with pytest.raises(OperationalError) as raised:
        ensure_standalone(child)
    assert raised.value is error


def test_calcfunction_owned_child_output(aiida_profile_clean):
    """Returning an owned container child records a standalone copy; the caller handle stays usable."""
    from aiida.engine import calcfunction, run_get_node
    from aiida.orm.nodes.data.container import is_owned

    @calcfunction
    def take_first(container: DataList):
        child = container[0]
        assert is_owned(child)
        return child

    source = DataList([Int(1), Int(2)])
    results, node = run_get_node(take_first, container=source)
    recorded = node.base.links.get_outgoing().get_node_by_label('result')

    assert recorded.is_stored
    assert not is_owned(recorded)
    assert not is_owned(results)
    assert recorded.value == 1
    # The recorded node is exactly what the process output link points to.
    assert recorded.uuid == node.base.links.get_outgoing().get_node_by_label('result').uuid
    assert results.uuid == recorded.uuid
    assert results.creator == node


@pytest.mark.usefixtures('aiida_profile_clean')
def test_calcfunction_input_owned_child_copied():
    """An owned child passed as input executes as the recorded standalone copy."""
    from aiida.engine import calcfunction
    from aiida.orm.nodes.data.container import is_owned

    container = DataList([Int(1)]).store()
    child = container[0]
    received_uuids = []

    @calcfunction
    def copy_input(x):
        received_uuids.append(x.uuid)
        return x.clone()

    out, calc = copy_input.run_get_node(child)
    assert out.value == 1
    recorded = calc.inputs.x
    assert received_uuids == [recorded.uuid]
    assert recorded.value == 1
    assert recorded.uuid != child.uuid  # independent standalone copy recorded
    assert recorded.is_stored
    assert not is_owned(recorded)


@pytest.mark.usefixtures('aiida_profile_clean')
@pytest.mark.parametrize('port', ['nested.value', 'literal__value'])
def test_owned_output_preserves_port_path(port):
    """The caller receives the recorded copy at the original output port."""
    from aiida.common.links import LinkType
    from aiida.engine import calcfunction

    @calcfunction
    def first(container):
        return {port: container[0]}

    container = DataList([Int(7)]).store()
    outputs, calc = first.run_get_node(container)
    recorded = calc.base.links.get_outgoing(link_type=LinkType.CREATE).one()
    if port == 'nested.value':
        assert set(outputs) == {'nested'}
        assert set(outputs['nested']) == {'value'}
        output = outputs['nested']['value']
        assert recorded.link_label == 'nested__value'
    else:
        assert set(outputs) == {port}
        output = outputs[port]
        assert recorded.link_label == port
    assert output.uuid == recorded.node.uuid != container[0].uuid


@pytest.mark.usefixtures('aiida_profile_clean')
def test_workfunction_rejects_owned_child_output():
    """Workfunctions must return the container, not an owned child."""
    from aiida.common.exceptions import InvalidOperation
    from aiida.engine import workfunction

    @workfunction
    def first(container):
        return container[0]

    container = DataList([Int(1)]).store()
    with pytest.raises(InvalidOperation, match='cannot return an owned container child'):
        first(container)
