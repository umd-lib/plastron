from argparse import ArgumentParser, ArgumentError, Namespace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from rdflib import RDF, Graph, Literal, URIRef

from plastron.cli.authorization import AuthorizationOperation
from plastron.cli.commands.authorize import Command, configure_cli, AgentAction
from plastron.models.acl import ACL, AccessMode
from plastron.namespaces import acl, ipgroup, rdfs, webac, foaf
from plastron.rdfmapping.graph import TrackChangesGraph


def create_parser():
    parser = ArgumentParser()
    subparsers = parser.add_subparsers()
    configure_cli(subparsers)

    return parser


def graph_with_acl(acl_uri):
    source = Graph()
    source.add((URIRef(acl_uri), RDF.type, webac.Acl))

    graph = TrackChangesGraph()
    graph.parse(data=source.serialize(format='turtle'), format='turtle')

    return ACL(uri=URIRef(acl_uri), graph=graph)


def add_existing_triples(graph, *triples):
    for triple in triples:
        graph.add(triple)
        graph.original.add(triple)


def setup_command(acl_uri='http://localhost:8080/fcrepo/rest/resource/fcr:acl', authorization=None):
    resource = Mock(url='http://localhost:8080/fcrepo/rest/resource')
    resource.get_acl.return_value = authorization

    acl_resource = authorization or Mock(url=acl_uri)
    acl_description = graph_with_acl(acl_uri)
    acl_resource.url = acl_uri
    acl_resource.describe.return_value = acl_description

    repo = Mock()
    repo.get_resource.return_value = resource
    repo.create.return_value = acl_resource
    resource.repo = repo

    return Command(SimpleNamespace(repo=repo)), repo, resource, acl_resource, acl_description


def test_authorize_parser_accepts_multiple_agents_for_modes():
    args = create_parser().parse_args(
        [
            'authorize',
            '/resource',
            '--read',
            'ipgroup:world',
            'foaf:Agent',
            '--no-write',
            'foaf:Person',
        ]
    )

    assert args.authorization_operations == [
        AuthorizationOperation(mode=AccessMode.READ, op='add', agents=[ipgroup.world, foaf.Agent]),
        AuthorizationOperation(mode=AccessMode.WRITE, op='remove', agents=[foaf.Person]),
    ]


def test_authorize_parser_accepts_resource_path_after_agents():
    args = create_parser().parse_args(
        ['authorize', '--append', 'ipgroup:mckeldin-library', '/dc/2026/1']
    )

    assert args.path == '/dc/2026/1'
    assert args.authorization_operations == [AuthorizationOperation(mode=AccessMode.APPEND, op='add', agents=[ipgroup['mckeldin-library']])]


def test_authorize_adds_canonical_fragment_with_label_and_agents():
    command, repo, resource, acl_resource, description = setup_command()
    args = create_parser().parse_args(['authorize', '/resource', '--read', 'ipgroup:world'])

    command(args)

    authorization_uri = URIRef(f'{acl_resource.url}#read')

    assert set(description.graph.objects(authorization_uri, acl.agent)) == {ipgroup.world}

    assert (authorization_uri, RDF.type, acl.Authorization) in description.graph
    assert (authorization_uri, rdfs.label, Literal('Read Authorization')) in description.graph
    assert (authorization_uri, acl.mode, acl.Read) in description.graph
    assert (authorization_uri, acl.accessTo, URIRef(resource.url)) in description.graph

    acl_resource.update.assert_called_once()
    repo.create.assert_called_once()
    create_call = repo.create.call_args.kwargs

    assert create_call['url'] == f'{resource.url}/fcr:acl'
    assert create_call['headers'] == {'Content-Type': 'text/turtle'}

    created_graph = Graph().parse(data=create_call['data'], format='turtle')
    assert any(created_graph.triples((None, RDF.type, webac.Acl)))


def test_authorize_removes_an_agent_but_preserves_the_other_agents():
    existing_acl = Mock(url='http://localhost:8080/fcrepo/rest/resource/fcr:acl')
    command, _, _, acl_resource, description = setup_command(authorization=existing_acl)
    authorization_uri = URIRef(f'{acl_resource.url}#read')
    add_existing_triples(
        description.graph,
        (authorization_uri, RDF.type, acl.Authorization),
        (authorization_uri, acl.agent, ipgroup.world),
        (authorization_uri, acl.agent, URIRef('http://example.org/staff')),
    )

    args = create_parser().parse_args(['authorize', '/resource', '--no-read', 'ipgroup:world'])
    command(args)

    assert set(description.graph.objects(authorization_uri, acl.agent)) == {URIRef('http://example.org/staff')}
    assert (authorization_uri, acl.agent, ipgroup.world) in description.graph.deletes
    acl_resource.update.assert_called_once()


def test_authorize_removes_fragment_when_its_last_agent_is_removed():
    existing_acl = Mock(url='http://localhost:8080/fcrepo/rest/resource/fcr:acl')
    command, _, _, acl_resource, description = setup_command(authorization=existing_acl)
    authorization_uri = URIRef(f'{acl_resource.url}#read')
    add_existing_triples(
        description.graph,
        (authorization_uri, RDF.type, acl.Authorization),
        (authorization_uri, rdfs.label, Literal('Read Authorization')),
        (authorization_uri, acl.agent, ipgroup.world),
        (authorization_uri, acl.mode, acl.Read),
        (authorization_uri, acl.accessTo, URIRef('http://example.org/resource')),
    )

    args = create_parser().parse_args(['authorize', '/resource', '--no-read', 'ipgroup:world'])
    command(args)

    assert not list(description.graph.triples((authorization_uri, None, None)))
    acl_resource.update.assert_called_once()


def test_authorize_creates_acl_only_when_adding_authorizations():
    command, repo, resource, acl_resource, _ = setup_command(authorization=None)
    args = create_parser().parse_args(['authorize', '/resource', '--no-read', 'ipgroup:world'])

    command(args)

    repo.create.assert_not_called()
    acl_resource.update.assert_not_called()


def test_authorize_requires_at_least_one_mode_option():
    command, *_ = setup_command()
    args = create_parser().parse_args(['authorize', '/resource'])

    with pytest.raises(RuntimeError, match='At least one authorization option'):
        command(args)


def test_authorize_requires_resource_path():
    command, *_ = setup_command()
    args = create_parser().parse_args(['authorize', '--read', 'ipgroup:world'])

    with pytest.raises(RuntimeError, match='Resource path is required'):
        command(args)


def test_agent_action_requires_least_one_agent_option():
    action = AgentAction(dest='authorization_operations', op='add', mode='read', option_strings=[])
    with pytest.raises(ArgumentError, match='at least one agent must be specified'):
        action(ArgumentParser(), Namespace(), values=[])


def test_authorize_agent_list_cannot_contain_empty_values(capsys):
    command, *_ = setup_command()
    with pytest.raises(SystemExit):
        create_parser().parse_args(['authorize', '--read', 'ipgroup:mckeldin-staff,,ipgroup:hornbake-staff'])

    (_out, err) = capsys.readouterr()
    assert 'agent list cannot contain empty values' in err
