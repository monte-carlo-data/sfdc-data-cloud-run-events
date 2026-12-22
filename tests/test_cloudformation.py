"""Resolves the CloudFormation template's conditions and rules for given parameter values.

Covers the optional VPC placement: with SubnetIds and SecurityGroupIds empty the resources must be
exactly those of the template without the VPC parts, so upgrading a stack changes nothing.
"""

import copy
import re
from pathlib import Path

import pytest
import yaml

TEMPLATE = Path(__file__).resolve().parent.parent / "deploy/cloudformation/sfdc-run-events.yaml"
NO_VALUE = object()
PSEUDO = {
    "AWS::Partition": "aws",
    "AWS::Region": "us-east-1",
    "AWS::AccountId": "111122223333",
    "AWS::StackName": "example-stack",
}
SUBNETS = "subnet-0123456789abcdef0,subnet-0fedcba9876543210"
GROUPS = "sg-0123456789abcdef0"
EC2_ACTIONS = [
    "ec2:CreateNetworkInterface",
    "ec2:DescribeNetworkInterfaces",
    "ec2:DescribeSubnets",
    "ec2:DeleteNetworkInterface",
    "ec2:AssignPrivateIpAddresses",
    "ec2:UnassignPrivateIpAddresses",
]


class _Loader(yaml.SafeLoader):
    pass


def _intrinsic(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    else:
        value = loader.construct_mapping(node, deep=True)
    if suffix == "Ref":
        return {"Ref": value}
    if suffix == "GetAtt" and isinstance(value, str):
        value = value.split(".", 1)
    return {f"Fn::{suffix}": value}


_Loader.add_multi_constructor("!", _intrinsic)


def _template():
    return yaml.load(TEMPLATE.read_text(), Loader=_Loader)  # noqa: S506 - a SafeLoader subclass


def _params(template, **values):
    params = {name: p.get("Default") for name, p in template["Parameters"].items()}
    params.update(values)
    return params


class _Resolver:
    """Resolves the intrinsics the template uses; resource references are left as they are."""

    def __init__(self, template, params):
        self.params = params
        self.conditions = {}
        for name, expr in template.get("Conditions", {}).items():
            self.conditions[name] = self.resolve(expr)

    def resolve(self, node):
        if isinstance(node, list):
            items = [self.resolve(item) for item in node]
            return [item for item in items if item is not NO_VALUE]
        if not isinstance(node, dict):
            return node
        if len(node) == 1:
            ((key, arg),) = node.items()
            if key == "Ref":
                if arg == "AWS::NoValue":
                    return NO_VALUE
                if arg in self.params:
                    return self.params[arg]
                return PSEUDO.get(arg, node)
            if key == "Condition":
                return self.conditions[arg]
            if key == "Fn::If":
                name, then, other = arg
                return self.resolve(then if self.conditions[name] else other)
            if key == "Fn::Equals":
                left, right = (self.resolve(a) for a in arg)
                return left == right
            if key == "Fn::Not":
                return not self.resolve(arg[0])
            if key == "Fn::And":
                return all(self.resolve(a) for a in arg)
            if key == "Fn::Or":
                return any(self.resolve(a) for a in arg)
            if key == "Fn::Split":
                sep, value = arg
                return self.resolve(value).split(sep)
            if key == "Fn::Sub" and isinstance(arg, str):
                return re.sub(r"\$\{([^}!]+)\}", lambda m: self._sub(m.group(1)), arg)
        out = {}
        for key, value in node.items():
            value = self.resolve(value)
            if value is not NO_VALUE:
                out[key] = value
        return out

    def _sub(self, name):
        if name in self.params:
            return str(self.params[name])
        return PSEUDO.get(name, "${" + name + "}")


def _resolve(template, **values):
    resolver = _Resolver(template, _params(template, **values))
    resources = {}
    for name, resource in template["Resources"].items():
        cond = resource.get("Condition")
        if cond is None or resolver.conditions[cond]:
            resources[name] = resolver.resolve(resource)
    return resolver, resources


def _rules_pass(template, **values):
    resolver = _Resolver(template, _params(template, **values))
    return all(
        resolver.resolve(assertion["Assert"])
        for rule in template.get("Rules", {}).values()
        for assertion in rule["Assertions"]
    )


def _without_vpc(node):
    """The node without its VPC parts: every `!If [UseVpc, x, !Ref AWS::NoValue]` removed."""
    if isinstance(node, list):
        return [_without_vpc(item) for item in node if not _is_vpc_only(item)]
    if isinstance(node, dict):
        return {k: _without_vpc(v) for k, v in node.items() if not _is_vpc_only(v)}
    return node


def _is_vpc_only(node):
    return (
        isinstance(node, dict)
        and list(node) == ["Fn::If"]
        and node["Fn::If"][0] == "UseVpc"
        and node["Fn::If"][2] == {"Ref": "AWS::NoValue"}
    )


def _vpc_statements(resources):
    policy = resources["FunctionRole"]["Properties"]["Policies"][0]["PolicyDocument"]
    return [s for s in policy["Statement"] if s.get("Sid", "").startswith("VpcNetwork")]


def test_without_vpc_values_the_resources_are_those_of_the_template_without_vpc():
    template = _template()
    stripped = _without_vpc(copy.deepcopy(template["Resources"]))
    for name in ("UseVpc", "SubnetIds", "SecurityGroupIds"):
        assert name not in repr(stripped), f"{name} is used outside an `!If [UseVpc, x, NoValue]`"

    _, resources = _resolve(template)
    _, expected = _resolve({**template, "Resources": stripped})
    assert resources == expected
    assert "VpcConfig" not in resources["Function"]["Properties"]
    assert _vpc_statements(resources) == []
    assert _rules_pass(template)


def test_in_a_vpc_the_function_gets_the_subnets_groups_and_ec2_permissions():
    template = _template()
    resolver, resources = _resolve(template, SubnetIds=SUBNETS, SecurityGroupIds=GROUPS)

    assert resolver.conditions["UseVpc"] is True
    assert resources["Function"]["Properties"]["VpcConfig"] == {
        "SubnetIds": SUBNETS.split(","),
        "SecurityGroupIds": [GROUPS],
    }
    allow, deny = _vpc_statements(resources)
    assert allow == {
        "Sid": "VpcNetworkInterfaces",
        "Effect": "Allow",
        "Action": EC2_ACTIONS,
        "Resource": "*",
    }
    assert deny == {
        "Sid": "VpcNetworkInterfacesNotFromCode",
        "Effect": "Deny",
        "Action": EC2_ACTIONS,
        "Resource": "*",
        "Condition": {
            "ArnEquals": {
                "lambda:SourceFunctionArn": ("arn:aws:lambda:us-east-1:111122223333:function:mc-sfdc-run-events")
            }
        },
    }
    assert _rules_pass(template, SubnetIds=SUBNETS, SecurityGroupIds=GROUPS)


@pytest.mark.parametrize(
    "values",
    [{"SubnetIds": SUBNETS}, {"SecurityGroupIds": GROUPS}],
    ids=["subnets only", "security groups only"],
)
def test_one_without_the_other_is_refused_and_would_not_use_a_vpc(values):
    template = _template()
    assert not _rules_pass(template, **values)

    resolver, resources = _resolve(template, **values)
    assert resolver.conditions["UseVpc"] is False
    assert "VpcConfig" not in resources["Function"]["Properties"]
    assert _vpc_statements(resources) == []


@pytest.mark.parametrize(
    ("name", "good", "bad"),
    [
        ("SubnetIds", SUBNETS, "subnet-0123456789abcdef0, subnet-0fedcba9876543210"),
        ("SubnetIds", SUBNETS, "arn:aws:ec2:us-east-1:111122223333:subnet/subnet-0123"),
        ("SecurityGroupIds", GROUPS, "default"),
    ],
)
def test_parameter_patterns(name, good, bad):
    pattern = _template()["Parameters"][name]["AllowedPattern"]
    assert re.fullmatch(pattern, "")
    assert re.fullmatch(pattern, good)
    assert not re.fullmatch(pattern, bad)
