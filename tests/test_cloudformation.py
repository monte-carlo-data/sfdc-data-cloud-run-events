"""Resolves the CloudFormation template's conditions and rules for given parameter values.

Covers the optional VPC placement. tests/cloudformation_without_vpc.json holds the expected
resources of the current template with SubnetIds and SecurityGroupIds empty: the VPC parts must add
nothing there, so leaving both empty never changes a stack. A change to the template that applies
without a VPC must regenerate that file in the same change, from the current template with both
values empty:

    PYTHONPATH=. python tests/test_cloudformation.py --regenerate-snapshot

and the diff of the file shows what the change does to a stack without a VPC.
"""

import json
import re
import sys
from pathlib import Path

import pytest
import yaml

TEMPLATE = Path(__file__).resolve().parent.parent / "deploy/cloudformation/sfdc-run-events.yaml"
SNAPSHOT = Path(__file__).resolve().parent / "cloudformation_without_vpc.json"
NO_VALUE = object()
TEST_VERSION = "1.2.3"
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
DENIED_ACTIONS = [*EC2_ACTIONS, "ec2:DetachNetworkInterface"]


class _Loader(yaml.SafeLoader):
    pass


def _intrinsic(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    else:
        value = loader.construct_mapping(node, deep=True)
    if suffix in ("Ref", "Condition"):
        return {suffix: value}
    if suffix == "GetAtt" and isinstance(value, str):
        value = value.split(".", 1)
    return {f"Fn::{suffix}": value}


_Loader.add_multi_constructor("!", _intrinsic)


def _template():
    return yaml.load(TEMPLATE.read_text(), Loader=_Loader)  # noqa: S506 - a SafeLoader subclass


def _params(template, **values):
    params = {name: p.get("Default") for name, p in template["Parameters"].items()}
    # No default in the repository; the release workflow adds one (scripts/release_version.py).
    if params["PackageVersion"] is None:
        params["PackageVersion"] = TEST_VERSION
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


def _vpc_statements(resources):
    policy = resources["FunctionRole"]["Properties"]["Policies"][0]["PolicyDocument"]
    return [s for s in policy["Statement"] if s.get("Sid", "").startswith("VpcNetwork")]


def test_without_vpc_values_the_resources_are_the_expected_ones():
    template = _template()
    _, resources = _resolve(template)
    assert resources == json.loads(SNAPSHOT.read_text())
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
        "Action": DENIED_ACTIONS,
        "Resource": "*",
        "Condition": {
            "ArnEquals": {
                "lambda:SourceFunctionArn": ("arn:aws:lambda:us-east-1:111122223333:function:mc-sfdc-run-events")
            }
        },
    }
    assert _rules_pass(template, SubnetIds=SUBNETS, SecurityGroupIds=GROUPS)


def test_leaving_a_vpc_can_keep_the_ec2_permissions():
    template = _template()
    _, in_vpc = _resolve(template, SubnetIds=SUBNETS, SecurityGroupIds=GROUPS)
    _, left = _resolve(template, KeepVpcPermissions="true")
    _, never = _resolve(template)

    # The update that leaves changes the function only; the one that drops the permissions, the
    # role only.
    assert [name for name in in_vpc if in_vpc[name] != left[name]] == ["Function"]
    assert "VpcConfig" not in left["Function"]["Properties"]
    assert [name for name in left if left[name] != never[name]] == ["FunctionRole"]
    assert _vpc_statements(never) == []


def test_in_a_vpc_keeping_the_ec2_permissions_changes_nothing():
    template = _template()
    _, default = _resolve(template, SubnetIds=SUBNETS, SecurityGroupIds=GROUPS)
    _, kept = _resolve(template, SubnetIds=SUBNETS, SecurityGroupIds=GROUPS, KeepVpcPermissions="true")
    assert kept == default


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


if __name__ == "__main__" and sys.argv[1:] == ["--regenerate-snapshot"]:
    _, resolved = _resolve(_template())
    SNAPSHOT.write_text(json.dumps(resolved, indent=2, sort_keys=True) + "\n")
