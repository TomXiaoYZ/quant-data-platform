#!/usr/bin/env python3
"""Validate the deployment templates locally, without authenticating to either cloud."""

import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import hcl2
from lark.exceptions import LarkError

ROOT = Path(__file__).resolve().parents[2]
AWS_RESOURCES = set("""
aws_vpc aws_subnet aws_internet_gateway aws_route_table aws_route_table_association
aws_security_group aws_default_security_group aws_eip aws_eip_association aws_instance aws_iam_role
aws_iam_instance_profile aws_iam_role_policy_attachment aws_iam_role_policy
aws_secretsmanager_secret aws_s3_bucket aws_s3_bucket_public_access_block
aws_s3_bucket_versioning aws_s3_bucket_lifecycle_configuration
""".split())
GCP_RESOURCES = set("""
google_compute_network google_compute_subnetwork google_compute_firewall
google_compute_address google_compute_router google_compute_router_nat
google_service_account google_service_account_iam_member google_compute_instance google_iap_tunnel_instance_iam_member
google_compute_instance_iam_member google_storage_bucket google_storage_bucket_iam_member
google_secret_manager_secret google_secret_manager_secret_iam_member
""".split())


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_module(path, allowed):
    resources = {}
    for file in sorted(path.glob("*.tf*")):
        require(file.suffix == ".tf" or file.name == "terraform.tfvars.example",
                f"Unexpected Terraform input: {file.name}")
        require(file.name != "override.tf" and not file.name.endswith("_override.tf"),
                f"Terraform overrides are outside the audited topology: {file.name}")
        source = file.read_text()
        require(not re.search(r'"[0-9]{12}"|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b|BEGIN .*PRIVATE KEY', source),
                f"Possible hard-coded credential or account ID in {file.name}")
        for literal in re.findall(r'"(\d+\.\d+\.\d+\.\d+)(?:/\d+)?"', source):
            address = ipaddress.ip_address(literal)
            require(not address.is_global or literal == "35.235.240.0",
                    f"Unexpected public IPv4 literal in {file.name}")

        parsed = hcl2.loads(source)
        if file.name == "terraform.tfvars.example":
            for name, value in parsed.items():
                if name.endswith("_cidr"):
                    require(ipaddress.ip_network(value).is_private, f"Expected private {name}")
                else:
                    require(value == "", f"Fill {name} outside the example file")
            continue

        require(set(parsed) <= {"terraform", "provider", "variable", "resource", "output", "data", "locals"},
                f"Unexpected top-level HCL block in {file.name}")
        for provider in parsed.get("provider", []):
            require(provider in (
                {"aws": {"region": "${var.region}"}},
                {"google": {"project": "${var.project_id}", "region": "${var.region}"}},
            ), f"Unexpected provider settings in {file.name}")
        for block in parsed.get("resource", []):
            for kind, nodes in block.items():
                require(kind in allowed, f"Unaudited resource type: {kind}")
                group = resources.setdefault(kind, {})
                for name, config in nodes.items():
                    require(name not in group and "dynamic" not in config,
                            f"Duplicate or dynamic resource: {kind}.{name}")
                    group[name] = config
    return resources


def audit_gcp(path):
    resources = read_module(path, GCP_RESOURCES)
    network = resources["google_compute_network"]
    subnets = resources["google_compute_subnetwork"]
    instances = resources["google_compute_instance"]
    require(set(network) == set(subnets) == set(instances) == {"research", "live"},
            "Expected separate research and live VPCs, subnets and VMs")
    for name in ("research", "live"):
        require(network[name]["auto_create_subnetworks"] is False,
                f"GCP {name} must use an explicit subnet")
        require(subnets[name]["network"] == "${google_compute_network." + name + ".id}",
                f"GCP {name} subnet is attached to the wrong VPC")
        interfaces = instances[name]["network_interface"]
        require(len(interfaces) == 1 and "dynamic" not in interfaces[0] and
                interfaces[0]["subnetwork"] == "${google_compute_subnetwork." + name + ".id}",
                f"GCP {name} must have only its own network interface")
    require("access_config" not in instances["live"]["network_interface"][0],
            "GCP live must egress via NAT")

    firewalls = resources["google_compute_firewall"]
    require(set(firewalls) == {"research_iap"}, "Unexpected firewall; live ingress must be zero")
    rule = firewalls["research_iap"]
    expected = {
        "network": "${google_compute_network.research.id}",
        "direction": "INGRESS",
        "source_ranges": ["35.235.240.0/20"],
        "target_service_accounts": ["${google_service_account.research.email}"],
        "allow": [{"protocol": "tcp", "ports": ["22"]}],
    }
    require(set(rule) == set(expected) | {"name"} and
            all(rule[key] == value for key, value in expected.items()),
            "GCP firewall must allow only research IAP SSH")

    buckets = resources["google_storage_bucket"]
    require(set(buckets) == {"qdp"}, "Unexpected GCS bucket")
    bucket = buckets["qdp"]
    require(bucket["for_each"] == '${toset([lake, inbox, receipts])}' and
            bucket["versioning"] == [{"enabled": True}] and
            bucket["public_access_prevention"] == "enforced",
            "GCS buckets must be private and versioned")
    require(bucket["lifecycle_rule"] == [
        {"action": [{"type": "Delete"}],
         "condition": [{"with_state": "ARCHIVED", "days_since_noncurrent_time": 30}]},
        {"action": [{"type": "AbortIncompleteMultipartUpload"}],
         "condition": [{"age": 7}]},
    ], "GCS bucket lifecycle must retain versions and clean incomplete uploads")


def audit_aws(path):
    resources = read_module(path, AWS_RESOURCES)
    for kind in ("aws_security_group", "aws_default_security_group"):
        groups = resources[kind]
        require(set(groups) == {"node"} and groups["node"]["ingress"] == [],
                "AWS research and live security groups must have zero ingress")
        require(groups["node"]["for_each"] == "${local.networks}" and
                groups["node"]["vpc_id"] == "${aws_vpc.node[each.key].id}",
                "Each AWS group must belong to its own VPC")
    subnets = resources["aws_subnet"]
    require(set(subnets) == {"node"} and
            subnets["node"]["vpc_id"] == "${aws_vpc.node[each.key].id}" and
            subnets["node"]["for_each"] == "${local.networks}",
            "Each AWS subnet must belong to its own VPC")
    require(set(resources["aws_instance"]) == {"research", "live"},
            "Expected separate AWS research and live instances")
    for name, instance in resources["aws_instance"].items():
        require(instance["vpc_security_group_ids"] == ['${aws_security_group.node["' + name + '"].id}'] and
                instance["subnet_id"] == '${aws_subnet.node["' + name + '"].id}' and
                not ({"network_interface", "security_groups"} & set(instance)),
                f"AWS {name} must use only its own subnet and security group")
    for kind in ("aws_s3_bucket", "aws_s3_bucket_public_access_block",
                 "aws_s3_bucket_versioning", "aws_s3_bucket_lifecycle_configuration"):
        require(set(resources[kind]) == {"qdp"}, f"Unexpected {kind} resource")
    require(resources["aws_s3_bucket"]["qdp"]["for_each"] == "${local.buckets}",
            "Expected the lake, inbox and receipt buckets")
    public_access = resources["aws_s3_bucket_public_access_block"]["qdp"]
    versions = resources["aws_s3_bucket_versioning"]["qdp"]
    lifecycle = resources["aws_s3_bucket_lifecycle_configuration"]["qdp"]
    for config in (public_access, versions, lifecycle):
        require(config["for_each"] == "${aws_s3_bucket.qdp}" and config["bucket"] == "${each.value.id}",
                "S3 protection must cover every bucket")
    require(all(public_access[key] is True for key in (
        "block_public_acls", "block_public_policy", "ignore_public_acls", "restrict_public_buckets",
    )), "All S3 buckets must block public access")
    require(versions["versioning_configuration"] == [{"status": "Enabled"}],
            "All S3 buckets must be versioned")
    require(lifecycle["rule"] == [{
        "id": "version-and-upload-retention", "status": "Enabled", "filter": [{}],
        "noncurrent_version_expiration": [{"noncurrent_days": 30}],
        "abort_incomplete_multipart_upload": [{"days_after_initiation": 7}],
    }], "S3 bucket lifecycle must retain versions and clean incomplete uploads")


def audit_compose(root):
    # Synthetic values are scoped to the config subprocess. It never starts services.
    env = dict(os.environ, POSTGRES_PASSWORD="ci-fixture", QDP_SIGNING_KEY_HEX="1" * 64,
               QDP_TICKET_MAC_KEY_HEX="2" * 64, QDP_BASIC_CREDENTIALS="")
    compose = root / "compose/docker-compose.yml"
    result = subprocess.run(
        ["docker", "compose", "-f", str(compose), "config", "--format", "json"],
        env=env, check=True, text=True, stdout=subprocess.PIPE,
    )
    services = json.loads(result.stdout)["services"]
    for name, mib in (("postgres", 512), ("qdp-serve", 1800), ("qdp-worker", 1200), ("qdp-runner", 256)):
        require(int(services[name]["mem_limit"]) == mib * 1024**2, f"Incorrect memory cap: {name}")
        require(services[name]["healthcheck"]["test"], f"Missing healthcheck: {name}")
    require(services["postgres"]["image"] == "postgres:16-alpine", "Expected PostgreSQL 16 Alpine")
    require(services["qdp-runner"]["oom_score_adj"] == -900, "Incorrect runner OOM score")
    require(services["qdp-init"]["depends_on"]["postgres"]["condition"] == "service_healthy",
            "Migration must wait for PostgreSQL")
    for name, role in (("qdp-serve", "serve,query"), ("qdp-worker", "etl,maintainer"), ("qdp-runner", "ingest")):
        require(services[name]["command"] == ["--roles", role] and
                services[name]["depends_on"]["qdp-init"]["condition"] == "service_completed_successfully",
                f"Incorrect roles or migration dependency: {name}")


def test_deploy_stack_and_zero_ingress_guards():
    root = ROOT / "deploy"
    audit_compose(root)
    subprocess.run(["terraform", "fmt", "-check", "-recursive", str(root)], check=True)
    for cloud, audit in (("gcp", audit_gcp), ("aws", audit_aws)):
        audit(root / cloud)
        with tempfile.TemporaryDirectory(prefix=f"qdp-{cloud}-") as directory:
            module = Path(directory)
            for file in (root / cloud).glob("*.tf"):
                shutil.copy2(file, module)
            subprocess.run(["terraform", "init", "-backend=false", "-input=false"], cwd=module, check=True)
            subprocess.run(["terraform", "validate", "-no-color"], cwd=module, check=True)

            network = module / "network.tf"
            if cloud == "gcp":
                network.write_text(network.read_text() + """
resource "google_compute_firewall" "live_accidental_ssh" {
  name          = "qdp-live-accidental-ssh"
  network       = google_compute_network.live.id
  direction     = "INGRESS"
  source_ranges = ["10.42.0.0/24"]
  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
""")
            else:
                network.write_text(network.read_text().replace("ingress     = []", """
  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = ["10.42.0.0/24"]
  }
"""))
            command = [sys.executable, str(Path(__file__).resolve()), "--audit", cloud, str(module)]
            rejected = subprocess.run(command, capture_output=True, text=True)
            require(rejected.returncode == 1 and "ingress" in rejected.stderr,
                    f"{cloud} failed the ingress mutation test: {rejected.stderr}")
            print(f"{cloud}: zero-ingress audit passed and rejected the injected ingress rule", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit", nargs=2, metavar=("CLOUD", "MODULE"))
    args = parser.parse_args()
    try:
        if args.audit:
            cloud, path = args.audit
            {"aws": audit_aws, "gcp": audit_gcp}[cloud](Path(path))
        else:
            test_deploy_stack_and_zero_ingress_guards()
    except (KeyError, OSError, ValueError, TypeError, LarkError, subprocess.CalledProcessError) as error:
        print(f"Deployment validation failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
