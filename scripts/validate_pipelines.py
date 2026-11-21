"""Check azure-pipelines.yml against the schema Microsoft publishes for the Azure Pipelines editor. Exit 1 on any error."""

import json
import pathlib
import sys
import urllib.request

import yaml
from jsonschema import Draft7Validator
from jsonschema.exceptions import best_match

ROOT = pathlib.Path(__file__).resolve().parent.parent
URL = "https://raw.githubusercontent.com/microsoft/azure-pipelines-vscode/master/service-schema.json"


def main():
    with urllib.request.urlopen(URL, timeout=30) as resp:
        schema = json.load(resp)
    doc = yaml.safe_load((ROOT / "azure-pipelines.yml").read_text())
    errors = list(Draft7Validator(schema).iter_errors(doc))
    for e in errors[:5]:
        leaf = best_match(e.context) if e.context else e
        print(f"azure-pipelines.yml: {leaf.message[:200]}", file=sys.stderr)
    if errors:
        return 1
    print("azure-pipelines.yml: valid")
    return 0


if __name__ == "__main__":
    sys.exit(main())
