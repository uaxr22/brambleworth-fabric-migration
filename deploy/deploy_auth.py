"""Shared Azure credential selection for deployment scripts."""

import os

from azure.identity import AzureCliCredential, ClientSecretCredential


def credential():
    """Client secret if AZURE_CLIENT_SECRET is set, else Azure CLI (OIDC login in CI / az login locally)."""
    if os.environ.get("AZURE_CLIENT_SECRET"):
        return ClientSecretCredential(
            tenant_id=os.environ["AZURE_TENANT_ID"],
            client_id=os.environ["AZURE_CLIENT_ID"],
            client_secret=os.environ["AZURE_CLIENT_SECRET"],
        )
    return AzureCliCredential()
