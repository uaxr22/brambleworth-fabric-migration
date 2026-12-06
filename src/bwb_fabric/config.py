"""Lakehouse layout and runtime configuration.

Every job receives a ``Layout`` instead of hard-coded paths. In Fabric the layout
is resolved at runtime from the workspace the notebook is running in, so the same
code runs unchanged in DEV, TEST and PROD. Locally (unit tests) the layout points
at a temporary folder.
"""

from dataclasses import dataclass, field

LAKEHOUSES = {"bronze": "LH_Bronze", "silver": "LH_Silver", "gold": "LH_Gold"}

# Business constants carried over from the legacy Synapse ETL (dw.EtlConfig).
UNKNOWN_MEMBER_KEY = -1
HIGH_DATE = "9999-12-31"
FISCAL_YEAR_START_MONTH = 4  # UK fiscal year starts in April
LANDING_ENTITIES = ("customers", "products", "sales_order_lines")


@dataclass(frozen=True)
class Layout:
    """Physical locations of the medallion layers.

    ``roots`` maps layer name -> lakehouse root URI, e.g.
    ``abfss://<ws>@onelake.dfs.fabric.microsoft.com/<lakehouse-id>``.
    ``table_format`` is ``delta`` in Fabric. Local unit tests may use ``parquet``
    when Delta jars are not available; production code paths are identical
    apart from the merge implementation (see ``io.merge_upsert``).
    """

    roots: dict
    table_format: str = "delta"
    options: dict = field(default_factory=dict)

    def table(self, layer: str, name: str) -> str:
        return f"{self.roots[layer]}/Tables/{name}"

    def files(self, layer: str, relative: str = "") -> str:
        base = f"{self.roots[layer]}/Files"
        return f"{base}/{relative}".rstrip("/") if relative else base


def fabric_layout() -> Layout:
    """Resolve lakehouse roots in the *current* Fabric workspace.

    Uses ``notebookutils`` (only available inside Fabric) so that no workspace or
    lakehouse GUID is ever hard-coded in notebook code.
    """
    import notebookutils  # noqa: PLC0415  (Fabric-only module)

    roots = {}
    for layer, name in LAKEHOUSES.items():
        props = notebookutils.lakehouse.getWithProperties(name)
        roots[layer] = props["properties"]["abfsPath"]
    return Layout(roots=roots, table_format="delta")


def local_layout(root_dir: str, table_format: str = "parquet") -> Layout:
    """Layout for local development and unit tests."""
    root_dir = root_dir.rstrip("/")
    return Layout(
        roots={layer: f"{root_dir}/{name}.Lakehouse" for layer, name in LAKEHOUSES.items()},
        table_format=table_format,
    )
