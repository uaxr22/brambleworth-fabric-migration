"""Deterministic sample data for Brambleworth Brands (fictitious).

Two ERP extract batches are generated so the tutorial can show incremental
behaviour:

* ``day1``  - full history Jan-Nov 2025 (initial migration load)
* ``day2``  - 1 Dec 2025 delta: SCD2 customer changes, SCD1 product rename,
  a new customer/product, order line updates, cancellations, duplicates,
  bad rows (quarantined) and an order for an unknown customer.

``legacy_fact_rows`` is an *independent* pure-Python implementation of the
legacy ``dw.usp_Load_FactSales`` rules. It plays the role of the Synapse
``dw.FactSales`` extract in the reconciliation step when no real Synapse pool
is available (e.g. on a Fabric trial capacity).
"""

import datetime as dt
import random
from decimal import ROUND_HALF_UP, Decimal

REGIONS = ["London", "South East", "Midlands", "North West", "Yorkshire", "Scotland", "Wales", "Northern Ireland"]
CHANNELS = ["GRC", "CNV", "WHL", "ONL", "DIS"]
MANAGERS = ["A. Patel", "J. Okafor", "S. McLeod", "R. Hughes", "L. Byrne", "T. Nowak"]
RETAILER_STEMS = [
    "Greenleaf Grocers",
    "Harbour Supermarkets",
    "Kestrel Convenience",
    "Millbrook Stores",
    "Northgate Wholesale",
    "Pennine Foodhall",
    "Riverside Express",
    "Sandpiper Online",
    "Thornfield Discount",
    "Union Street Market",
    "Valley Cash & Carry",
    "Westcliff Local",
    "Ashdown Retail",
    "Bracken Mart",
    "Cobble Lane Co-op",
]
BRANDS = {
    "Household Cleaning": (
        "Glimmerwell",
        [
            "Multi-Surface Spray 750ml",
            "Lemon Washing-Up Liquid 900ml",
            "Bio Laundry Pods x40",
            "Bathroom Mousse 500ml",
            "Glass Wipes x60",
        ],
    ),
    "Personal Care": (
        "Seabreeze",
        [
            "Sea Mineral Shower Gel 400ml",
            "Oat Hand Wash 300ml",
            "Sensitive Toothpaste 75ml",
            "Coconut Shampoo 500ml",
            "Aloe Body Lotion 400ml",
        ],
    ),
    "Snacks": (
        "Moorcroft Bakes",
        [
            "Sea Salt Crisps 6pk",
            "Cheddar Oatcakes 200g",
            "Ginger Biscuits 250g",
            "Fruit & Nut Bars 5pk",
            "Sourdough Crackers 150g",
        ],
    ),
    "Beverages": (
        "Hedgerow Drinks",
        [
            "Elderflower Presse 750ml",
            "Sparkling Apple 4x330ml",
            "Breakfast Tea 80 bags",
            "Cold Brew Coffee 1L",
            "Ginger Beer 4x275ml",
        ],
    ),
}
STATUSES = ["INVOICED", "INVOICED", "INVOICED", "SHIPPED", "OPEN"]

CUSTOMER_COLS = [
    "customer_code",
    "customer_name",
    "channel_code",
    "region",
    "account_manager",
    "credit_tier",
    "last_modified_ts",
]
PRODUCT_COLS = [
    "product_sku",
    "product_name",
    "brand",
    "category",
    "pack_size",
    "standard_cost_gbp",
    "is_active",
    "last_modified_ts",
]
LINE_COLS = [
    "order_id",
    "line_no",
    "order_date",
    "customer_code",
    "product_sku",
    "quantity_cases",
    "unit_price_gbp",
    "discount_pct",
    "status",
    "last_modified_ts",
]


def _ts(d: dt.datetime) -> str:
    return d.strftime("%Y-%m-%d %H:%M:%S")


def _money(x: float, dp: int = 4) -> str:
    return str(Decimal(str(x)).quantize(Decimal(1).scaleb(-dp), rounding=ROUND_HALF_UP))


def generate_batches(seed: int = 42, n_orders: int = 1200) -> dict:
    """Return {'day1': {entity: [row tuples of strings]}, 'day2': {...}}."""
    rng = random.Random(seed)
    t0 = dt.datetime(2025, 11, 30, 22, 0, 0)

    # ---- customers ----
    customers = []
    for i, stem in enumerate(RETAILER_STEMS * 2, start=1):
        suffix = "" if i <= len(RETAILER_STEMS) else f" {rng.choice(['North', 'South', 'East', 'West'])}"
        customers.append(
            [
                f"C{i:04d}",
                f"{stem}{suffix}",
                rng.choice(CHANNELS),
                rng.choice(REGIONS),
                rng.choice(MANAGERS),
                rng.choice(["A", "B", "C"]),
                _ts(t0),
            ]
        )
    customers = customers[:25]
    # messy source values the silver layer must clean
    customers[3][0] = " c0004 "  # lower case + whitespace
    customers[7][3] = ""  # blank region -> 'Unknown'

    # ---- products ----
    products = []
    sku_n = 1000
    prices = {}
    for category, (brand, items) in BRANDS.items():
        for name in items:
            sku_n += 1
            cost = round(rng.uniform(4, 18), 4)
            prices[f"BWB-{sku_n}"] = round(cost * rng.uniform(1.25, 1.6), 4)
            products.append(
                [
                    f"BWB-{sku_n}",
                    f"{brand} {name}",
                    brand,
                    category,
                    "Case of 12",
                    _money(cost),
                    rng.choice(["Y", "Y", "Y", "1", "TRUE"]),
                    _ts(t0),
                ]
            )

    # ---- order lines, Jan-Nov 2025 ----
    codes = [f"C{i:04d}" for i in range(1, 26)]
    skus = list(prices)
    lines = []
    start = dt.date(2025, 1, 1)
    for o in range(1, n_orders + 1):
        od = start + dt.timedelta(days=rng.randint(0, 333))
        cust = rng.choice(codes)
        for ln in range(1, rng.randint(1, 4) + 1):
            sku = rng.choice(skus)
            disc = rng.choice(["", "0", "2.5", "5", "7.5", "10"])
            mod = dt.datetime.combine(od, dt.time(18, 0)) + dt.timedelta(minutes=rng.randint(0, 600))
            lines.append(
                [
                    f"SO{o:06d}",
                    str(ln),
                    od.isoformat(),
                    cust,
                    sku,
                    str(rng.randint(1, 120)),
                    _money(prices[sku] * rng.uniform(0.97, 1.03)),
                    disc,
                    rng.choice(STATUSES),
                    _ts(mod),
                ]
            )

    day1 = {"customers": customers, "products": products, "sales_order_lines": lines}

    # ---- day2 delta ----
    t1 = dt.datetime(2025, 12, 1, 21, 30, 0)
    c_changes = []
    for idx, (field_idx, value) in zip([0, 4, 9], [(2, "ONL"), (3, "Scotland"), (4, "K. Adeyemi")], strict=True):
        row = list(customers[idx])
        row[0] = row[0].strip().upper()
        row[field_idx] = value
        row[6] = _ts(t1)
        c_changes.append(row)
    c_changes.append(["C0026", "Wrenfield Pharmacy Group", "CNV", "London", "A. Patel", "B", _ts(t1)])

    p_changes = [list(products[0])]
    p_changes[0][1] = p_changes[0][1] + " (New Look)"
    p_changes[0][7] = _ts(t1)
    new_sku = "BWB-2001"
    p_changes.append(
        [
            new_sku,
            "Glimmerwell Eco Refill Pouch 1L",
            "Glimmerwell",
            "Household Cleaning",
            "Case of 12",
            "6.1000",
            "Y",
            _ts(t1),
        ]
    )

    l_changes = []
    for ln in lines[10:15]:  # quantity amendments
        row = list(ln)
        row[5] = str(int(row[5]) + 5)
        row[9] = _ts(t1)
        l_changes.append(row)
    for ln in lines[20:23]:  # cancellations
        row = list(ln)
        row[8] = "CANCELLED"
        row[9] = _ts(t1)
        l_changes.append(row)
    for o in range(n_orders + 1, n_orders + 41):  # new December orders
        sku = rng.choice(skus + [new_sku])
        price = prices.get(sku, 8.5)
        l_changes.append(
            [
                f"SO{o:06d}",
                "1",
                "2025-12-01",
                rng.choice(codes + ["C0026"]),
                sku,
                str(rng.randint(1, 80)),
                _money(price),
                "5",
                "OPEN",
                _ts(t1),
            ]
        )
    l_changes.append(list(l_changes[-1]))  # exact duplicate row
    l_changes.append(list(l_changes[-3]))  # another duplicate
    l_changes.append(["SO900001", "1", "2025-12-01", "", skus[0], "10", "9.9900", "0", "OPEN", _ts(t1)])
    l_changes.append(["SO900002", "1", "2025-12-01", "C0001", skus[1], "-4", "9.9900", "0", "OPEN", _ts(t1)])
    l_changes.append(["SO900003", "1", "2025-12-01", "C9999", skus[2], "12", "11.2500", "0", "INVOICED", _ts(t1)])

    day2 = {"customers": c_changes, "products": p_changes, "sales_order_lines": l_changes}
    return {"day1": day1, "day2": day2}


# --------------------------------------------------------------------------- #
# Independent "legacy" oracle
# --------------------------------------------------------------------------- #
_VALID_STATUS = {"OPEN", "INVOICED", "SHIPPED", "CANCELLED"}


def _d(x: str) -> Decimal:
    return Decimal(x) if x not in ("", None) else Decimal(0)


def _r2(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def legacy_fact_rows(batches: list) -> list:
    """Rows of dw.FactSales as the legacy proc would produce them.

    Returns dicts with Synapse column names: OrderId, LineNumber, OrderDateKey,
    QuantityCases, NetSalesAmount.
    """
    latest = {}
    for batch in batches:
        for r in batch["sales_order_lines"]:
            order_id, line_no = r[0].strip().upper(), int(r[1])
            q, p, disc = int(r[5]), _d(r[6]), _d(r[7])
            status = r[8].strip().upper()
            valid = (
                order_id
                and r[3].strip()
                and r[4].strip()
                and r[2]
                and 1 <= q <= 100000
                and p >= 0
                and 0 <= disc <= 100
                and status in _VALID_STATUS
            )
            if not valid:
                continue
            key = (order_id, line_no)
            if key not in latest or r[9] >= latest[key][9]:
                latest[key] = r
    out = []
    for (order_id, line_no), r in sorted(latest.items()):
        if r[8].strip().upper() == "CANCELLED":
            continue
        q, p, disc = Decimal(int(r[5])), _d(r[6]), _d(r[7])
        gross = _r2(q * p)
        discount = _r2(q * p * disc / Decimal(100))
        out.append(
            {
                "OrderId": order_id,
                "LineNumber": line_no,
                "OrderDateKey": int(r[2].replace("-", "")),
                "QuantityCases": int(r[5]),
                "NetSalesAmount": gross - discount,
            }
        )
    return out
