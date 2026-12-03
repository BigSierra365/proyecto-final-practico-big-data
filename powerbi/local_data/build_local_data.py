"""
Reproduce en local (Python puro, sin Spark) el pipeline Medallion del notebook
01_Medallion_Polyglot_Fabric (datos con semilla 42) y genera:

  1. Las 5 tablas que consume Power BI en CSV (powerbi/local_data/*.csv).
  2. Las tablas TMDL del modelo semántico en modo IMPORT con los datos
     incrustados en la expresión M, de modo que Iberian_Logistics.pbip se abre
     en Power BI Desktop sin conexión a Fabric ni rutas locales.

Uso:  python powerbi/local_data/build_local_data.py
"""
import base64, csv, json, math, os, random, re, unicodedata, uuid, zlib
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TABLES_DIR = os.path.join(HERE, "..", "Iberian_Logistics.SemanticModel", "definition", "tables")


def r2(x):
    """round(x, 2) HALF_UP, como F.round de Spark / BigDecimal de Scala."""
    return float(Decimal(repr(float(x))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


# ---------------------------------------------------------------------------
# PASO 1: generación de los JSON sucios (código del notebook, sin E/S de Fabric)
# ---------------------------------------------------------------------------
def generate_raw():
    nb = json.load(open(os.path.join(REPO, "notebooks", "01_Medallion_Polyglot_Fabric.ipynb"), encoding="utf-8"))
    src = next("".join(c["source"]) for c in nb["cells"]
               if c["cell_type"] == "code" and "PASO 1: GENERACIÓN" in "".join(c["source"]))
    src = src.split("os.makedirs(LOCAL_RAW_PATH")[0]
    ns = {}
    exec(src, ns)
    return ns["customer_lines"], ns["order_lines"]


# ---------------------------------------------------------------------------
# BRONZE: lectura JSON en modo PERMISSIVE
# ---------------------------------------------------------------------------
CUST_COLS = ["customer_id", "full_name", "email", "city", "segment", "age", "signup_date"]
ORD_COLS = ["order_id", "customer_id", "order_date", "product_category", "quantity", "unit_price", "shipping_cost",
            "carrier", "delivery_status", "promised_delivery_days", "actual_delivery_days"]


def read_permissive(lines, cols):
    rows = []
    for ln in lines:
        try:
            rec = json.loads(ln)
            row = {c: rec.get(c) for c in cols}
            row["_corrupt_record"] = None
        except json.JSONDecodeError:
            row = {c: None for c in cols}
            row["_corrupt_record"] = ln
        rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# Auditoría Bronze (Ejercicio 2)
# ---------------------------------------------------------------------------
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
CANON_CITIES = ["Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao", "Zaragoza", "Málaga"]
CANON_CATEGORIES = ["Electrónica", "Hogar", "Moda", "Deportes", "Alimentación"]
CANON_CARRIERS = ["ExpressIberia", "TransNorte", "EcoLogix", "RápidoSur"]
CANON_STATUS = ["DELIVERED", "IN_TRANSIT", "CANCELLED", "RETURNED"]


def nk(v):
    return v.strip().upper() if v is not None else None


def dup_exact(rows, cols):
    return len(rows) - len({tuple(r[c] for c in cols) for r in rows})


def dup_key(rows, key):
    k = [r for r in rows if r[key] is not None and r[key].strip() != ""]
    return len(k) - len({nk(r[key]) for r in k})


def iso_ok(s):
    if s is None or not ISO_DATE.match(s):
        return False
    try:
        datetime.strptime(s, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def audit(bc, bo):
    bcv = [r for r in bc if r["_corrupt_record"] is None]
    bov = [r for r in bo if r["_corrupt_record"] is None]
    cust_keys = {nk(r["customer_id"]) for r in bcv if r["customer_id"] is not None}
    a = [
        ("customers", "00. Total filas Bronze", len(bc)),
        ("customers", "01. Registros JSON corruptos", len(bc) - len(bcv)),
        ("customers", "02. customer_id nulo o vacío", sum(r["customer_id"] is None or r["customer_id"].strip() == "" for r in bcv)),
        ("customers", "03. Edad nula o fuera de [18,100]", sum(r["age"] is None or not 18 <= r["age"] <= 100 for r in bcv)),
        ("customers", "04. Email inválido (sin @ o vacío)", sum(r["email"] is None or "@" not in r["email"] for r in bcv)),
        ("customers", "05. Segmento nulo o no estándar", sum(r["segment"] is None or r["segment"] not in ("VIP", "BASICO", "ESTANDAR") for r in bcv)),
        ("customers", "06. Ciudad con formato no canónico", sum(r["city"] is not None and r["city"] not in CANON_CITIES for r in bcv)),
        ("customers", "07. Fecha no ISO (yyyy-MM-dd)", sum(r["signup_date"] is not None and not ISO_DATE.match(r["signup_date"]) for r in bcv)),
        ("customers", "08. Clave con espacios/minúsculas", sum(r["customer_id"] is not None and r["customer_id"] != nk(r["customer_id"]) for r in bcv)),
        ("customers", "09. Duplicados exactos", dup_exact(bcv, CUST_COLS)),
        ("customers", "10. Duplicados de clave normalizada", dup_key(bcv, "customer_id")),
        ("orders", "00. Total filas Bronze", len(bo)),
        ("orders", "01. Registros JSON corruptos", len(bo) - len(bov)),
        ("orders", "02. customer_id nulo o vacío", sum(r["customer_id"] is None or r["customer_id"].strip() == "" for r in bov)),
        ("orders", "03. Cantidad <= 0", sum(r["quantity"] is not None and r["quantity"] <= 0 for r in bov)),
        ("orders", "04. Precio <= 0 o > 5.000", sum(r["unit_price"] is not None and (r["unit_price"] <= 0 or r["unit_price"] > 5000) for r in bov)),
        ("orders", "05. Coste de envío nulo o negativo", sum(r["shipping_cost"] is None or r["shipping_cost"] < 0 for r in bov)),
        ("orders", "06. Plazo prometido nulo", sum(r["promised_delivery_days"] is None for r in bov)),
        ("orders", "07. Días reales nulos (imputables)", sum(r["actual_delivery_days"] is None for r in bov)),
        ("orders", "08. Fecha no ISO o imposible", sum(r["order_date"] is not None and not iso_ok(r["order_date"]) for r in bov)),
        ("orders", "09. Categoría/operador/estado no canónico", sum(r["product_category"] not in CANON_CATEGORIES or r["carrier"] not in CANON_CARRIERS or r["delivery_status"] not in CANON_STATUS for r in bov)),
        ("orders", "10. Duplicados exactos", dup_exact(bov, ORD_COLS)),
        ("orders", "11. Duplicados de clave normalizada", dup_key(bov, "order_id")),
        ("orders", "12. Clientes inexistentes (huérfanos)", sum(r["customer_id"] is not None and nk(r["customer_id"]) not in cust_keys for r in bov)),
    ]
    return a


# ---------------------------------------------------------------------------
# SILVER (reglas Scala de SilverRules)
# ---------------------------------------------------------------------------
DATE_FORMATS = ["%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y", "%d-%m-%Y"]
CITY = {"MADRID": "Madrid", "BARCELONA": "Barcelona", "VALENCIA": "Valencia", "SEVILLA": "Sevilla",
        "BILBAO": "Bilbao", "ZARAGOZA": "Zaragoza", "MALAGA": "Málaga"}
CATEGORY = {"ELECTRONICA": "Electrónica", "HOGAR": "Hogar", "MODA": "Moda", "DEPORTES": "Deportes",
            "ALIMENTACION": "Alimentación"}
CARRIER = {"EXPRESSIBERIA": "ExpressIberia", "TRANSNORTE": "TransNorte", "ECOLOGIX": "EcoLogix", "RAPIDOSUR": "RápidoSur"}


def parse_date(s):
    if s is None or not s.strip():
        return None
    v = s.strip()
    for f in DATE_FORMATS:
        if len(v) != 10:
            break
        try:
            return datetime.strptime(v, f).date()
        except ValueError:
            pass
    return None


def clean(s):
    return re.sub(r"\s+", " ", s.strip()) if s is not None else None


def strip_accents(s):
    return "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")


def key(s):
    return re.sub(r"\s+", "", strip_accents(s).strip().upper()) if s is not None else None


def norm_id(s):
    v = s.strip().upper() if s is not None else ""
    return v or None


def title_case(s):
    c = clean(s)
    return " ".join(w[:1].upper() + w[1:] for w in c.lower().split(" ")) if c is not None else None


def norm_segment(s):
    k = key(s)
    return {"VIP": "VIP", "BASICO": "BASICO", "ESTANDAR": "ESTANDAR", "STANDARD": "ESTANDAR"}.get(k, "ESTANDAR")


def dedup(rows, k):
    seen, out = set(), []
    for r in rows:
        if r[k] not in seen:
            seen.add(r[k])
            out.append(r)
    return out


def silver(bc, bo):
    cv = [c for c in bc if norm_id(c["customer_id"]) and c["age"] is not None and 18 <= c["age"] <= 100]
    cs = dedup([{
        "customer_id": norm_id(c["customer_id"]),
        "full_name": title_case(c["full_name"]),
        "city": CITY.get(key(c["city"]), title_case(c["city"])),
        "segment": norm_segment(c["segment"]),
        "age": int(c["age"]),
    } for c in cv], "customer_id")

    def valid(o):
        return (norm_id(o["order_id"]) and norm_id(o["customer_id"])
                and o["quantity"] is not None and o["quantity"] > 0
                and o["unit_price"] is not None and 0.0 < o["unit_price"] <= 5000.0
                and o["shipping_cost"] is not None and o["shipping_cost"] >= 0.0
                and o["promised_delivery_days"] is not None and o["promised_delivery_days"] > 0
                and parse_date(o["order_date"]) is not None)

    ov = [o for o in bo if valid(o)]
    oc = []
    for o in ov:
        qty, price, ship, prom = int(o["quantity"]), float(o["unit_price"]), float(o["shipping_cost"]), int(o["promised_delivery_days"])
        act = int(o["actual_delivery_days"]) if o["actual_delivery_days"] is not None else prom
        gross = r2(qty * price)
        oc.append({
            "order_id": norm_id(o["order_id"]), "customer_id": norm_id(o["customer_id"]),
            "order_date": parse_date(o["order_date"]),
            "product_category": CATEGORY.get(key(o["product_category"]), title_case(o["product_category"])),
            "quantity": qty, "unit_price": price, "shipping_cost": ship,
            "gross_amount": gross, "total_order_value": r2(gross + ship),
            "carrier": CARRIER.get(key(o["carrier"]), clean(o["carrier"])),
            "delivery_status": o["delivery_status"].strip().upper() if o["delivery_status"] else None,
            "promised_delivery_days": prom, "actual_delivery_days": act,
            "delay_days": act - prom, "is_on_time": act - prom <= 0,
        })
    oc = dedup(oc, "order_id")
    cust_ids = {c["customer_id"] for c in cs}
    os_ = [o for o in oc if o["customer_id"] in cust_ids]
    stats = [
        ("customers", "1. Bronze (raw)", len(bc)), ("customers", "2. Reglas de calidad", len(cv)),
        ("customers", "3. Deduplicado", len(cs)), ("customers", "4. Integridad referencial", len(cs)),
        ("orders", "1. Bronze (raw)", len(bo)), ("orders", "2. Reglas de calidad", len(ov)),
        ("orders", "3. Deduplicado", len(oc)), ("orders", "4. Integridad referencial", len(os_)),
    ]
    return cs, os_, stats


# ---------------------------------------------------------------------------
# GOLD (Ejercicio 4)
# ---------------------------------------------------------------------------
def avg(xs):
    return sum(xs) / len(xs)


def gold(cs, os_, stats):
    cust = {c["customer_id"]: c for c in cs}
    enr = [dict(o, **{k: cust[o["customer_id"]][k] for k in ("full_name", "city", "segment", "age")},
                year_month=o["order_date"].strftime("%Y-%m")) for o in os_]
    bill = [e for e in enr if e["delivery_status"] != "CANCELLED"]

    g = defaultdict(list)
    for e in bill:
        g[(e["year_month"], e["city"], e["segment"], e["product_category"])].append(e)
    sales = [[*k, len({e["order_id"] for e in v}), sum(e["quantity"] for e in v),
              r2(sum(e["gross_amount"] for e in v)), r2(sum(e["total_order_value"] for e in v)),
              r2(avg([e["total_order_value"] for e in v]))] for k, v in sorted(g.items())]

    g = defaultdict(list)
    for e in enr:
        g[(e["carrier"], e["city"], e["delivery_status"])].append(e)
    sla = [[*k, len(v), sum(e["is_on_time"] for e in v),
            r2(avg([e["promised_delivery_days"] for e in v])), r2(avg([e["actual_delivery_days"] for e in v])),
            r2(avg([e["delay_days"] for e in v])), r2(avg([float(e["is_on_time"]) for e in v]) * 100),
            r2(avg([e["shipping_cost"] for e in v]))] for k, v in sorted(g.items())]

    ref = max(o["order_date"] for o in os_) + timedelta(days=1)
    g = defaultdict(list)
    for e in bill:
        g[e["customer_id"]].append(e)
    rfm = []
    for c in cs:
        v = g.get(c["customer_id"])
        if v:
            freq, ltv = len({e["order_id"] for e in v}), r2(sum(e["total_order_value"] for e in v))
            tick, last = r2(avg([e["total_order_value"] for e in v])), max(e["order_date"] for e in v)
            ontime, rec = r2(avg([float(e["is_on_time"]) for e in v]) * 100), (ref - max(e["order_date"] for e in v)).days
        else:
            freq, ltv, tick, last, ontime, rec = 0, 0.0, 0.0, None, None, None
        rfm.append([c["customer_id"], c["full_name"], c["city"], c["segment"], c["age"], freq, ltv, tick, last, rec, ontime])

    def p75(xs):  # approxQuantile(..., 0.0) exacto
        s = sorted(xs)
        return s[max(math.ceil(0.75 * len(s)) - 1, 0)]
    act = [r for r in rfm if r[5] > 0]
    f75, m75 = p75([r[5] for r in act]), p75([r[6] for r in act])
    for r in rfm:
        freq, ltv, last, rec = r[5], r[6], r[8], r[9]
        if rec is not None and rec <= 45 and freq >= f75 and ltv >= m75:
            t = "Champion"
        elif last is None or rec >= 90:
            t = "At Risk / Churn"
        elif ltv >= m75 or freq >= f75:
            t = "Loyal High-Value"
        else:
            t = "Regular"
        r.append(t)

    funnel = [[e, s, int(s[0]), n] for e, s, n in stats]
    print(f"Fecha de corte RFM: {ref} | P75 frecuencia >= {f75} | P75 LTV >= {m75}")
    return sales, sla, rfm, funnel


# ---------------------------------------------------------------------------
# Salida: CSV + TMDL en modo Import con datos incrustados
# ---------------------------------------------------------------------------
SCHEMAS = {
    "gold_dm_sales_performance": [("year_month", "string"), ("city", "string"), ("segment", "string"),
        ("product_category", "string"), ("total_orders", "int64"), ("total_units_sold", "int64"),
        ("total_gross_revenue", "double"), ("total_billed_amount", "double"), ("avg_order_ticket", "double")],
    "gold_dm_logistics_sla": [("carrier", "string"), ("city", "string"), ("delivery_status", "string"),
        ("total_shipments", "int64"), ("on_time_shipments", "int64"), ("avg_promised_days", "double"),
        ("avg_actual_days", "double"), ("avg_delay_days", "double"), ("sla_on_time_pct", "double"),
        ("avg_shipping_cost", "double")],
    "gold_dm_customer_360_rfm": [("customer_id", "string"), ("full_name", "string"), ("city", "string"),
        ("segment", "string"), ("age", "int64"), ("frequency_orders", "int64"), ("monetary_ltv", "double"),
        ("avg_ticket", "double"), ("last_order_date", "dateTime"), ("recency_days", "int64"),
        ("customer_on_time_experience_pct", "double"), ("rfm_tier", "string")],
    "gold_dq_layer_funnel": [("entity", "string"), ("stage", "string"), ("stage_order", "int64"), ("records", "int64")],
    "audit_bronze_quality": [("entity", "string"), ("check_name", "string"), ("records", "int64")],
}
M_TYPE = {"string": "type text", "int64": "Int64.Type", "double": "type number", "dateTime": "type date"}


def to_json_cell(v):
    return v.isoformat() if isinstance(v, date) else v


def m_expression(name, rows):
    cols = SCHEMAS[name]
    payload = json.dumps([[to_json_cell(v) for v in r] for r in rows], ensure_ascii=False, separators=(",", ":"))
    b64 = base64.b64encode(zlib.compress(payload.encode("utf-8"), 9)[2:-4]).decode()  # deflate crudo
    names = ", ".join(f'"{c}"' for c, _ in cols)
    types = ", ".join(f'{{"{c}", {M_TYPE[t]}}}' for c, t in cols)
    date_cols = [c for c, t in cols if t == "dateTime"]
    lines = [
        "let",
        f'    Datos = Json.Document(Binary.Decompress(Binary.FromText("{b64}", BinaryEncoding.Base64), Compression.Deflate)),',
        f'    #"Tabla0" = Table.FromRows(Datos, {{{names}}}),',
    ]
    last = '#"Tabla0"'
    for i, c in enumerate(date_cols):
        lines.append(f'    Fechas{i} = Table.TransformColumns({last}, {{{{"{c}", each if _ = null then null else Date.FromText(_), type nullable date}}}}),')
        last = f"Fechas{i}"
    lines.append(f"    Tipos = Table.TransformColumnTypes({last}, {{{types}}})")
    lines += ["in", "    Tipos"]
    return "\n".join("\t\t\t\t" + l for l in lines)


def patch_tmdl(name, rows):
    path = os.path.join(TABLES_DIR, f"{name}.tmdl")
    txt = open(path, encoding="utf-8").read()
    head = txt.split("\tpartition ")[0].rstrip() + "\n\n"
    part = (f"\tpartition {name} = m\n\t\tmode: import\n\t\tsource =\n{m_expression(name, rows)}\n\n"
            f"\tannotation PBI_ResultType = Table\n")
    open(path, "w", encoding="utf-8", newline="\n").write(head + part)


def write_csv(name, rows):
    with open(os.path.join(HERE, f"{name}.csv"), "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow([c for c, _ in SCHEMAS[name]])
        w.writerows([[to_json_cell(v) if v is not None else "" for v in r] for r in rows])


def main():
    cl, ol = generate_raw()
    bc, bo = read_permissive(cl, CUST_COLS), read_permissive(ol, ORD_COLS)
    aud = audit(bc, bo)
    cs, os_, stats = silver(bc, bo)
    sales, sla, rfm, funnel = gold(cs, os_, stats)
    out = {"gold_dm_sales_performance": sales, "gold_dm_logistics_sla": sla, "gold_dm_customer_360_rfm": rfm,
           "gold_dq_layer_funnel": funnel, "audit_bronze_quality": [list(a) for a in aud]}
    for name, rows in out.items():
        write_csv(name, rows)
        patch_tmdl(name, rows)
        print(f"{name:<28} -> {len(rows):>4} filas")
    for e, s, n in stats:
        print(f"  {e:<10} {s:<28} {n}")


if __name__ == "__main__":
    main()
