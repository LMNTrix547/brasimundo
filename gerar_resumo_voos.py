"""Builds the airfare summary files the site reads, from ANAC's monthly fare files.

Usage, from the root of the data repo (the same command every month):
    python gerar_resumo_voos.py <folder or zip, ...>

Give it every monthly file you have (folders or zip archives, in any mix). It rebuilds the whole summary:
  data/voos/nacional_mensal.csv   national average and typical range, every month
  data/voos/rotas_mensal.csv      route detail, the last KEEP_ROUTE_MONTHS months only (keeps the file small)
  data/voos.json                  status, coverage and what was read
Commit those files. Raw ANAC files are not committed (they are large).
"""
import csv, datetime, glob, importlib.util, io, json, os, sys, zipfile
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("ingest", os.path.join(HERE, "ingest.py"))
ing = importlib.util.module_from_spec(spec); spec.loader.exec_module(ing)

KEEP_ROUTE_MONTHS = 12
ROUTE_MIN_SEATS = 500   # a route-month is kept in the route file only with at least this many seats sold
# Airlines present in every month of the monthly files. The fixed-sample series uses only these,
# so year-over-year and seasonal comparisons are not affected by airlines entering or leaving the sample.
CORE = {"ABJ", "AZU", "GLO", "TAM"}

# ICAO (file) -> IATA (site). Each code was checked against the city name in the ANAC traffic file.
# The six metropolitan airports are accepted by hand: each is the capital's main airport.
MAPPING = {"SBGR": "GRU", "SBSP": "CGH", "SBRJ": "SDU", "SBGL": "GIG", "SBBR": "BSB", "SBSV": "SSA", "SBPA": "POA",
           "SBCT": "CWB", "SBCF": "CNF", "SBRF": "REC", "SBFZ": "FOR", "SBBE": "BEL", "SBEG": "MAO", "SBMO": "MCZ",
           "SBFL": "FLN", "SBJP": "JPA", "SBAR": "AJU", "SBMQ": "MCP", "SBBV": "BVB", "SBPV": "PVH", "SBCY": "CGB",
           "SBGO": "GYN", "SBVT": "VIX", "SBSL": "SLZ", "SBTE": "THE"}

def decode(raw):
    try: return raw.decode("utf-8")
    except UnicodeDecodeError: return raw.decode("cp1252")

def read_rows(name, raw_bytes, stats):
    """Yields normalised rows from one monthly file, whichever column layout it uses."""
    text = decode(raw_bytes)
    reader = csv.reader(io.StringIO(text), delimiter=";")
    header = [h.strip().upper() for h in next(reader)]
    if header[:3] == ["ANO", "MES", "EMPRESA"]:
        layout = "curto"; col = {"ano": 0, "mes": 1, "emp": 2, "ori": 3, "des": 4, "tar": 5, "ass": 6}
    else:
        layout = "longo"; h = [x.lower() for x in header]
        col = {"ano": h.index("nr_ano_referencia"), "mes": h.index("nr_mes_referencia"),
               "emp": h.index("sg_empresa_icao"), "ori": h.index("sg_icao_origem"), "des": h.index("sg_icao_destino"),
               "tar": h.index("nr_tarifa"), "ass": h.index("nr_assentos")}
    stats["layout"] = layout
    months = Counter()
    for r in reader:
        stats["rows"] += 1
        try:
            ano, mes = int(r[col["ano"]]), int(r[col["mes"]])
            fare = float(r[col["tar"]].replace(",", "."))
            seats = float(r[col["ass"]].replace(",", "."))
        except (ValueError, IndexError):
            stats["skipped"] += 1; continue
        if fare <= 0 or seats <= 0:
            stats["skipped"] += 1; continue
        months[(ano, mes)] += 1
        stats["fare_min"] = min(stats.get("fare_min", fare), fare)
        stats["fare_max"] = max(stats.get("fare_max", fare), fare)
        stats["airlines"].add(r[col["emp"]])
        o, d = r[col["ori"]], r[col["des"]]
        yield {"mes": f"{ano:04d}-{mes:02d}", "origem": MAPPING.get(o, o), "destino": MAPPING.get(d, d),
               "empresa": r[col["emp"]], "tarifa": fare, "assentos": seats}
    stats["months"] = sorted(f"{a:04d}-{m:02d}" for a, m in months)

def sources(paths):
    """Yields (name, bytes) for every monthly CSV in the given folders or zip archives."""
    for p in paths:
        if p.lower().endswith(".zip"):
            z = zipfile.ZipFile(p)
            for info in sorted(z.infolist(), key=lambda i: i.filename):
                if info.filename.upper().endswith(".CSV"):
                    yield f"{os.path.basename(p)}:{info.filename}", z.open(info).read()
        else:
            for f in sorted(glob.glob(os.path.join(p, "*.CSV")) + glob.glob(os.path.join(p, "*.csv"))):
                yield os.path.basename(f), open(f, "rb").read()

def write_core(acc_core):
    cols = ["mes", "bilhetes", "suprimido", "tarifa_media", "p10", "p50", "p90", "ate_500", "ate_1000", "ate_1500", "acima_1500", "aproximado"]
    path = os.path.join(ing.OUT, "voos", "nacional_nucleo_mensal.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(cols)
        for mes in sorted(acc_core.months):
            st = acc_core.stats(mes)
            w.writerow([mes] + [st.get(c, "") for c in cols[1:-1]] + [True])
    return len(acc_core.months)

def feed(rows, acc, acc_core):
    """Passes each normalised row on, and feeds the national series (all airlines, and the fixed core)."""
    for r in rows:
        acc.add(r["mes"], r["tarifa"], r["assentos"])
        if r["empresa"] in CORE:
            acc_core.add(r["mes"], r["tarifa"], r["assentos"])
        yield r

def main(paths):
    ing.VOOS_MIN_SEATS = 100
    ing.OUT = os.path.join(HERE, "data")
    acc = ing.NationalAccumulator(); acc_core = ing.NationalAccumulator()
    routes, log, skipped_total = {}, [], 0
    airlines_all, all_months = set(), set()
    for name, raw in sources(paths):
        st = {"rows": 0, "skipped": 0, "airlines": set()}
        part, sk = ing.aggregate_anac_rows(feed(read_rows(name, raw, st), acc, acc_core))
        skipped_total += sk
        airlines_all |= st["airlines"]; all_months |= set(st.get("months", []))
        last = sorted({k[0] for k in part})
        cutoff = None
        for k, v in part.items():
            routes[k] = v
        log.append({"arquivo": name, "layout": st.get("layout"), "linhas": st["rows"], "ignoradas": sk,
                    "meses": st.get("months"), "tarifa_min": st.get("fare_min"), "tarifa_max": st.get("fare_max"),
                    "companhias": sorted(st["airlines"])})
        print(f"{name}: {st['rows']:,} rows, {sk} skipped, layout {st.get('layout')}, months {st.get('months')}", flush=True)
        del raw
    all_keys = sorted({k[0] for k in routes})
    keep_from = all_keys[-KEEP_ROUTE_MONTHS] if len(all_keys) >= KEEP_ROUTE_MONTHS else all_keys[0]
    kept = {k: v for k, v in routes.items() if k[0] >= keep_from and v.get("assentos", 0) >= ROUTE_MIN_SEATS}
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ing.write_voos(stamp, kept, skipped=skipped_total, national=acc)
    write_core(acc_core)
    doc_path = os.path.join(ing.OUT, "voos.json")
    doc = json.load(open(doc_path, encoding="utf-8"))
    months = sorted(acc.months)
    doc["cobertura"] = (f"Amostra: {len(airlines_all)} companhias ({', '.join(sorted(airlines_all))}). "
                        f"Cerca de um quarto dos assentos domésticos da estatística de tráfego da ANAC.")
    doc["periodo"] = f"{months[0]} a {months[-1]}" if months else None
    doc["meses_nacionais"] = len(months)
    doc["rotas_detalhadas_desde"] = keep_from
    doc["valores"] = "nominais (sem correção pela inflação)"
    doc["nucleo"] = sorted(CORE)
    doc["rotas_minimo_assentos"] = ROUTE_MIN_SEATS
    doc["meses_nucleo"] = len(acc_core.months)
    doc["arquivos"] = log
    json.dump(doc, open(doc_path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("status:", doc["status"], "|", doc["message"], "| months:", len(months), "| skipped:", skipped_total, flush=True)

if __name__ == "__main__":
    if len(sys.argv) < 2: sys.exit(__doc__)
    main(sys.argv[1:])
