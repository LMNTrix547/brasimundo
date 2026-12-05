#!/usr/bin/env python3
"""Brasimundo ingestion v0.1: Banco Central do Brasil open data.

Pulls Selic, IPCA 12m, PTAX USD/EUR, unemployment (IBGE, national and by state), gross debt and the Focus IPCA 2026 median. Python standard library only.
Writes:
  data/latest.json          newest value per series
  data/history/<id>.csv     every ref_date ever seen (deduplicated)
  data/status.json          per-source run log (proof of a live collection)
A source is only "ok" if THIS run fetched it live. Failures never write a guess.
"""
import csv, json, os, re, time, urllib.request
from datetime import datetime, timedelta, timezone

OUT = os.path.dirname(os.path.abspath(__file__)) + "/data"
NOW = datetime.now(timezone.utc)
UA = {"User-Agent": "brasimundo-ingest/0.1"}
SGS_RANGE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{c}/dados?formato=json&dataInicial={a}&dataFinal={b}"
PTAX = ("https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
        "{fn}?{args}&$format=json&$orderby=dataHoraCotacao%20desc")
LIC = "Dados abertos (Banco Central do Brasil)"

def get(url, tries=3):
    err = None
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
                return json.load(r)
        except Exception as e:  # network, HTTP, JSON
            err = e; time.sleep(2 * (i + 1))
    raise RuntimeError(f"{type(err).__name__}: {err}")

def sgs(code):
    # Ask for a date range that ends today, so the feed never returns future-dated rows
    # (it now publishes scheduled Copom dates; "last N rows" can be all future).
    start = (NOW.date() - timedelta(days=730)).strftime("%d/%m/%Y")
    end = NOW.date().strftime("%d/%m/%Y")
    rows = get(SGS_RANGE.format(c=code, a=start, b=end))
    today = NOW.date()
    for d in reversed(rows):
        ref_date = datetime.strptime(d["data"], "%d/%m/%Y").date()
        if ref_date <= today:
            return float(d["valor"]), ref_date.isoformat()
    raise RuntimeError(f"SGS {code}: no non-future rows in {start}..{end}")

def _ptax_rows(currency, days, top=None):
    end, start = NOW.date(), NOW.date() - timedelta(days=days)
    f = lambda d: d.strftime("'%m-%d-%Y'")
    if currency == "USD":
        url = PTAX.format(fn="CotacaoDolarPeriodo(dataInicial=@i,dataFinalCotacao=@f)",
                          args=f"@i={f(start)}&@f={f(end)}")
    else:
        url = PTAX.format(fn="CotacaoMoedaPeriodo(moeda=@m,dataInicial=@i,dataFinalCotacao=@f)",
                          args=f"@m='{currency}'&@i={f(start)}&@f={f(end)}")
    if top: url += f"&$top={top}"
    return [r for r in get(url)["value"] if str(r.get("tipoBoletim", "Fechamento")).startswith("Fechamento")]

def ptax(currency):
    r = _ptax_rows(currency, 10)[0]  # newest closing bulletin
    return float(r["cotacaoVenda"]), r["dataHoraCotacao"][:10]

def ptax_history(currency):
    out = {}
    for r in _ptax_rows(currency, 730, top=10000):  # newest first: keep the first (latest) per day
        out.setdefault(r["dataHoraCotacao"][:10], float(r["cotacaoVenda"]))
    return sorted(out.items())

def sgs_history(code, days=730):
    start = (NOW.date() - timedelta(days=days)).strftime("%d/%m/%Y")
    end = NOW.date().strftime("%d/%m/%Y")
    out = []
    for d in get(SGS_RANGE.format(c=code, a=start, b=end)):
        ref = datetime.strptime(d["data"], "%d/%m/%Y").date()
        if ref <= NOW.date(): out.append((ref.isoformat(), float(d["valor"])))
    return out

# IBGE SIDRA, table 6381 (PNAD Contínua), variable 4099: unemployment rate.
# Each row carries D2C = YYYYMM of the last month of the moving quarter.
SIDRA = "https://apisidra.ibge.gov.br/values/t/6381/n1/all/v/4099/p/last%201/d/v4099%201"

# Banco Central, Expectativas de Mercado: median of the Focus survey for IPCA 2026.
FOCUS = ("https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/"
         "ExpectativasMercadoAnuais?$filter=Indicador%20eq%20'IPCA'%20and%20DataReferencia%20eq%20'2026'"
         "&$orderby=Data%20desc&$top=1&$format=json")

def unemployment():
    row = get(SIDRA)[1]  # index 0 is the header row
    # SIDRA gives one column per dimension: D1 territory, D2 variable, D3 period.
    # The period is the only 6-digit code (YYYYMM), so find it by shape, not by position.
    periods = [v for k, v in row.items()
               if k.startswith("D") and k.endswith("C") and isinstance(v, str)
               and len(v) == 6 and v.isdigit()]
    if not periods:
        raise RuntimeError(f"no period code in SIDRA row: {sorted(row)}")
    p = periods[0]
    return float(row["V"]), f"{p[:4]}-{p[4:6]}-01"

def focus_ipca_2026():
    r = get(FOCUS)["value"][0]
    return float(r["Mediana"]), r["Data"][:10]

def unemployment_history():
    rows = get(SIDRA.replace("p/last%201", "p/last%2024"))[1:]  # index 0 is the header row
    out = []
    for row in rows:
        p = next(v for k, v in row.items() if k.startswith("D") and k.endswith("C")
                 and isinstance(v, str) and len(v) == 6 and v.isdigit())
        out.append((f"{p[:4]}-{p[4:6]}-01", float(row["V"])))
    return sorted(out)

FOCUS_ALL = ("https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/"
             "ExpectativasMercadoAnuais?$filter=Indicador%20eq%20'IPCA'%20and%20DataReferencia%20eq%20'2026'"
             "&$orderby=Data%20asc&$top=2000&$format=json")

def focus_history():
    out = {}
    for r in get(FOCUS_ALL)["value"]:
        d = r["Data"][:10]
        if d >= "2025-01-01": out.setdefault(d, float(r["Mediana"]))  # one value per survey date
    if not out: raise RuntimeError("no Focus survey rows from 2025 on")
    return sorted(out.items())

# Unemployment for each of the 27 states (IBGE SIDRA, table 6381, territory level UF).
# SIDRA uses the IBGE state code, so map it to the two-letter abbreviation.
STATE_UF = {"11":"RO","12":"AC","13":"AM","14":"RR","15":"PA","16":"AP","17":"TO",
            "21":"MA","22":"PI","23":"CE","24":"RN","25":"PB","26":"PE","27":"AL","28":"SE","29":"BA",
            "31":"MG","32":"ES","33":"RJ","35":"SP","41":"PR","42":"SC","43":"RS",
            "50":"MS","51":"MT","52":"GO","53":"DF"}
# State unemployment (27 UFs). Sources are tried in order; the first that returns all 27 states wins.
# Table 6468 is IBGE's PNAD Contínua table for state-level data (variable 4099, the unemployment rate).
# Every failure is recorded in status.json with what IBGE actually returned.
STATE_SOURCES = [
    ("SIDRA 6468", "https://apisidra.ibge.gov.br/values/t/6468/n3/all/v/4099/p/last%201", "sidra"),
    ("SIDRA 6381", "https://apisidra.ibge.gov.br/values/t/6381/n3/all/v/4099/p/last%201", "sidra"),
    ("IBGE agregados 6381", "https://servicodados.ibge.gov.br/api/v3/agregados/6381/periodos/-1/variaveis/4099?localidades=N3[all]", "agregados"),
]

def _states_from_sidra(rows):
    # The column holding the state code is not always D1C: with several territorial levels SIDRA
    # numbers the columns differently. So look for the first D<n>C column whose value is a UF code.
    out, codes_seen = {}, set()
    for row in rows[1:]:  # index 0 is the header row
        uf_col = next((k for k, v in row.items() if re.fullmatch(r"D\d+C", k)
                       and str(v) in STATE_UF), None)
        if uf_col is None: continue
        uf = STATE_UF[str(row[uf_col])]; codes_seen.add(str(row[uf_col]))
        try:
            value = float(row["V"])
        except (TypeError, ValueError):
            continue  # unpublished value (SIDRA uses symbols); the count check below catches the gap
        p = next((v for k, v in row.items() if re.fullmatch(r"D\d+C", k)
                  and isinstance(v, str) and len(v) == 6 and v.isdigit()), None)
        if p is None: raise RuntimeError(f"no period code for {uf}")
        out[uf] = {"name": row.get(uf_col.replace("C", "N"), uf), "value": value,
                   "ref_date": f"{p[:4]}-{p[4:6]}-01"}
    if len(out) != 27:
        cols = sorted({k for r in rows[1:4] for k in r})
        raise RuntimeError(f"{len(out)} states from {len(rows) - 1} rows; state codes seen {sorted(codes_seen)[:6]}; "
                           f"columns {cols[:14]}")
    return out

def _states_from_agregados(data):
    out = {}
    series = data[0]["resultados"][0]["series"]
    for s in series:
        uf = STATE_UF.get(str(s["localidade"]["id"]))
        if uf is None: continue
        valid = {k: v for k, v in s["serie"].items() if v not in (None, "", "-", "...")}
        if not valid: continue
        period = max(valid)  # YYYYMM keys: the latest period sorts last
        out[uf] = {"name": s["localidade"].get("nome", uf), "value": float(valid[period]),
                   "ref_date": f"{period[:4]}-{period[4:6]}-01"}
    if len(out) != 27:
        raise RuntimeError(f"{len(out)} states from {len(series)} series")
    return out

def states_unemployment():
    errors = []
    for label, url, kind in STATE_SOURCES:
        try:
            data = get(url, tries=2)
            states = _states_from_agregados(data) if kind == "agregados" else _states_from_sidra(data)
            bad = [uf for uf, x in states.items() if not in_range("desemprego", x["value"])]
            if bad: raise RuntimeError(f"implausible values for {bad}")
            return states
        except Exception as e:
            errors.append(f"{label}: {str(e)[:200]}")
    raise RuntimeError(" | ".join(errors))

# Average earnings per worker by state (IBGE, SIDRA table 4660): real income usually received from all jobs.
# The table is annual: the period is a year (2025), so each value is that year's average, in R$ per month.
# Both sources list the 27 states; the first that works wins.
SALARIO_SOURCES = [
    ("SIDRA 4660 com Brasil", "https://apisidra.ibge.gov.br/values/t/4660/n1/all/n3/all/v/all/p/last%201", "sidra"),
    ("SIDRA 4660 só UFs", "https://apisidra.ibge.gov.br/values/t/4660/n3/all/v/all/p/last%201", "sidra"),
]

def _period_of(row):
    # Monthly tables give YYYYMM codes; the annual table gives a year (2025) that matches its own name.
    for k, v in row.items():
        if not re.fullmatch(r"D\d+C", k) or not isinstance(v, str): continue
        if len(v) == 6 and v.isdigit(): return f"{v[:4]}-{v[4:6]}-01"
        if re.fullmatch(r"(19|20)\d\d", v) and str(row.get(k.replace("C", "N"), "")) == v:
            return f"{v}-12-31"
    return None

def _salario_rows(rows):
    out = {}
    for row in rows[1:]:  # index 0 is the header row
        names = {k: str(v) for k, v in row.items() if re.fullmatch(r"D\d+N", k)}
        var = next((v for v in names.values() if "rendimento m" in v.lower()), None)
        if var is None: continue
        lv = var.lower()
        if not ("habitual" in lv and "todos os trabalhos" in lv and "real" in lv): continue
        if any(x in lv for x in ("massa", "efetiv", "nominal")): continue
        code_col = next((k for k, v in row.items() if re.fullmatch(r"D\d+C", k)
                         and (str(v) in STATE_UF or (str(v) == "1" and names.get(k.replace("C", "N")) == "Brasil"))), None)
        if code_col is None: continue
        code = str(row[code_col])
        key = "BR" if code == "1" else STATE_UF[code]
        try:
            value = float(row["V"])
        except (TypeError, ValueError):
            continue
        ref = _period_of(row)
        if ref is None: raise RuntimeError(f"no period code for {key}")
        totals = sum(1 for v in names.values() if v.strip().lower() == "total")
        if key not in out or totals > out[key]["_totals"]:
            out[key] = {"name": names.get(code_col.replace("C", "N"), key), "value": value,
                        "ref_date": ref, "_totals": totals}
    for v in out.values(): v.pop("_totals", None)
    states = [k for k in out if k != "BR"]
    if len(states) != 27:
        seen = sorted({v for r in rows[1:4] for k, v in r.items() if re.fullmatch(r"D\d+N", k)})[:8]
        raise RuntimeError(f"{len(states)} states with the measure from {len(rows) - 1} rows; names seen {seen}")
    bad = [k for k, v in out.items() if not (500 <= v["value"] <= 20000)]
    if bad: raise RuntimeError(f"implausible earnings for {bad}")
    return out

def salarios_uf():
    if not SALARIO_SOURCES:
        raise RuntimeError("tabela SIDRA por UF para rendimento médio ainda não confirmada")
    errors = []
    for label, url, kind in SALARIO_SOURCES:
        try:
            return _salario_rows(get(url, tries=2))
        except Exception as e:
            errors.append(f"{label}: {str(e)[:200]}")
    raise RuntimeError(" | ".join(errors))

HISTORY = {  # one-time backfill so charts have a past; the daily job only adds the newest point
    "selic_meta": lambda: sgs_history(432),
    "ipca_12m": lambda: sgs_history(13522),
    "divida_bruta": lambda: sgs_history(13762),
    "ptax_usd": lambda: ptax_history("USD"),
    "ptax_eur": lambda: ptax_history("EUR"),
    "desemprego": unemployment_history,
    "focus_ipca_2026": focus_history,
    "balanca_comercial": lambda: sgs_history(BALANCA_SGS),
}

# Banco Central, balança comercial (bens), Balanço de Pagamentos, mensal, US$ milhões (SGS 22707).
# The indicator is the year-to-date balance: the sum of the monthly values for the latest year.
BALANCA_SGS = 22707

_BALANCA = {"monthly": []}  # the monthly series behind the year-to-date figure

def balanca_ytd():
    rows = sgs_history(BALANCA_SGS)
    if not rows: raise RuntimeError("no rows from SGS 22707")
    _BALANCA["monthly"] = rows
    year = max(d[:4] for d, _ in rows)
    ytd = [(d, v) for d, v in rows if d[:4] == year]
    return sum(v for _, v in ytd), max(d for d, _ in ytd)

SERIES = [  # id, name, unit, frequency, max age in days before "stale", fetcher
    ("selic_meta", "Selic meta (SGS 432)", "% a.a.", "a cada decisão", 60, lambda: sgs(432)),
    # monthly series are dated on the 1st of the reference month and released ~10 days later,
    # so 75 days is the realistic limit before it is really stale.
    # Unemployment and gross debt publish about two months after the reference month: 100 days.
    ("ipca_12m", "IPCA 12 meses (SGS 13522, origem IBGE)", "%", "mensal", 75, lambda: sgs(13522)),
    ("ptax_usd", "PTAX dólar, venda", "R$", "diária", 5, lambda: ptax("USD")),
    ("ptax_eur", "PTAX euro, venda", "R$", "diária", 5, lambda: ptax("EUR")),
    ("desemprego", "Taxa de desocupação (PNAD Contínua, IBGE)", "%", "trimestre móvel", 100, unemployment),
    ("divida_bruta", "Dívida bruta do governo geral (SGS 13762)", "% do PIB", "mensal", 100, lambda: sgs(13762)),
    ("focus_ipca_2026", "Focus: IPCA 2026, mediana", "%", "semanal", 14, focus_ipca_2026),
    ("balanca_comercial", "Balança comercial, acumulado no ano (SGS 22707)", "US$ milhões", "mensal", 75, balanca_ytd),
]

# Plausible range per series. A value outside it is rejected as a failed fetch, so a wrong
# series code or unit cannot reach the site as a current number. Wide on purpose: this only
# catches gross errors, not ordinary movements.
PLAUSIBLE = {
    "selic_meta": (0, 40),
    "ipca_12m": (-5, 40),
    "ptax_usd": (1, 20),
    "ptax_eur": (1, 25),
    "desemprego": (0, 40),
    "divida_bruta": (20, 150),   # % do PIB
    "focus_ipca_2026": (-5, 40),
    "balanca_comercial": (-100000, 200000),  # US$ milhões, year to date
}

def in_range(sid, value):
    lo, hi = PLAUSIBLE.get(sid, (float("-inf"), float("inf")))
    return lo <= value <= hi

# Macro-pressure index: a monthly summary of five measured conditions. Forecasts are left out,
# and so is the Focus series, which has too little history to join a monthly index.
# Method: each component is divided by its value in the base month, the five ratios are averaged
# with equal weights, and the result is multiplied by 100. Higher means more pressure: higher
# rates, inflation, unemployment and debt, and a weaker real (a higher dollar).
INDEX_COMPONENTS = [
    ("selic_meta", "Selic meta"),
    ("ipca_12m", "IPCA 12 meses"),
    ("desemprego", "Desemprego"),
    ("divida_bruta", "Dívida bruta"),
    ("ptax_usd", "Dólar (PTAX)"),
]

def _monthly_last(path, today):
    best = {}
    if not os.path.exists(path): return {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            d = r["ref_date"]
            if d > today: continue  # future-dated rows are never facts
            try: v = float(r["value"])
            except (TypeError, ValueError): continue
            m = d[:7]
            if m not in best or d > best[m][0]: best[m] = (d, v)
    return {m: v for m, (d, v) in best.items()}

def build_pressure_index():
    today = NOW.date().isoformat()
    monthly = {k: _monthly_last(f"{OUT}/history/{k}.csv", today) for k, _ in INDEX_COMPONENTS}
    common = sorted(set.intersection(*(set(m) for m in monthly.values())))
    if len(common) < 6: raise RuntimeError(f"only {len(common)} months with all five components")
    base = common[0]
    n = len(INDEX_COMPONENTS)
    series = [{"month": m, "value": round(100 * sum(monthly[k][m] / monthly[k][base] for k, _ in INDEX_COMPONENTS) / n, 2)}
              for m in common]
    components = [{"key": k, "label": lab, "weight": round(1 / n, 4), "base": monthly[k][base],
                   "latest": monthly[k][common[-1]]} for k, lab in INDEX_COMPONENTS]
    stamp = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
    doc = {"name": "Índice de pressão macroeconômica", "base_month": base, "base_value": 100,
           "latest_month": common[-1], "components": components, "series": series, "months": len(series),
           "retrieved_at": stamp, "source": "Derivado de séries oficiais (Banco Central do Brasil e IBGE)",
           "license": LIC, "verification_level": "N5 (derivado)"}
    json.dump(doc, open(f"{OUT}/indice_pressao.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    with open(f"{OUT}/indice_pressao.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["month", "value"])
        for row in series: w.writerow([row["month"], row["value"]])
    return len(series)

# ---- Focus table (all indicators and years) -----------------------------------------------------
# Banco Central, Expectativas de Mercado. For each indicator and reference year we keep the median of the
# newest survey date, using the base that covers all respondents. Failures are recorded, never invented.
FOCUS_TABLE = [
    ("IPCA", ["2026", "2027", "2028"], (-5, 40)),
    ("PIB Total", ["2026", "2027"], (-10, 15)),
    ("Selic", ["2026", "2027"], (0, 40)),
    ("Câmbio", ["2026", "2027"], (1, 20)),
]
FOCUS_BASE = "https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/ExpectativasMercadoAnuais"

def focus_url(indicador, ref):
    from urllib.parse import quote
    flt = f"Indicador eq '{indicador}' and DataReferencia eq '{ref}'"
    return f"{FOCUS_BASE}?$filter={quote(flt)}&$orderby=Data%20desc&$top=40&$format=json"

def focus_table():
    rows, errors = [], []
    for indicador, refs, (lo, hi) in FOCUS_TABLE:
        for ref in refs:
            try:
                data = get(focus_url(indicador, ref))["value"]
            except Exception as e:
                errors.append(f"{indicador} {ref}: {str(e)[:80]}"); continue
            if not data:
                errors.append(f"{indicador} {ref}: sem linhas"); continue
            newest = data[0]["Data"][:10]  # the feed is ordered newest first
            same = [r for r in data if r["Data"][:10] == newest]
            pick = [r for r in same if str(r.get("baseCalculo", "0")) == "0"] or same
            r = pick[0]
            try:
                med = float(r["Mediana"])
            except (TypeError, ValueError, KeyError):
                errors.append(f"{indicador} {ref}: sem mediana"); continue
            if not (lo <= med <= hi):
                errors.append(f"{indicador} {ref}: valor implausível {med}"); continue
            rows.append({
                "indicador": indicador, "referencia": ref, "data_pesquisa": newest,
                "mediana": med,
                "media": float(r["Media"]) if r.get("Media") not in (None, "") else None,
                "respondentes": int(r["numeroRespondentes"]) if r.get("numeroRespondentes") not in (None, "") else None,
            })
    if not rows: raise RuntimeError("; ".join(errors) or "nenhuma linha")
    return rows, errors

def load(path, default):
    try:
        with open(path, encoding="utf-8") as f: return json.load(f)
    except Exception: return default

def append_history(sid, ref, value, retrieved):
    p = f"{OUT}/history/{sid}.csv"
    seen = set()
    if os.path.exists(p):
        with open(p, newline="", encoding="utf-8") as f:
            seen = {r["ref_date"] for r in csv.DictReader(f)}
    if ref in seen: return
    new = not os.path.exists(p)
    with open(p, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new: w.writerow(["ref_date", "value", "retrieved_at", "verification_level"])
        w.writerow([ref, value, retrieved, "N5"])

HISTORY_VERSION = {"balanca_comercial": 2, "focus_ipca_2026": 2}

def migrate_history_once(sid, stamp):
    """Rebuilds a series' history once, from the source, when the stored history is known to be wrong.
    The old file is only replaced after the new rows arrive, so a failed request keeps what was there."""
    v = HISTORY_VERSION.get(sid)
    if not v: return "n/a"
    marker = f"{OUT}/history/{sid}.v{v}"
    if os.path.exists(marker): return "done"
    try:
        rows = [(d, val) for d, val in HISTORY[sid]() if in_range(sid, val)]
    except Exception as e:
        return "pending: " + str(e)[:120]
    if not rows: return "pending: no rows"
    p = f"{OUT}/history/{sid}.csv"
    if os.path.exists(p): os.remove(p)
    for d, val in rows: append_history(sid, d, val, stamp)
    open(marker, "w").write(stamp)
    return f"rebuilt: {len(rows)} rows from {rows[0][0]}"

def backfill(sid, stamp):
    fn = HISTORY.get(sid)
    if not fn: return "n/a"
    p = f"{OUT}/history/{sid}.csv"
    have = 0
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f: have = sum(1 for _ in f) - 1
    if have >= 20: return "skipped"  # already has a past
    try:
        rows = [(ref, val) for ref, val in fn() if in_range(sid, val)]
        for ref, val in rows: append_history(sid, ref, val, stamp)
        return f"ok:{len(rows)}"
    except Exception as e:  # never fail the run because charts could not be backfilled
        return "failed:" + str(e)[:150]

# ---- Data quality (roadmap phase 1) -------------------------------------------------------------
# Each history file is cleaned (future-dated and duplicate rows are removed, order is fixed) and then
# summarised. The report separates collection status (did the last run fetch it?) from observation
# status (is the underlying number current?), and flags gaps in monthly series.
HISTORY_FIELDS = ["ref_date", "value", "retrieved_at", "verification_level"]

def clean_history(sid, today):
    p = f"{OUT}/history/{sid}.csv"
    if not os.path.exists(p): return {"removed_future": 0, "removed_duplicates": 0, "rows": 0}
    with open(p, newline="", encoding="utf-8") as f: rows = list(csv.DictReader(f))
    kept, future, dup = {}, 0, 0
    for r in rows:
        d = r["ref_date"]
        if d > today: future += 1; continue      # a scheduled or future value is never a fact
        if d in kept: dup += 1; continue
        kept[d] = r
    ordered = [kept[d] for d in sorted(kept)]
    if future or dup or [r["ref_date"] for r in rows] != [r["ref_date"] for r in ordered]:
        with open(p, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=HISTORY_FIELDS, extrasaction="ignore")
            w.writeheader(); w.writerows(ordered)
    return {"removed_future": future, "removed_duplicates": dup, "rows": len(ordered)}

def monthly_gaps(dates):
    months = sorted({d[:7] for d in dates})
    if len(months) < 2: return 0
    y0, m0 = map(int, months[0].split("-")); y1, m1 = map(int, months[-1].split("-"))
    return (y1 - y0) * 12 + (m1 - m0) + 1 - len(months)

def quality_report(stamp):
    today = NOW.date().isoformat()
    latest = load(f"{OUT}/latest.json", {})
    status = load(f"{OUT}/status.json", {})
    report = {"generated_at": stamp, "datasets": {}}
    for sid, name, unit, freq, max_age, _ in SERIES:
        cl = clean_history(sid, today)
        p = f"{OUT}/history/{sid}.csv"
        dates = []
        if os.path.exists(p):
            with open(p, newline="", encoding="utf-8") as f: dates = [r["ref_date"] for r in csv.DictReader(f)]
        lat = latest.get(sid, {})
        retrieved_day = (lat.get("retrieved_at") or "")[:10]
        report["datasets"][sid] = {
            "name": name, "unit": unit, "frequency": freq,
            "observations": len(dates),
            "first_observation": min(dates) if dates else None,
            "last_observation": max(dates) if dates else None,
            "missing_months": monthly_gaps(dates) if freq in ("mensal", "trimestre móvel") else None,
            "future_rows_removed": cl["removed_future"],
            "duplicates_removed": cl["removed_duplicates"],
            "observation_after_retrieval": bool(lat.get("ref_date") and retrieved_day and lat["ref_date"] > retrieved_day),
            "collection": status.get(sid, {}).get("live_fetch", "sem registro"),
            "observation_status": lat.get("data_status", "sem dado"),
            "source": lat.get("source"), "license": lat.get("license"),
        }
    for key, label in [("estados_desemprego", "Desemprego por UF"), ("salarios_uf", "Rendimento por UF"),
                       ("indice_pressao", "Índice de pressão macroeconômica")]:
        entry = status.get(key, {})
        report["datasets"][key] = {"name": label, "collection": entry.get("live_fetch", entry.get("derived", "sem registro")),
                                   "run_at": entry.get("run_at")}
    json.dump(report, open(f"{OUT}/quality.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    return len(report["datasets"])

# ---- Consumer credit: what borrowing costs (Banco Central, SGS) --------------------------------
# Codes checked on the Banco Central's open-data metadata pages. Rates are the average rate on NEW
# operations, weighted by the value lent, in % per year. They describe new contracts, not the rate every
# borrower pays. Personal loans and payroll loans are not included until their codes are verified.
CREDIT_SERIES = [
    ("cheque_especial", "Cheque especial (pessoas físicas)", 20741),
    ("rotativo", "Cartão de crédito rotativo (pessoas físicas)", 22022),
    ("cartao_parcelado", "Cartão de crédito parcelado (pessoas físicas)", 22023),
    ("credito_pf_total", "Crédito a pessoas físicas, total", 20716),
    ("credito_pf_nao_rotativo", "Crédito a pessoas físicas, não rotativo", 27625),
    ("credito_direcionado_pf", "Crédito direcionado a pessoas físicas", 20768),
]
for _cid, _, _code in CREDIT_SERIES:
    PLAUSIBLE[_cid] = (0, 2000)                       # % a.a.; the revolving card can exceed 300%
    HISTORY[_cid] = (lambda c=_code: sgs_history(c, days=3000))

# Consumer credit index, first version: the average of three non-overlapping rates that most people meet
# (overdraft, revolving card balance, installment card purchases). Same method as the macro index:
# each rate divided by its value in the first common month, averaged with equal weights, times 100.
# Personal loans and payroll loans will join the index once their codes are verified.
INDEX_CREDIT = [("cheque_especial", "Cheque especial"), ("rotativo", "Rotativo"), ("cartao_parcelado", "Cartão parcelado")]

def credit_rates(stamp):
    out, errors = {}, []
    for cid, label, code in CREDIT_SERIES:
        try:
            value, ref = sgs(code)
            if not in_range(cid, value):
                raise RuntimeError(f"implausible value {value}; check the code and unit")
            backfill(cid, stamp)
            append_history(cid, ref, value, stamp)
            out[cid] = {"label": label, "code": code, "value": value, "ref_date": ref, "unit": "% a.a."}
        except Exception as e:
            errors.append(f"{cid} (SGS {code}): {str(e)[:120]}")
    if not out: raise RuntimeError("; ".join(errors) or "no credit series")
    json.dump({"retrieved_at": stamp, "source": "Banco Central do Brasil, SGS (taxas médias de juros das novas operações)",
               "license": "a confirmar na página de termos do Banco Central", "verification_level": "N5",
               "series": out, "errors": errors},
              open(f"{OUT}/credito.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    return out, errors

def build_credit_index():
    today = NOW.date().isoformat()
    monthly = {cid: _monthly_last(f"{OUT}/history/{cid}.csv", today) for cid, _ in INDEX_CREDIT}
    common = sorted(set.intersection(*(set(m) for m in monthly.values())))
    if len(common) < 6: raise RuntimeError(f"only {len(common)} months with all three rates")
    base = common[0]
    n = len(INDEX_CREDIT)
    series = [{"month": m, "value": round(100 * sum(monthly[k][m] / monthly[k][base] for k, _ in INDEX_CREDIT) / n, 2)}
              for m in common]
    components = [{"key": k, "label": lab, "weight": round(1 / n, 4), "base": monthly[k][base],
                   "latest": monthly[k][common[-1]]} for k, lab in INDEX_CREDIT]
    stamp = NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
    doc = {"name": "Índice de custo do crédito ao consumidor (versão inicial)", "base_month": base, "base_value": 100,
           "latest_month": common[-1], "components": components, "series": series, "months": len(series),
           "retrieved_at": stamp, "source": "Derivado de séries do Banco Central do Brasil (SGS)",
           "license": "a confirmar na página de termos do Banco Central", "verification_level": "N5 (derivado)"}
    json.dump(doc, open(f"{OUT}/indice_credito.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    with open(f"{OUT}/indice_credito.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["month", "value"])
        for row in series: w.writerow([row["month"], row["value"]])
    return len(series)

# ---- Published-values archive (Index Laboratory) ------------------------------------------------------
# Every published index month is stored with its inputs, its base values and its formula. The archive is
# append-only: a stored month is never rewritten. If a later run disagrees with a stored value, the disagreement
# is recorded as a conflict for review, and the stored value stays. verify_published() recomputes each stored
# value from its own inputs, so any published number can be reproduced.
FORMULA_EQW = "equal-weight-ratio-mean-x100"   # value = 100 × (1/n) × Σ_k (x_k / x_k,base)
ARCHIVE_TOL = 0.01                              # published values are rounded to 2 decimals

def _archive_path(index_id):
    d = os.path.join(OUT, "lab", "published")
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, f"{index_id}.jsonl")

def _read_archive(path):
    stored = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    rec = json.loads(line)
                    stored[(rec["month"], rec["version"])] = rec
    return stored

def archive_published(index_id, version, base_month, base_values, monthly_components, series, stamp):
    path = _archive_path(index_id)
    stored = _read_archive(path)
    added, conflicts = 0, []
    with open(path, "a", encoding="utf-8") as f:
        for row in series:
            m, v = row["month"], row["value"]
            key = (m, version)
            if key in stored:
                if abs(stored[key]["value"] - v) > ARCHIVE_TOL:
                    conflicts.append({"month": m, "stored": stored[key]["value"], "recomputed": v})
                continue
            rec = {"index": index_id, "version": version, "formula": FORMULA_EQW, "month": m, "value": v,
                   "components": {k: monthly_components[k][m] for k in base_values},
                   "base_month": base_month, "base": base_values, "archived_at": stamp}
            f.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")
            added += 1
    return {"added": added, "conflicts": conflicts}

def verify_published(index_id):
    """Recomputes every stored value from its own components and base values. Returns (checked, mismatches)."""
    stored = _read_archive(_archive_path(index_id))
    checked, bad = 0, []
    for (m, version), rec in stored.items():
        if rec.get("formula") != FORMULA_EQW:
            bad.append({"month": m, "reason": "unknown formula"}); continue
        ratios = [rec["components"][k] / rec["base"][k] for k in rec["base"]]
        recomputed = 100 * sum(ratios) / len(ratios)
        checked += 1
        if abs(recomputed - rec["value"]) > ARCHIVE_TOL:
            bad.append({"month": m, "stored": rec["value"], "recomputed": round(recomputed, 4)})
    return checked, bad

def archive_indices(stamp):
    out = {}
    doc = json.load(open(f"{OUT}/indice_pressao.json", encoding="utf-8"))
    keys = [c["key"] for c in doc["components"]]
    today = NOW.date().isoformat()
    mon = {k: _monthly_last(f"{OUT}/history/{k}.csv", today) for k in keys}
    months = [row["month"] for row in doc["series"]]
    comp = {k: {m: mon[k][m] for m in months} for k in keys}
    base = {c["key"]: c["base"] for c in doc["components"]}
    out["BMPI"] = archive_published("BMPI", "1.0", doc["base_month"], base, comp, doc["series"], stamp)
    doc2 = json.load(open(f"{OUT}/indice_credito.json", encoding="utf-8"))
    keys2 = [c["key"] for c in doc2["components"]]
    mon2 = {k: _monthly_last(f"{OUT}/history/{k}.csv", today) for k in keys2}
    months2 = [row["month"] for row in doc2["series"]]
    comp2 = {k: {m: mon2[k][m] for m in months2} for k in keys2}
    base2 = {c["key"]: c["base"] for c in doc2["components"]}
    out["CCI"] = archive_published("CCI", "0.1", doc2["base_month"], base2, comp2, doc2["series"], stamp)
    checks = {}
    for idx in ("BMPI", "CCI"):
        n, bad = verify_published(idx)
        checks[idx] = {"checked": n, "mismatches": bad}
    out["verify"] = checks
    return out

# ---- Air fares by route (ANAC monthly records) ------------------------------------------------------
# ANAC publishes, each month, the domestic fares sold: sale month, origin airport, destination airport, airline,
# fare value and seats sold. The file address and the exact column names have NOT been confirmed yet, so the
# fetch is off (VOOS_DOWNLOAD_URL = None) and the job records what is missing. The aggregation below is ready
# and tested; it runs as soon as the address and the header row are confirmed.
VOOS_DOWNLOAD_URL = None                      # to confirm: address of the monthly ANAC file
VOOS_COLUMNS = {"mes": "mes", "origem": "origem", "destino": "destino", "empresa": "empresa",
                "tarifa": "tarifa", "assentos": "assentos"}   # assumed names; confirm on the first file
VOOS_MIN_SEATS = 100                          # a route-month with fewer seats is not published
VOOS_BANDS = [("ate_500", 500), ("ate_1000", 1000), ("ate_1500", 1500)]  # upper limits in R$

def weighted_quantile(pairs, q):
    """pairs: [(fare, seats)]. Returns the fare at which q of the seats are at or below."""
    pairs = sorted(pairs)
    total = sum(w for _, w in pairs)
    if total <= 0: return None
    acc = 0.0
    for fare, w in pairs:
        acc += w
        if acc / total >= q: return fare
    return pairs[-1][0]

def aggregate_route_month(pairs):
    """Seat-weighted statistics for one route-month. pairs: [(fare, seats)], fares in R$ per trip."""
    seats = sum(w for _, w in pairs)
    if seats < VOOS_MIN_SEATS:
        return {"assentos": int(seats), "suprimido": True}
    mean = sum(f * w for f, w in pairs) / seats
    out = {"assentos": int(seats), "suprimido": False, "tarifa_media": round(mean, 2),
           "p10": round(weighted_quantile(pairs, 0.10), 2), "p50": round(weighted_quantile(pairs, 0.50), 2),
           "p90": round(weighted_quantile(pairs, 0.90), 2)}
    upper_prev = 0.0
    total_share = 0.0
    for name, upper in VOOS_BANDS:
        share = sum(w for f, w in pairs if upper_prev < f <= upper) / seats
        out[name] = round(share, 4); total_share += share
        upper_prev = upper
    out["acima_1500"] = round(1 - total_share, 4)
    return out

class NationalAccumulator:
    """Pools every fare sold in each month, to draw the national trend. Percentiles come from R$ 10 price bins,
    so they are approximate and are labelled as such. Months under the seat floor are suppressed, never filled."""
    BIN = 10

    def __init__(self):
        self.months = {}

    def add(self, mes, fare, seats):
        m = self.months.setdefault(mes, {"seats": 0.0, "sum": 0.0, "bins": {},
                                         "bands": {"ate_500": 0.0, "ate_1000": 0.0, "ate_1500": 0.0, "acima_1500": 0.0}})
        m["seats"] += seats
        m["sum"] += fare * seats
        b = int(fare // self.BIN)
        m["bins"][b] = m["bins"].get(b, 0.0) + seats
        if fare <= 500: m["bands"]["ate_500"] += seats
        elif fare <= 1000: m["bands"]["ate_1000"] += seats
        elif fare <= 1500: m["bands"]["ate_1500"] += seats
        else: m["bands"]["acima_1500"] += seats

    @staticmethod
    def _approx_quantile(bins, total, q):
        target, acc = q * total, 0.0
        for b in sorted(bins):
            w = bins[b]
            if acc + w >= target:
                frac = (target - acc) / w if w > 0 else 0.5
                return round((b + frac) * NationalAccumulator.BIN, 2)
            acc += w
        return round((max(bins) + 1) * NationalAccumulator.BIN, 2)

    def stats(self, mes):
        m = self.months[mes]
        if m["seats"] < VOOS_MIN_SEATS:
            return {"bilhetes": int(m["seats"]), "suprimido": True}
        n = m["seats"]
        out = {"bilhetes": int(n), "suprimido": False, "tarifa_media": round(m["sum"] / n, 2),
               "p10": self._approx_quantile(m["bins"], n, 0.10),
               "p50": self._approx_quantile(m["bins"], n, 0.50),
               "p90": self._approx_quantile(m["bins"], n, 0.90)}
        for k, v in m["bands"].items():
            out[k] = round(v / n, 4)
        return out

def write_nacional(stamp, acc):
    """Writes data/voos/nacional_mensal.csv: one row per month, national average and typical range."""
    d = os.path.join(OUT, "voos"); os.makedirs(d, exist_ok=True)
    cols = ["mes", "bilhetes", "suprimido", "tarifa_media", "p10", "p50", "p90", "ate_500", "ate_1000", "ate_1500", "acima_1500", "aproximado"]
    with open(os.path.join(d, "nacional_mensal.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(cols)
        for mes in sorted(acc.months):
            st = acc.stats(mes)
            w.writerow([mes] + [st.get(c, "") for c in cols[1:-1]] + [True])
    return len(acc.months)

def aggregate_anac_rows(rows, national=None):
    """rows: iterable of dicts with the VOOS_COLUMNS names. Returns {(mes, origem, destino): stats}.
    Rows with missing or non-numeric fields are counted and skipped, never filled in."""
    groups, skipped = {}, 0
    for r in rows:
        try:
            key = (r[VOOS_COLUMNS["mes"]], r[VOOS_COLUMNS["origem"]], r[VOOS_COLUMNS["destino"]])
            fare = float(r[VOOS_COLUMNS["tarifa"]]); seats = float(r[VOOS_COLUMNS["assentos"]])
        except (KeyError, TypeError, ValueError):
            skipped += 1; continue
        if not (fare > 0 and seats > 0):
            skipped += 1; continue
        groups.setdefault(key, []).append((fare, seats))
        if national is not None:
            national.add(key[0], fare, seats)
    return {k: aggregate_route_month(v) for k, v in groups.items()}, skipped

def write_voos(stamp, routes, skipped=0, error=None, national=None):
    """Writes data/voos/rotas_mensal.csv, data/voos/nacional_mensal.csv and data/voos.json.
    With no data, the files hold headers only and the status says what is missing."""
    d = os.path.join(OUT, "voos"); os.makedirs(d, exist_ok=True)
    write_nacional(stamp, national or NationalAccumulator())
    cols = ["mes", "origem", "destino", "assentos", "suprimido", "tarifa_media", "p10", "p50", "p90",
            "ate_500", "ate_1000", "ate_1500", "acima_1500"]
    with open(os.path.join(d, "rotas_mensal.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(cols)
        for (mes, o, dst), st in sorted(routes.items()):
            w.writerow([mes, o, dst] + [st.get(c, "") for c in cols[3:]])
    if routes:
        status = "ok"
        msg = f"{len(routes)} rotas-mês publicadas"
    else:
        status = "aguardando configuração"
        msg = ("Falta confirmar o endereço do arquivo mensal da ANAC e as colunas do cabeçalho. "
               "Até lá, nenhuma tarifa é publicada.")
    json.dump({"status": status, "message": msg, "retrieved_at": stamp, "skipped_rows": skipped,
               "source": "ANAC, tarifas aéreas domésticas comercializadas (registro mensal)",
               "license": "a confirmar nos termos de dados abertos da ANAC",
               "method": "média ponderada pelos assentos vendidos; percentis ponderados; faixas de preço por participação de assentos",
               "limits": ["data de venda, não de voo", "sem taxas de embarque nem serviços extras", "média de bilhetes, não de ofertas"],
               "error": error},
              open(os.path.join(OUT, "voos.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    return status

def fetch_voos(stamp):
    if not VOOS_DOWNLOAD_URL:
        # A summary committed to the repo (built from the monthly files) is kept, not overwritten.
        try:
            kept = json.load(open(os.path.join(OUT, "voos.json"), encoding="utf-8"))
            if kept.get("status") == "ok" and os.path.exists(os.path.join(OUT, "voos", "nacional_mensal.csv")):
                return "ok"
        except (OSError, ValueError):
            pass
        return write_voos(stamp, {})
    raise NotImplementedError("fetch of the ANAC file is enabled only after the address is confirmed")

# ---- Regularity and punctuality (ANAC, Resolução 218/2012) -------------------------------------------
# Monthly delay and cancellation percentages by company, from ANAC. The file address and column names are NOT
# confirmed, so the fetch is off (REG_DOWNLOAD_URL = None). The rules below are ready and tested.
# The punctual window is NOT confirmed (15 or 30 minutes, depending on the document); nothing here fixes it.
REG_DOWNLOAD_URL = None                       # to confirm: address of the monthly ANAC file
REG_MIN_FLIGHTS = 100                         # approved by the owner
REG_BANDS = ["pontual", "atraso_15_30", "atraso_30_60", "atraso_60_120", "atraso_120_240", "atraso_240_mais", "cancelado"]
REG_DEFINITION_STATUS = "a confirmar"

def check_regularity_shares(record):
    """Returns (ok, reason). A record whose shares do not sum to 100 is rejected, never repaired."""
    vals = [record.get(k) for k in REG_BANDS]
    if any(v is None or not isinstance(v, (int, float)) or v < 0 for v in vals):
        return False, "participação ausente ou negativa"
    total = sum(vals)
    if abs(total - 100) > 0.5:
        return False, f"participações somam {total:.1f}, não 100"
    return True, ""

def aggregate_company_regularity(rows):
    """rows: [{company, mes, flights, <bands>}]. Returns (published, rejected). Small company-months are suppressed."""
    published, rejected = [], []
    for r in rows:
        ok, reason = check_regularity_shares(r)
        if not ok:
            rejected.append({"company": r.get("company"), "mes": r.get("mes"), "reason": reason}); continue
        if not (isinstance(r.get("flights"), (int, float)) and r["flights"] >= REG_MIN_FLIGHTS):
            rejected.append({"company": r.get("company"), "mes": r.get("mes"), "reason": f"menos de {REG_MIN_FLIGHTS} voos"}); continue
        published.append({k: r[k] for k in ["company", "mes", "flights"] + REG_BANDS})
    return published, rejected

def write_regularity(stamp, rows=None, error=None):
    d = os.path.join(OUT, "regularidade"); os.makedirs(d, exist_ok=True)
    published, rejected = aggregate_company_regularity(rows or [])
    if published:
        status, msg = "ok", f"{len(published)} companhias-mês publicadas"
        with open(os.path.join(d, "companhias_mensal.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["company", "mes", "flights"] + REG_BANDS)
            w.writeheader(); w.writerows(published)
    else:
        status = "aguardando configuração"
        msg = ("Falta confirmar o endereço do arquivo mensal de atrasos e cancelamentos da ANAC, as colunas e a janela de "
               "pontualidade vigente. Até lá, nenhum percentual é publicado.")
    json.dump({"status": status, "message": msg, "retrieved_at": stamp, "min_flights": REG_MIN_FLIGHTS,
               "definition_status": REG_DEFINITION_STATUS, "rejected": rejected[:50], "rejected_count": len(rejected),
               "source": "ANAC, percentuais de atrasos e cancelamentos (Resolução nº 218/2012)",
               "license": "a confirmar nos termos de dados abertos da ANAC", "error": error},
              open(os.path.join(OUT, "regularidade.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    return status

def fetch_regularity(stamp):
    if not REG_DOWNLOAD_URL:
        return write_regularity(stamp, [])
    raise NotImplementedError("fetch of the ANAC monthly file is enabled only after the address is confirmed")

def main():
    os.makedirs(f"{OUT}/history", exist_ok=True)
    latest = load(f"{OUT}/latest.json", {})
    status, stamp = {}, NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
    status["history_migration"] = {sid: migrate_history_once(sid, stamp) for sid in HISTORY_VERSION}
    for sid, name, unit, freq, max_age, fetch in SERIES:
        try:
            value, ref = fetch()
            if not in_range(sid, value):
                raise RuntimeError(f"implausible value {value} for {sid}; check the series code and unit")
            age = (NOW.date() - datetime.fromisoformat(ref).date()).days
            latest[sid] = {"name": name, "value": value, "unit": unit, "ref_date": ref,
                           "retrieved_at": stamp, "source": "Banco Central do Brasil",
                           "license": LIC, "verification_level": "N5", "frequency": freq,
                           "data_status": "stale" if age > max_age else "ok"}
            bf = backfill(sid, stamp)
            if sid == "balanca_comercial":
                # history keeps monthly values; the year-to-date total stays in latest.json only
                monthly = dict(_BALANCA["monthly"])
                if ref in monthly: append_history(sid, ref, monthly[ref], stamp)
            else:
                append_history(sid, ref, value, stamp)
            status[sid] = {"live_fetch": "success", "run_at": stamp, "last_data": ref, "age_days": age,
                           "history_backfill": bf}
        except Exception as e:
            # keep the previous value, but mark it so nobody mistakes it for fresh
            if sid in latest: latest[sid]["data_status"] = "stale"
            status[sid] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:300]}
        print(sid, status[sid]["live_fetch"])
    # State unemployment: its own file, replaced only when all 27 states arrive.
    try:
        states = states_unemployment()
        bad = [uf for uf, s_ in states.items() if not in_range("desemprego", s_["value"])]
        if bad: raise RuntimeError(f"implausible state values: {bad}")
        json.dump({"retrieved_at": stamp, "source": "IBGE, PNAD Contínua (desocupação por UF)",
                   "license": "Dados abertos (IBGE)", "verification_level": "N5",
                   "series": "desemprego", "states": states},
                  open(f"{OUT}/estados.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        status["estados_desemprego"] = {"live_fetch": "success", "run_at": stamp, "states": len(states)}
    except Exception as e:
        status["estados_desemprego"] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:900]}
    print("estados_desemprego", status["estados_desemprego"]["live_fetch"])
    # Monthly earnings per worker by state, from the same job.
    try:
        salarios = salarios_uf()
        json.dump({"retrieved_at": stamp, "source": "IBGE, PNAD Contínua (rendimento médio real habitual de todos os trabalhos)",
                   "license": "Dados abertos (IBGE)", "verification_level": "N5", "measure": "por trabalhador, R$ reais mensais",
                   "national": salarios.get("BR"), "states": {k: v for k, v in salarios.items() if k != "BR"}},
                  open(f"{OUT}/salarios.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        status["salarios_uf"] = {"live_fetch": "success", "run_at": stamp, "states": len(salarios) - (1 if "BR" in salarios else 0)}
    except Exception as e:
        status["salarios_uf"] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:900]}
    print("salarios_uf", status["salarios_uf"]["live_fetch"])
    json.dump(latest, open(f"{OUT}/latest.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    json.dump(status, open(f"{OUT}/status.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    try:
        status["indice_pressao"] = {"derived": "success", "run_at": stamp, "months": build_pressure_index()}
    except Exception as e:
        status["indice_pressao"] = {"derived": "failed", "run_at": stamp, "error": str(e)[:300]}
    print("indice_pressao", status["indice_pressao"]["derived"])
    json.dump(status, open(f"{OUT}/status.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    try:
        rows, errors = focus_table()
        json.dump({"retrieved_at": stamp, "source": "Banco Central do Brasil, Expectativas de Mercado (Focus)",
                   "license": "a confirmar na página de termos do Banco Central", "verification_level": "N5",
                   "rows": rows, "errors": errors},
                  open(f"{OUT}/focus.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        status["focus_tabela"] = {"live_fetch": "success", "run_at": stamp, "rows": len(rows),
                                  "errors": [e[:120] for e in errors][:6]}
    except Exception as e:
        status["focus_tabela"] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:600]}
    print("focus_tabela", status["focus_tabela"]["live_fetch"])
    try:
        cred, cerr = credit_rates(stamp)
        status["credito"] = {"live_fetch": "success", "run_at": stamp, "series": len(cred), "errors": [e[:120] for e in cerr][:6]}
    except Exception as e:
        status["credito"] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:600]}
    print("credito", status["credito"]["live_fetch"])
    try:
        status["indice_credito"] = {"derived": "success", "run_at": stamp, "months": build_credit_index()}
    except Exception as e:
        status["indice_credito"] = {"derived": "failed", "run_at": stamp, "error": str(e)[:300]}
    print("indice_credito", status["indice_credito"]["derived"])
    try:
        arch = archive_indices(stamp)
        status["lab_archive"] = {
            "derived": "success", "run_at": stamp,
            "added": {k: v["added"] for k, v in arch.items() if k != "verify"},
            "conflicts": {k: v["conflicts"][:10] for k, v in arch.items() if k != "verify" and v["conflicts"]},
            "verified": {k: v["checked"] for k, v in arch["verify"].items()},
            "mismatches": {k: v["mismatches"][:10] for k, v in arch["verify"].items() if v["mismatches"]},
        }
    except Exception as e:
        status["lab_archive"] = {"derived": "failed", "run_at": stamp, "error": str(e)[:300]}
    print("lab_archive", status["lab_archive"]["derived"])
    try:
        vstatus = fetch_voos(stamp)
        status["voos_radar"] = {"live_fetch": "success" if vstatus == "ok" else "pending", "run_at": stamp, "status": vstatus}
    except Exception as e:
        status["voos_radar"] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:300]}
    print("voos_radar", status["voos_radar"]["live_fetch"])
    try:
        rstatus = fetch_regularity(stamp)
        status["regularidade"] = {"live_fetch": "success" if rstatus == "ok" else "pending", "run_at": stamp, "status": rstatus}
    except Exception as e:
        status["regularidade"] = {"live_fetch": "failed", "run_at": stamp, "error": str(e)[:300]}
    print("regularidade", status["regularidade"]["live_fetch"])
    try:
        status["quality"] = {"derived": "success", "run_at": stamp, "datasets": quality_report(stamp)}
    except Exception as e:
        status["quality"] = {"derived": "failed", "run_at": stamp, "error": str(e)[:300]}
    json.dump(status, open(f"{OUT}/status.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    if not any(s.get("live_fetch") == "success" for s in status.values()):
        raise SystemExit("ALL sources failed; see data/status.json")  # red X in GitHub Actions

if __name__ == "__main__":
    main()
