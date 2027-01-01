"""
reporte_nuevo.py — Hechizo Bijou P&L mensual
"""

import os, json, re, time, threading, traceback, requests
from datetime import datetime, date, timedelta, timezone
from collections import defaultdict
from google.oauth2 import service_account
from googleapiclient.discovery import build

TZ_AR = timezone(timedelta(hours=-3))
def ahora_ar(): return datetime.now(TZ_AR)

ANO_DESDE = int(os.environ.get("ANO_DESDE", 2022))
def ano_hasta():
    """Año en curso. Se calcula en cada corrida y no se configura: con una variable fija
    (ANO_HASTA=2026) el 1/1/2027 el reporte siguió sin escribir el año nuevo."""
    return ahora_ar().year
SHEET_ID_RESUMEN    = os.environ.get("SHEET_ID_RESUMEN",    "1nUWfj9u0y7M7n2fNG6v55WnIxAedPpBxQZFUXk28nlI")
SHEET_ID_GASTOS     = os.environ.get("SHEET_ID_GASTOS",     "1Eswje16JVngNEPTpq8f2-_2tjO8XAbsBBJnCIaqNkRY")
SHEET_ID_GOOGLE_ADS = os.environ.get("SHEET_ID_GOOGLE_ADS", "1dNJReQ2zxMxRcs0tFTdhdPPAGaXzxqOJIRWDcY9KMPI")

TN_STORE_ID  = os.environ.get("TIENDANUBE_STORE_ID", "")
TN_TOKEN     = os.environ.get("TIENDANUBE_ACCESS_TOKEN", "")
MP_TOKEN     = os.environ.get("MP_ACCESS_TOKEN", "")
MP_USER_ID   = os.environ.get("MP_USER_ID", "")
META_TOKEN   = os.environ.get("META_ACCESS_TOKEN", "")
META_ACCOUNT = os.environ.get("META_AD_ACCOUNT_ID", "")
SA_JSON      = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON", "")
S3_BUCKET    = os.environ.get("AWS_S3_BUCKET_NAME", "")
S3_KEY_ID    = os.environ.get("AWS_ACCESS_KEY_ID", "")
S3_SECRET    = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
S3_ENDPOINT  = os.environ.get("AWS_ENDPOINT_URL", "")
S3_REGION    = os.environ.get("AWS_DEFAULT_REGION", "auto")
DATABASE_URL = os.environ.get("DATABASE_URL", "")

META_MULTIPLICADOR = {
    (2023,1):1.545,(2023,2):1.545,(2023,3):1.545,(2023,4):1.545,
    (2023,5):1.545,(2023,6):1.545,(2023,7):1.545,(2023,8):1.545,
    (2023,9):1.545,(2023,10):1.545,(2023,11):1.545,(2023,12):1.545,
    (2024,1):1.58,(2024,2):1.58,(2024,3):1.43,(2024,4):1.43,
    (2024,5):1.58,(2024,6):1.68,(2024,7):1.68,(2024,8):1.68,
    (2024,9):1.48,(2024,10):1.38,(2024,11):1.30,(2024,12):1.30,
    (2025,1):1.10,(2025,2):1.15,(2025,3):1.15,(2025,4):1.15,
    (2025,5):1.15,(2025,6):1.15,(2025,7):1.30,(2025,8):1.05,
    (2025,9):1.05,(2025,10):1.05,(2025,11):1.05,(2025,12):1.05,
    **{(2026, m): 1.05 for m in range(1, 13)},
}
META_MULTIPLICADOR_DEFAULT = 1.15

GADS_MULTIPLICADOR = {
    (2023,1):1.545,(2023,2):1.545,(2023,3):1.545,(2023,4):1.545,
    (2023,5):1.545,(2023,6):1.545,(2023,7):1.545,(2023,8):1.545,
    (2023,9):1.545,(2023,10):1.545,(2023,11):1.545,(2023,12):1.545,
    (2024,1):1.43,(2024,2):1.43,(2024,3):1.43,(2024,4):1.43,
    (2024,5):1.43,(2024,6):1.43,(2024,7):1.43,(2024,8):1.43,
    (2024,9):1.43,(2024,10):1.43,(2024,11):1.43,(2024,12):1.43,
    (2025,1):1.0,(2025,2):1.0,(2025,3):1.0,(2025,4):1.0,
    (2025,5):1.0,(2025,6):1.0,(2025,7):1.0,(2025,8):1.0,
    (2025,9):1.0,(2025,10):1.0,(2025,11):1.0,(2025,12):1.0,
    **{(2026, m): 1.0 for m in range(1, 13)},
}
GADS_MULTIPLICADOR_DEFAULT = 1.0

def _mult(tabla, k, default):
    """Multiplicador del mes k. Un mes posterior al último cargado usa el último cargado
    (así un año nuevo no cambia de golpe el gasto por caer en el valor por defecto)."""
    k = tuple(k)
    if k in tabla:
        return tabla[k]
    ultimo = max(tabla)
    return tabla[ultimo] if k > ultimo else default

def meta_mult(k): return _mult(META_MULTIPLICADOR, k, META_MULTIPLICADOR_DEFAULT)
def gads_mult(k): return _mult(GADS_MULTIPLICADOR, k, GADS_MULTIPLICADOR_DEFAULT)

PNL_FILAS = [
    ("ventas_min",     "Ventas",                    "Ingresos"),
    ("envio_min",      "Cobro Envio Minorista",      "Ingresos"),
    ("dto_min",        "Descuento Minorista",        "Ingresos"),
    ("ventas_may",     "Ventas Mayoristas",          "Ingresos"),
    ("envio_may",      "Cobro Envio Mayorista",      "Ingresos"),
    ("dto_may",        "Descuento Mayorista",        "Ingresos"),
    ("ventas_manual",  "Ventas Manuales",            "Ingresos"),
    ("compras",        "Compras",                   "Costo de Mercaderia"),
    ("com_mp",         "Comisiones Mercadolibre",   "Gastos por Ventas"),
    ("com_pagonube",   "Comision Getnet/Pagonube",  "Gastos por Ventas"),
    ("com_tn",         "Comision Tiendanube",       "Gastos por Ventas"),
    ("envio_correo",   "Envio Correo Argentino",    "Gastos de Comercializacion"),
    ("envio_andreani", "Envio Andreani",             "Gastos de Comercializacion"),
    ("envio_moto",     "Envio Moto",                "Gastos de Comercializacion"),
    ("envio_otro",     "Envio Otro",                "Gastos de Comercializacion"),
    ("pub_meta",       "Publicidad Meta",           "Publicidad"),
    ("pub_gads",       "Publicidad Google Ads",     "Publicidad"),
    ("pub_agencia",    "Agencia Publicidad",        "Publicidad"),
    ("ret_iibb",       "Retenciones IIBB",          "Impuestos"),
    ("monotributo",    "Monotributo",               "Impuestos"),
    ("sueldos",        "Sueldos",                   "Gastos de Administracion"),
]
CATEGORIAS_EGRESO = [
    "Costo de Mercaderia","Gastos por Ventas","Gastos de Comercializacion",
    "Publicidad","Impuestos","Gastos de Administracion",
]

# ═══════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════

def log(msg):
    print(f"[{ahora_ar().strftime('%H:%M:%S')}] {msg}", flush=True)

_MESES_ES = {
    'ene':1,'feb':2,'mar':3,'abr':4,'may':5,'jun':6,
    'jul':7,'ago':8,'sep':9,'sept':9,'oct':10,'nov':11,'dic':12
}

def mes_key(fecha, ano_ctx=None):
    if isinstance(fecha, (datetime, date)):
        return (fecha.year, fecha.month)
    try:
        serial = float(str(fecha).strip())
        if 30000 < serial < 70000:
            d = date(1899, 12, 30) + timedelta(days=int(serial))
            return (d.year, d.month)
    except (ValueError, TypeError):
        pass
    s = str(fecha).strip()
    m = re.match(r"(\d{4})\s+M(\d{2})", s)
    if m:
        return (int(m.group(1)), int(m.group(2)))
    m = re.match(r"^([a-záéíóú]+)-(\d{2,4})$", s, re.IGNORECASE)
    if m:
        mes_num = _MESES_ES.get(m.group(1).lower()) or _MESES_ES.get(m.group(1).lower()[:3])
        if mes_num:
            raw = m.group(2)
            return (int("20"+raw) if len(raw)==2 else int(raw), mes_num)
    m = re.match(r"^(\d{1,2})-([a-záéíóú]+)(?:-(\d{2,4}))?$", s, re.IGNORECASE)
    if m:
        mes_num = _MESES_ES.get(m.group(2).lower()) or _MESES_ES.get(m.group(2).lower()[:3])
        if mes_num:
            if m.group(3):
                raw = m.group(3)
                return (int("20"+raw) if len(raw)==2 else int(raw), mes_num)
            else:
                if ano_ctx is None:
                    return None
                return (ano_ctx, mes_num)
    for ln in [10, 8]:
        sub = s[:ln]
        for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"):
            try:
                dt = datetime.strptime(sub, fmt)
                return (dt.year, dt.month)
            except ValueError:
                pass
    return None

def acumular(dic, fecha, valor):
    k = mes_key(fecha)
    if k:
        dic[k] += valor

def safe_float(v):
    if v is None or v == "":
        return 0.0
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    is_neg = s.startswith('-')
    s = re.sub(r'[A-Za-z\$\s]', '', s)
    if is_neg and not s.startswith('-'):
        s = '-' + s.lstrip('-')
    if not s or s in ('-', '+', '--'):
        return 0.0
    lc, ld = s.rfind(','), s.rfind('.')
    if lc > 0 and ld > 0:
        s = s.replace(',','') if ld > lc else s.replace('.','').replace(',','.')
    elif lc > 0:
        s = s.replace(',','.') if len(s[lc+1:]) <= 2 else s.replace(',','')
    try:
        return float(s)
    except:
        return 0.0

# Detección de envío por moto / última milla.
# Tiendanube renombró el servicio a "Envíos Nube - Entrega rápida a domicilio"
# (operado por Epick en CABA/GBA), por eso ya no alcanza con buscar "mot".

# Mayoristas: hasta 2025 entraban con cupón MAYORISTA*. Desde 2026 la tienda usa
# una "tabla de precios" de TN (25% off, mín. $200k y 15 u.) que la API no expone:
# el pedido llega sin cupón y con cada línea por debajo de compare_at_price.
# Se detecta por eso; el umbral de fecha evita confundir liquidaciones viejas
# (2022-24 tenían precios tachados en casi todo el catálogo).
MAY_TABLA_DESDE = "2026-01-01"

def es_mayorista(o):
    coupons = o.get("coupon") or []
    if any("mayo" in (c.get("code", "") or "").lower() for c in coupons if isinstance(c, dict)):
        return True
    if (o.get("created_at") or "") < MAY_TABLA_DESDE:
        return False
    prods = o.get("products") or []
    unidades = rebajadas = 0
    for p in prods:
        q = int(safe_float(p.get("quantity", 0)))
        unidades += q
        if safe_float(p.get("compare_at_price")) > safe_float(p.get("price")) + 0.5:
            rebajadas += q
    return unidades >= 15 and safe_float(o.get("subtotal")) >= 200000 and rebajadas >= 0.9 * unidades

def es_moto(medio_env):
    m = (medio_env or "").lower()
    return any(x in m for x in (
        "mot", "mensajer", "mile",
        "entrega rapida", "entrega rápida", "epick", "e-pick",
        # oct-2026: TN lo renombró a "Envio Nube - Entrega a domicilio" (sigue siendo Epick)
        "entrega a domicilio",
    ))

def carrier_de(tracking, medio_env):
    """Transportista de un pedido: una sola regla para el P&L y para la tabla ventas."""
    t = str(tracking or "").strip()
    if t.startswith("36000"): return "andreani"
    if t.startswith("1978"):  return "correo"
    if es_moto(medio_env):    return "moto"
    return "otro"

COSTO_ENVIO_REAL_DESDE = (2024, 8)   # antes el correo sale del histórico de facturas (no duplicar)

def costo_envio(o, k):
    """Lo que le cuesta el envío a Hechizo. TN guarda lo que pagó el cliente (shipping_cost_customer)
    y lo que paga la tienda (shipping_cost_owner): son iguales salvo en los envíos gratis, donde
    el cliente paga 0 y la tienda paga el envío igual (Envío Nube lo factura). Nunca es menor."""
    cust = safe_float(o.get("shipping_cost_customer", 0))
    if tuple(k) < COSTO_ENVIO_REAL_DESDE:
        return cust
    return max(cust, safe_float(o.get("shipping_cost_owner", 0)))

def _col_idx(header_list, *keywords):
    h = [str(x).strip().lower() for x in header_list]
    for kw in keywords:
        for i, c in enumerate(h):
            if kw.lower() in c:
                return i
    return -1

# ═══════════════════════════════════════════════════════════════
# SUPABASE
# ═══════════════════════════════════════════════════════════════

_db_conn = None

def get_db():
    global _db_conn
    if not DATABASE_URL:
        return None
    if _db_conn is not None and not _db_conn.closed:
        return _db_conn
    import psycopg2
    for intento in range(3):
        try:
            _db_conn = psycopg2.connect(
                DATABASE_URL,
                connect_timeout=15,
            )
            _db_conn.autocommit = False
            return _db_conn
        except Exception as e:
            log(f"  [WARN] DB connect intento {intento+1}/3: {e}")
            _db_conn = None
            if intento < 2:
                time.sleep(3)
    return None

def close_db():
    """Cierra la conexión persistente. Llamar al final de main() para que
    Railway pueda detectar inactividad y escalar el servicio a 0."""
    global _db_conn
    if _db_conn is not None:
        try:
            _db_conn.close()
        except Exception:
            pass
        _db_conn = None

def db_exec(sql, params=None):
    conn = get_db()
    if not conn: return
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()
    except Exception as e:
        log(f"  [WARN] DB exec: {e}")
        try: conn.rollback()
        except: pass

def db_exec_many(sql, rows):
    if not rows: return
    conn = get_db()
    if not conn: return
    try:
        import psycopg2.extras
        with conn.cursor() as cur:
            psycopg2.extras.execute_batch(cur, sql, rows, page_size=200)
        conn.commit()
        return True
    except Exception as e:
        log(f"  [WARN] DB exec_many: {e}")
        try: conn.rollback()
        except: pass
        global _db_conn
        _db_conn = None  # fuerza reconexión en el próximo intento
        return False

from edad_dni import anio_nacimiento_orden

def guardar_ventas_db(orders):
    if not DATABASE_URL: return
    log("  DB: guardando ventas...")
    rows = []
    excluidas = []  # canceladas / sin pagar: no deben quedar en ventas aunque antes estuvieran pagas
    for o in orders:
        if o.get("status") == "cancelled" or o.get("payment_status") not in ("paid", "authorized"):
            if o.get("id"): excluidas.append(int(o["id"]))
            continue
        try:
            dt = datetime.fromisoformat(
                o.get("created_at","").replace("Z","+00:00")
            ).astimezone(TZ_AR)
        except: continue
        shipping_cust = safe_float(o.get("shipping_cost_customer", 0))
        carrier = carrier_de(o.get("shipping_tracking_number"), o.get("shipping_option"))
        is_may = es_mayorista(o)
        customer = o.get("customer") or {}
        rows.append((
            o.get("id"), dt.date(), dt.year, dt.month,
            customer.get("name",""), customer.get("email",""),
            safe_float(o.get("subtotal",0)), safe_float(o.get("discount",0)),
            shipping_cust, safe_float(o.get("total",0)),
            "mayorista" if is_may else "minorista", carrier,
            o.get("payment_status",""), o.get("shipping_status",""),
            str(o.get("gateway_name","") or o.get("gateway","")),
            str(o.get("shipping_tracking_number","") or ""),
            dt, anio_nacimiento_orden(o), costo_envio(o, (dt.year, dt.month)),
        ))
    sql = """
        INSERT INTO ventas
            (orden_id, fecha, anio, mes, cliente, email,
             subtotal, descuento, envio_cobrado, total,
             tipo, carrier, estado_pago, estado_envio, medio_pago, tracking, creada, nacimiento_est,
             envio_costo)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (orden_id) DO UPDATE SET
            subtotal=EXCLUDED.subtotal, descuento=EXCLUDED.descuento,
            envio_cobrado=EXCLUDED.envio_cobrado, envio_costo=EXCLUDED.envio_costo, total=EXCLUDED.total,
            tipo=EXCLUDED.tipo, carrier=EXCLUDED.carrier,
            estado_pago=EXCLUDED.estado_pago, estado_envio=EXCLUDED.estado_envio,
            tracking=EXCLUDED.tracking, creada=EXCLUDED.creada,
            nacimiento_est=COALESCE(EXCLUDED.nacimiento_est, ventas.nacimiento_est)
    """
    ok = db_exec_many(sql, rows)
    if ok: log(f"  DB: {len(rows)} ventas guardadas")
    if excluidas:
        # Una orden cobrada y después cancelada/devuelta quedaba en ventas (el upsert
        # la salteaba), inflando /historico y la web respecto del P&L.
        db_exec("DELETE FROM ventas_detalle WHERE orden_id = ANY(%s)", (excluidas,))
        db_exec("DELETE FROM ventas WHERE orden_id = ANY(%s)", (excluidas,))

def filas_detalle(orders):
    """Filas de ventas_detalle de las órdenes pagas. Si una orden trae dos líneas de la
    misma variante se suman (la tabla tiene una fila por orden + variante)."""
    filas, ids = {}, []
    for o in orders:
        if o.get("status") == "cancelled": continue
        if o.get("payment_status") not in ("paid", "authorized"): continue
        orden_id = o.get("id")
        if not orden_id: continue
        try:
            dt = datetime.fromisoformat(
                o.get("created_at", "").replace("Z", "+00:00")
            ).astimezone(TZ_AR)
        except: continue
        ids.append(int(orden_id))
        for p in (o.get("products") or []):
            variante_id = p.get("variant_id") or p.get("id")
            if not variante_id: continue
            variant_values  = p.get("variant_values") or []
            variante_nombre = " / ".join(
                str(v.get("es") or v.get("en") or v.get("pt") or (list(v.values())[0] if v else ""))
                for v in variant_values if isinstance(v, dict)
            )
            cantidad = int(p.get("quantity") or 0)
            clave = (orden_id, variante_id)
            if clave in filas:
                filas[clave][9] += cantidad
                continue
            filas[clave] = [orden_id, dt.date(), dt.year, dt.month, p.get("product_id"), variante_id,
                            p.get("name", "") or "", variante_nombre, p.get("sku", "") or "",
                            cantidad, float(p.get("price") or 0)]
    return [tuple(f) for f in filas.values()], ids

def guardar_ventas_detalle_db(orders):
    """Reemplaza en ventas_detalle el detalle de cada orden (borra y vuelve a insertar en una
    sola transacción): si el pedido se editó, quedan las cantidades e ítems actuales."""
    if not DATABASE_URL: return
    log("  DB: guardando ventas_detalle...")
    rows, ids = filas_detalle(orders)
    if not ids: return
    conn = get_db()
    if not conn: return
    try:
        import psycopg2.extras
        with conn.cursor() as cur:
            cur.execute("DELETE FROM ventas_detalle WHERE orden_id = ANY(%s)", (ids,))
            psycopg2.extras.execute_batch(cur, """
                INSERT INTO ventas_detalle
                    (orden_id, fecha, anio, mes, producto_id, variante_id,
                     producto_nombre, variante_nombre, sku, cantidad, precio_unitario)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, rows, page_size=200)
        conn.commit()
        log(f"  DB: {len(rows)} items ventas_detalle guardados")
    except Exception as e:
        log(f"  [WARN] ventas_detalle: {e}")
        try: conn.rollback()
        except: pass
        global _db_conn
        _db_conn = None

def sync_ventas_recientes(dias=3):
    """Sincronización liviana: trae de Tiendanube solo las órdenes creadas/modificadas
    en los últimos `dias` días (altas y cambios de estado de pago) y las upsertea en
    Supabase. No toca el caché S3 ni corre el resto del pipeline (MP/Meta/Google Ads).

    Existe para que endpoints de lectura rápida (como /historico) puedan mantener
    'ventas' al día sin depender de que alguien dispare el reporte completo — así el
    total de "ayer" no queda pisado por la última corrida completa.
    """
    if not TN_STORE_ID or not TN_TOKEN or not DATABASE_URL:
        return 0
    headers = {
        "Authentication": f"bearer {TN_TOKEN}",
        "User-Agent": "HechizoBijou-Reporte/1.0 (hechizobijou@gmail.com)"
    }
    base  = f"https://api.tiendanube.com/v1/{TN_STORE_ID}"
    desde = (ahora_ar() - timedelta(days=dias)).strftime("%Y-%m-%dT00:00:00-03:00")
    orders, page = [], 1
    while True:
        try:
            r = requests.get(f"{base}/orders", headers=headers,
                              params={"page": page, "per_page": 200, "updated_at_min": desde},
                              timeout=20)
            r.raise_for_status()
            batch = r.json()
        except Exception as e:
            log(f"  [WARN] sync_ventas_recientes pág {page}: {e}")
            break
        if not batch: break
        orders.extend(batch)
        if len(batch) < 200: break
        page += 1
    if orders:
        guardar_ventas_db(orders)
        guardar_ventas_detalle_db(orders)
        log(f"  sync_ventas_recientes: {len(orders)} órdenes sincronizadas")
    close_db()
    return len(orders)

def guardar_mp_db(lines, header, sep, i_date, i_fee, i_fin_fee, i_mkp_fee, i_taxes, i_net, i_type, i_disagg=-1):
    if not DATABASE_URL: return
    log("  DB: guardando MP settlement...")
    rows = []
    for line in lines[1:]:
        if not line.strip(): continue
        cols = line.split(sep)
        if len(cols) < 3: continue
        fecha_str = cols[i_date].strip().strip('"') if i_date < len(cols) else ""
        k = mes_key(fecha_str)
        if not k: continue
        try: fecha = datetime.strptime(fecha_str[:10], "%Y-%m-%d").date()
        except: continue
        source_id = cols[1].strip().strip('"') if len(cols) > 1 else ""
        tx_type   = cols[i_type].strip().strip('"') if i_type >= 0 and len(cols) > i_type else ""
        tx_amount = safe_float(cols[7]) if len(cols) > 7 else 0
        fee      = safe_float(cols[i_fee])     if i_fee     >= 0 and len(cols) > i_fee     else 0
        fin_fee  = safe_float(cols[i_fin_fee]) if i_fin_fee >= 0 and len(cols) > i_fin_fee else 0
        mkp_fee  = safe_float(cols[i_mkp_fee]) if i_mkp_fee >= 0 and len(cols) > i_mkp_fee else 0
        taxes    = safe_float(cols[i_taxes])   if i_taxes   >= 0 and len(cols) > i_taxes   else 0
        net      = safe_float(cols[i_net])     if i_net     >= 0 and len(cols) > i_net     else 0
        payment  = cols[5].strip().strip('"') if len(cols) > 5 else ""
        disagg   = cols[i_disagg].strip().strip('"') if i_disagg >= 0 and len(cols) > i_disagg else ""
        iibb_jurisdiccion = _mp_iibb_jurisdiccion(disagg) if taxes else None
        rows.append((source_id, fecha, k[0], k[1], tx_type, tx_amount, fee, fin_fee, mkp_fee, taxes, net, payment, iibb_jurisdiccion))
    sql = """
        INSERT INTO mp_settlement
            (source_id, fecha, anio, mes, transaction_type,
             transaction_amount, fee_amount, financing_fee_amount, mkp_fee_amount,
             taxes_amount, settlement_net_amount, payment_method, iibb_jurisdiccion)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (source_id, transaction_type) DO UPDATE SET
            fee_amount=EXCLUDED.fee_amount,
            financing_fee_amount=EXCLUDED.financing_fee_amount,
            mkp_fee_amount=EXCLUDED.mkp_fee_amount,
            taxes_amount=EXCLUDED.taxes_amount,
            settlement_net_amount=EXCLUDED.settlement_net_amount,
            iibb_jurisdiccion=EXCLUDED.iibb_jurisdiccion
    """
    ok = db_exec_many(sql, rows)
    if ok: log(f"  DB: {len(rows)} filas MP guardadas")

def guardar_pagonube_db(datos):
    if not DATABASE_URL or not datos: return
    log("  DB: guardando PagoNube...")
    rows = []
    for row in datos:
        desc = str(row.get("Descripción", row.get("Descripcion","venta"))).lower()
        if any(x in desc for x in ["devolucion","devolución","refund","chargeback"]): continue
        fecha_str = (row.get("Fecha de creación") or row.get("Fecha de creacion",""))
        k = mes_key(fecha_str)
        if not k: continue
        try: fecha = datetime.strptime(str(fecha_str)[:10], "%d-%m-%Y").date()
        except:
            try: fecha = datetime.strptime(str(fecha_str)[:10], "%Y-%m-%d").date()
            except: continue
        tasa    = safe_float(row.get("Tasa Pago Nube", 0))
        cuota_s = safe_float(row.get("Costo de Cuota Simple", 0))
        cuota_p = safe_float(row.get("Costo de cuotas Pago Nube", 0))
        iibb    = safe_float(row.get("Impuestos - IIBB", 0))
        com     = tasa + cuota_s + cuota_p
        rows.append((
            str(row.get("Número de venta", row.get("Numero de venta",""))),
            fecha, k[0], k[1],
            str(row.get("Cliente","")), str(row.get("Medio de pago","")),
            safe_float(row.get("Monto de la venta",0)),
            tasa, cuota_s, cuota_p, iibb, com,
        ))
    sql = """
        INSERT INTO pagonube
            (numero_venta, fecha, anio, mes, cliente, medio_pago,
             monto_venta, tasa, cuota_simple, cuotas_pagonube, iibb, comision_total)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (numero_venta) DO UPDATE SET
            tasa=EXCLUDED.tasa, cuota_simple=EXCLUDED.cuota_simple,
            cuotas_pagonube=EXCLUDED.cuotas_pagonube, iibb=EXCLUDED.iibb,
            comision_total=EXCLUDED.comision_total
    """
    ok = db_exec_many(sql, rows)
    if ok: log(f"  DB: {len(rows)} movimientos PagoNube guardados")

def guardar_meta_db(datos_dict):
    if not DATABASE_URL or not datos_dict: return
    log("  DB: guardando Meta Ads...")
    rows = []
    for fecha_str, reg in datos_dict.items():
        try: fecha = datetime.strptime(fecha_str, "%Y-%m-%d").date()
        except: continue
        rows.append((
            fecha, fecha.year, fecha.month,
            safe_float(reg.get("spend",0)),
            int(reg.get("impressions",0) or 0),
            int(reg.get("clicks",0) or 0),
        ))
    sql = """
        INSERT INTO meta_ads (fecha, anio, mes, gasto, impresiones, clicks)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (fecha) DO UPDATE SET
            gasto=EXCLUDED.gasto, impresiones=EXCLUDED.impresiones, clicks=EXCLUDED.clicks
    """
    ok = db_exec_many(sql, rows)
    if ok: log(f"  DB: {len(rows)} dias Meta guardados")

def guardar_gastos_manuales_db(manuales):
    if not DATABASE_URL: return
    log("  DB: guardando gastos manuales...")
    rows = []
    mapeo = {
        "compras":       "compras",
        "sueldos":       "sueldos",
        "pub_agencia":   "agencia_publicidad",
        "ventas_manual": "ventas_manuales",
    }
    for campo, tipo in mapeo.items():
        for (anio, mes), monto in manuales.get(campo, {}).items():
            try: fecha = date(anio, mes, 1)
            except: continue
            rows.append((fecha, anio, mes, tipo, "", abs(monto)))

    # FIX: verdadero upsert con constraint única (tipo, anio, mes)
    # Requiere: ALTER TABLE gastos_manuales ADD CONSTRAINT gastos_manuales_tipo_anio_mes_key UNIQUE (tipo, anio, mes)
    sql = """
        INSERT INTO gastos_manuales (fecha, anio, mes, tipo, detalle, monto)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (tipo, anio, mes) DO UPDATE SET
            monto=EXCLUDED.monto,
            fecha=EXCLUDED.fecha
    """
    ok = db_exec_many(sql, rows)
    if ok: log(f"  DB: {len(rows)} gastos manuales guardados")

def guardar_pnl_db(periodos, tabla):
    if not DATABASE_URL: return
    log("  DB: guardando P&L mensual...")
    rows = []
    for p in periodos:
        def cat(c):
            return round(sum(tabla.get(r,{}).get(p,0) for r,_,cat in PNL_FILAS if cat==c), 2)
        ingresos = cat("Ingresos")
        egresos  = sum(cat(c) for c in CATEGORIAS_EGRESO)
        rows.append((
            p[0], p[1], ingresos,
            cat("Costo de Mercaderia"), cat("Gastos por Ventas"),
            cat("Gastos de Comercializacion"), cat("Gastos de Administracion"),
            cat("Publicidad"), cat("Impuestos"),
            round(ingresos + egresos, 2), ahora_ar(),
        ))
    sql = """
        INSERT INTO pnl_mensual
            (anio, mes, ingresos, costo_mercaderia, gastos_ventas,
             gastos_comercializacion, gastos_admin, publicidad,
             impuestos, resultado, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (anio, mes) DO UPDATE SET
            ingresos=EXCLUDED.ingresos, costo_mercaderia=EXCLUDED.costo_mercaderia,
            gastos_ventas=EXCLUDED.gastos_ventas,
            gastos_comercializacion=EXCLUDED.gastos_comercializacion,
            gastos_admin=EXCLUDED.gastos_admin, publicidad=EXCLUDED.publicidad,
            impuestos=EXCLUDED.impuestos, resultado=EXCLUDED.resultado,
            updated_at=EXCLUDED.updated_at
    """
    ok = db_exec_many(sql, rows)
    if ok: log(f"  DB: P&L {len(rows)} meses guardados")

def guardar_detalle_pnl_db(periodos, tabla):
    """Guarda el detalle de cada rubro del P&L en detalle_pnl."""
    if not DATABASE_URL: return
    log("  DB: guardando detalle P&L...")
    rows = []
    ts = ahora_ar()
    for rid, descripcion, categoria in PNL_FILAS:
        for p in periodos:
            monto = tabla.get(rid, {}).get(p, 0.0)
            if monto != 0:  # solo guardar rubros con valor
                rows.append((p[0], p[1], rid, descripcion, categoria, round(monto, 2), ts))
    sql = """
        INSERT INTO detalle_pnl
            (anio, mes, rubro, descripcion, categoria, monto, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (rubro, anio, mes) DO UPDATE SET
            monto=EXCLUDED.monto,
            descripcion=EXCLUDED.descripcion,
            categoria=EXCLUDED.categoria,
            updated_at=EXCLUDED.updated_at
    """
    ok = db_exec_many(sql, rows)
    if ok:
        log(f"  DB: detalle P&L {len(rows)} filas guardadas")
        # Un rubro que ahora da 0 no se reescribe arriba: borrar su fila vieja
        # de los períodos recalculados para que detalle_pnl cierre con pnl_mensual.
        claves = [p[0] * 100 + p[1] for p in periodos]
        if claves:
            db_exec("""
                DELETE FROM detalle_pnl
                WHERE updated_at < %s AND (anio * 100 + mes) BETWEEN %s AND %s
            """, (ts, min(claves), max(claves)))

# ═══════════════════════════════════════════════════════════════
# S3 CACHE
# ═══════════════════════════════════════════════════════════════

_s3 = None

def get_s3():
    global _s3
    if _s3 is None:
        if not S3_BUCKET: return None
        try:
            import boto3
            from botocore.config import Config
            _s3 = boto3.client(
                "s3", endpoint_url=S3_ENDPOINT,
                aws_access_key_id=S3_KEY_ID, aws_secret_access_key=S3_SECRET,
                region_name=S3_REGION, config=Config(signature_version="s3v4")
            )
        except Exception as e:
            log(f"  [WARN] S3 init: {e}")
    return _s3

def s3_leer(key):
    s3 = get_s3()
    if not s3: return None
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception as e:
        if "NoSuchKey" in str(e) or "404" in str(e): return None
        log(f"  [WARN] S3 leer {key}: {e}")
        return None

def s3_guardar(key, data):
    s3 = get_s3()
    if not s3: return False
    try:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json")
        return True
    except Exception as e:
        log(f"  [WARN] S3 guardar {key}: {e}")
        return False

def s3_borrar(key):
    s3 = get_s3()
    if not s3: return False
    try:
        s3.delete_object(Bucket=S3_BUCKET, Key=key)
        return True
    except Exception as e:
        log(f"  [WARN] S3 borrar {key}: {e}")
        return False

# ═══════════════════════════════════════════════════════════════
# GOOGLE SHEETS
# ═══════════════════════════════════════════════════════════════

# El cliente de Google (httplib2) no se puede compartir entre hilos: con el servidor
# atendiendo varios pedidos a la vez, dos lecturas simultáneas del Sheet se pisaban y
# fallaban. Cada hilo tiene el suyo.
_svc_local = threading.local()

def get_svc():
    svc = getattr(_svc_local, "svc", None)
    if svc is None:
        creds = service_account.Credentials.from_service_account_info(
            json.loads(SA_JSON),
            scopes=["https://www.googleapis.com/auth/spreadsheets"]
        )
        svc = _svc_local.svc = build("sheets", "v4", credentials=creds, cache_discovery=False)
    return svc

def leer_hoja(sheet_id, hoja, rango="A:Z", unformatted=False):
    try:
        kwargs = dict(spreadsheetId=sheet_id, range=f"'{hoja}'!{rango}")
        if unformatted: kwargs["valueRenderOption"] = "UNFORMATTED_VALUE"
        res = get_svc().spreadsheets().values().get(**kwargs).execute()
        return res.get("values", [])
    except Exception as e:
        log(f"  [WARN] leer_hoja '{hoja}': {e}")
        return []

def escribir_hoja(sheet_id, rango, valores):
    get_svc().spreadsheets().values().clear(
        spreadsheetId=sheet_id, range=rango).execute()
    get_svc().spreadsheets().values().update(
        spreadsheetId=sheet_id, range=rango,
        valueInputOption="RAW", body={"values": valores}).execute()

# ═══════════════════════════════════════════════════════════════
# FUENTE 1: TIENDANUBE
# ═══════════════════════════════════════════════════════════════

# Órdenes que bajó de TN la última fetch_tiendanube() (ventana de 30 días o histórico).
# Solo esas pueden haber cambiado: el resto del caché ya está igual en Supabase.
TN_IDS_REFRESCADOS = set()
# True → reescribir en Supabase todas las órdenes del caché (POST /ejecutar?completo=1),
# por ejemplo después de corregir períodos viejos con tn_bajar_periodo.py.
DB_COMPLETO = False
# True → grabar aunque validar_fuentes() encuentre un rubro que quedó vacío (POST /ejecutar?forzar=1).
FORZAR = False

def fetch_tiendanube():
    log("Tiendanube: cargando cache S3...")
    if not TN_STORE_ID or not TN_TOKEN:
        log("  [SKIP] sin credenciales TN")
        return {}, []

    cache = s3_leer("tn_ordenes.json") or {}
    log(f"  TN cache: {len(cache)} ordenes")

    headers = {
        "Authentication": f"bearer {TN_TOKEN}",
        "User-Agent": "HechizoBijou-Reporte/1.0 (hechizobijou@gmail.com)"
    }
    base = f"https://api.tiendanube.com/v1/{TN_STORE_ID}"
    # Si ya hay caché histórico, solo bajar últimos 30 días
    # Si no hay caché, bajar todo desde ANO_DESDE en ventanas de 90 días
    from datetime import date as _date
    hoy_date = ahora_ar().date()
    if len(cache) > 0:
        # Modo actualizar: solo últimos 30 días
        cursor_inicio = hoy_date - timedelta(days=30)
        log(f"  TN modo actualizar: últimos 30 días desde {cursor_inicio}")
    else:
        # Modo histórico: desde ANO_DESDE
        cursor_inicio = _date(ANO_DESDE, 1, 1)
        log(f"  TN modo histórico: desde {cursor_inicio}")
    cursor     = cursor_inicio
    actualizadas = 0
    TN_IDS_REFRESCADOS.clear()
    while cursor <= hoy_date:
        hasta   = min(cursor + timedelta(days=89), hoy_date)
        p_desde = cursor.strftime("%Y-%m-%dT00:00:00-03:00")
        p_hasta = hasta.strftime("%Y-%m-%dT23:59:59-03:00")
        page    = 1
        while True:
            try:
                r = requests.get(f"{base}/orders", headers=headers,
                                 params={"page": page, "per_page": 200,
                                         "created_at_min": p_desde,
                                         "created_at_max": p_hasta},
                                 timeout=30)
                r.raise_for_status()
                batch = r.json()
            except Exception as e:
                log(f"  [ERROR] TN {cursor} pag {page}: {e}"); break
            if not batch: break
            for o in batch:
                cache[str(o["id"])] = o
                TN_IDS_REFRESCADOS.add(str(o["id"]))
                actualizadas += 1
            if len(batch) < 200: break
            page += 1; time.sleep(0.5)
        cursor = hasta + timedelta(days=1)
        time.sleep(1)

    # La ventana va por fecha de creación: una orden vieja cancelada o devuelta después
    # nunca se volvía a bajar. Además se traen las modificadas en los últimos 7 días.
    if len(cache) > 0:
        desde_mod = (hoy_date - timedelta(days=7)).strftime("%Y-%m-%dT00:00:00-03:00")
        viejas, page = 0, 1
        while True:
            try:
                r = requests.get(f"{base}/orders", headers=headers,
                                 params={"page": page, "per_page": 200, "updated_at_min": desde_mod},
                                 timeout=30)
                if r.status_code == 404 and page > 1: break   # TN da 404 al pasarse de la última página
                r.raise_for_status()
                batch = r.json()
            except Exception as e:
                log(f"  [ERROR] TN modificadas pag {page}: {e}"); break
            if not batch: break
            for o in batch:
                if str(o["id"]) not in TN_IDS_REFRESCADOS:
                    viejas += 1
                    actualizadas += 1
                cache[str(o["id"])] = o
                TN_IDS_REFRESCADOS.add(str(o["id"]))
            if len(batch) < 200: break
            page += 1; time.sleep(0.5)
        log(f"  TN: {viejas} ordenes anteriores a la ventana modificadas en los últimos 7 días")

    log(f"  TN: {actualizadas} ordenes actualizadas en total")
    if actualizadas > 0:
        if s3_guardar("tn_ordenes.json", cache):
            log(f"  TN cache guardado S3 ({len(cache)} ordenes)")

    orders = list(cache.values())
    log(f"  TN procesando {len(orders)} ordenes totales")

    acum = {k: defaultdict(float) for k in [
        "ventas_min","envio_min","dto_min",
        "ventas_may","envio_may","dto_may",
        "envio_andreani","envio_moto","envio_correo_tn","envio_otro"]}

    for o in orders:
        if o.get("status") == "cancelled": continue
        if o.get("payment_status") not in ("paid", "authorized"): continue
        try:
            dt = datetime.fromisoformat(
                o.get("created_at","").replace("Z","+00:00")).astimezone(TZ_AR)
        except: continue
        k = (dt.year, dt.month)

        subtotal      = safe_float(o.get("subtotal", 0))
        shipping_cust = safe_float(o.get("shipping_cost_customer", 0))
        discount      = safe_float(o.get("discount", 0))
        tracking      = str(o.get("shipping_tracking_number","") or "").lower()
        medio_env     = str(o.get("shipping_option","") or "").lower()

        is_may = es_mayorista(o)

        prefix = "may" if is_may else "min"
        acum[f"ventas_{prefix}"][k] += subtotal
        acum[f"envio_{prefix}"][k]  += shipping_cust
        acum[f"dto_{prefix}"][k]    -= discount

        costo = costo_envio(o, k)   # incluye los envíos gratis (el cliente pagó 0)
        if costo:
            carrier = carrier_de(tracking, medio_env)
            if carrier == "andreani":
                acum["envio_andreani"][k]  -= costo
            elif carrier == "correo":
                acum["envio_correo_tn"][k] -= costo
            elif carrier == "moto":
                acum["envio_moto"][k]      -= costo
            elif tracking.strip():
                # solo contar como "otro" si tiene tracking (evita envios nube sin despachar)
                acum["envio_otro"][k]      -= costo


    return {k: dict(v) for k, v in acum.items()}, orders

# ═══════════════════════════════════════════════════════════════
# FUENTE 2: MERCADOPAGO
def _mp_str_to_tuple_keys(d):
    result = {}
    for k, v in d.items():
        try:
            a, m = k.split(",")
            result[(int(a), int(m))] = v
        except:
            pass
    return result

def _mp_dict_to_str_keys(d):
    return {f"{k[0]},{k[1]}": v for k, v in d.items()}

def _mp_indices(idx_map):
    return {
        "i_date":    idx_map.get("SETTLEMENT_DATE") or idx_map.get("TRANSACTION_DATE") or 0,
        "i_fee":     idx_map.get("FEE_AMOUNT", -1),
        "i_fin_fee": idx_map.get("FINANCING_FEE_AMOUNT", -1),
        "i_mkp_fee": idx_map.get("MKP_FEE_AMOUNT", -1),
        "i_taxes":   idx_map.get("TAXES_AMOUNT", -1),
        "i_net":     idx_map.get("SETTLEMENT_NET_AMOUNT", -1),
        "i_type":    idx_map.get("TRANSACTION_TYPE", -1),
        "i_disagg":  idx_map.get("TAXES_DISAGGREGATED", -1),
    }

def _mp_iibb_jurisdiccion(disagg_str):
    if not disagg_str:
        return None
    try:
        arr = json.loads(disagg_str)
        if isinstance(arr, list) and arr:
            return arr[0].get("financial_entity")
    except Exception:
        m = re.search(r'"financial_entity"\s*:\s*"([^"]+)"', disagg_str)
        if m: return m.group(1)
    return None

def _calcular_est_real(resultado, tabla, periodos):
    return {
        p: round(
            resultado[p]
            - tabla.get("compras", {}).get(p, 0.0)
            - (tabla.get("ventas_min", {}).get(p, 0.0) + tabla.get("ventas_may", {}).get(p, 0.0)) / 2.8,
            2
        )
        for p in periodos
    }

# ═══════════════════════════════════════════════════════════════

MP_INTENTOS = 10   # x 30 s

def fetch_mercadopago():
    log("MercadoPago: descargando settlement...")
    if not MP_TOKEN or not MP_USER_ID:
        log("  [SKIP] sin credenciales MP")
        return {}

    headers = {"Authorization": f"Bearer {MP_TOKEN}"}
    base    = "https://api.mercadopago.com"

    force_refresh  = os.environ.get("MP_FORCE_REFRESH", "").lower() == "true"
    cache_48hs_on  = os.environ.get("MP_CACHE_48HS", "true").lower() != "false"

    if force_refresh:
        s3_borrar("mp_settlement_parcial.json")
        s3_borrar("mp_settlement_lines.json")
        s3_borrar("mp_settlement_cache.json")
        log("  MP cachés limpiados manualmente (FORCE_REFRESH)")
    elif cache_48hs_on:
        # ── Chequeo de 48hs: si ya se bajó hace poco, saltear ─────
        cache_rapido = s3_leer("mp_settlement_cache.json")
        if cache_rapido and cache_rapido.get("timestamp"):
            try:
                ts = datetime.fromisoformat(cache_rapido["timestamp"])
                edad_hs = (ahora_ar() - ts).total_seconds() / 3600
                if edad_hs < 48:
                    log(f"  MP cache válido ({edad_hs:.1f}hs) — saltando descarga")
                    return {
                        "com_mp":   _mp_str_to_tuple_keys(cache_rapido.get("com_mp",   {})),
                        "ret_iibb": _mp_str_to_tuple_keys(cache_rapido.get("ret_iibb", {})),
                    }
                else:
                    log(f"  MP cache expirado ({edad_hs:.1f}hs) — descargando")
            except Exception as e:
                log(f"  MP cache timestamp inválido: {e} — descargando")

    def _mp_descargar_bloque(desde_str, hasta_str, headers, base):
        """
        1. Busca en la lista de MP si ya existe un reporte processed para este rango.
        2. Si existe -> descarga directo.
        3. Si no -> crea uno nuevo y espera hasta MP_INTENTOS (5 min). Si no llega, queda
           generado en MP y la corrida siguiente lo baja directo (paso 1).
        """

        try:
            lista = requests.get(
                f"{base}/v1/account/settlement_report/list",
                headers=headers, timeout=30
            ).json()

            existente = next((
                rep for rep in lista
                if rep.get("status") == "processed"
                and rep.get("file_name")
                and rep.get("begin_date", "").startswith(desde_str)
            ), None)

            if existente:
                log(f"  MP bloque {desde_str}: reporte existente encontrado (ID {existente.get('id')}) -> descargando directo")
                content = requests.get(
                    f"{base}/v1/account/settlement_report/{existente['file_name']}",
                    headers=headers, timeout=60
                ).text
                log(f"  MP bloque {desde_str}: {len(content.splitlines())} líneas (reusado)")
                return content
        except Exception as e:
            log(f"  [WARN] MP check existente {desde_str}: {e}")

        report_id = None
        try:
            r = requests.post(
                f"{base}/v1/account/settlement_report",
                headers=headers,
                json={"begin_date": f"{desde_str}T00:00:00Z",
                      "end_date":   f"{hasta_str}T23:59:59Z"},
                timeout=30
            )
            if r.status_code not in (200, 202):
                log(f"  [WARN] MP create {desde_str}: {r.status_code} {r.text[:200]}")
                return None
            report_id = r.json().get("id")
            log(f"  MP bloque {desde_str} → {hasta_str}: ID {report_id}")
        except Exception as e:
            log(f"  [ERROR] MP create {desde_str}: {e}")
            return None

        for intento in range(1, MP_INTENTOS + 1):
            time.sleep(30)
            try:
                lista = requests.get(
                    f"{base}/v1/account/settlement_report/list",
                    headers=headers, timeout=30
                ).json()
                nuestro = next((r for r in lista if r.get("id") == report_id), None)
                if nuestro:
                    status    = nuestro.get("status", "")
                    file_name = nuestro.get("file_name", "")
                    log(f"  MP intento {intento}/{MP_INTENTOS}: {status}")
                    if file_name and status == "processed":
                        content = requests.get(
                            f"{base}/v1/account/settlement_report/{file_name}",
                            headers=headers, timeout=60
                        ).text
                        log(f"  MP bloque {desde_str}: {len(content.splitlines())} líneas")
                        return content
                    elif status == "error":
                        log(f"  [ERROR] MP reporte {desde_str} falló en generación")
                        return None
                else:
                    log(f"  MP intento {intento}/{MP_INTENTOS}: esperando ID {report_id}...")
            except Exception as e:
                log(f"  [WARN] MP polling {desde_str}: {e}")

        log(f"  [WARN] MP bloque {desde_str} timeout tras {MP_INTENTOS} intentos - quedó en lista para próxima corrida")
        return None

    from datetime import date as _date
    cache_completo = s3_leer("mp_settlement_lines.json") or {}
    cache_parcial  = s3_leer("mp_settlement_parcial.json") or {}

    cursor_mp  = _date(ANO_DESDE, 1, 1)
    hoy_mp     = ahora_ar().date()
    bloques_mp = []
    while cursor_mp <= hoy_mp:
        hasta_mp = min(cursor_mp + timedelta(days=89), hoy_mp)
        bloques_mp.append((cursor_mp.strftime("%Y-%m-%d"), hasta_mp.strftime("%Y-%m-%d")))
        cursor_mp = hasta_mp + timedelta(days=1)

    if cache_completo.get("lines") and not cache_parcial.get("bloques_ok"):
        log("  MP modo actualizar: últimos 30 días")
        desde_30 = (hoy_mp - timedelta(days=30)).strftime("%Y-%m-%d")
        hasta_30 = hoy_mp.strftime("%Y-%m-%d")
        content_nuevo = _mp_descargar_bloque(desde_30, hasta_30, headers, base)
        lines_historico = cache_completo["lines"]

        if content_nuevo:
            lines_nuevas = content_nuevo.splitlines()
            if lines_nuevas:
                # Agregar primero, deduplicar después por SOURCE_ID + TRANSACTION_TYPE
                # Así un SETTLEMENT y su REFUND del mismo source_id coexisten
                # Las líneas nuevas van al final → en la deduplicación ganan las nuevas
                sep_det = ";" if lines_historico[0].count(";") >= lines_historico[0].count(",") else ","
                todas_combinadas = lines_historico + lines_nuevas[1:]  # skip header duplicado

                # Detectar columna de transaction_type en el header
                try:
                    hdr = [c.strip().strip('"').upper() for c in todas_combinadas[0].split(sep_det)]
                    i_src  = next((i for i, c in enumerate(hdr) if c == "SOURCE_ID"), 1)
                    i_type = next((i for i, c in enumerate(hdr) if c == "TRANSACTION_TYPE"), -1)
                except:
                    i_src  = 1
                    i_type = -1

                # Deduplicar: recorrer de atrás para adelante, quedarse con la primera
                # aparición de cada SOURCE_ID + TRANSACTION_TYPE
                visto = set()
                lines_dedup = []
                for line in reversed(todas_combinadas[1:]):  # skip header
                    if not line.strip():
                        continue
                    cols = line.split(sep_det)
                    source_id  = cols[i_src].strip().strip('"')  if len(cols) > i_src  else ""
                    tx_type    = cols[i_type].strip().strip('"') if i_type >= 0 and len(cols) > i_type else ""
                    clave_unica = f"{source_id}|{tx_type}"
                    if source_id and clave_unica in visto:
                        continue  # duplicado real, ignorar
                    if source_id:
                        visto.add(clave_unica)
                    lines_dedup.append(line)

                # Revertir para mantener orden cronológico
                lines_dedup.reverse()
                todas_las_lines = [todas_combinadas[0]] + lines_dedup  # header + deduplicadas
                duplicados = len(todas_combinadas) - 1 - len(lines_dedup)
                log(f"  MP actualizar: {len(lines_nuevas)-1} líneas nuevas agregadas, {duplicados} duplicados eliminados")
                log(f"  MP actualizar: total {len(todas_las_lines)} líneas en caché")
            else:
                todas_las_lines = lines_historico
        else:
            todas_las_lines = lines_historico

        s3_guardar("mp_settlement_lines.json", {"lines": todas_las_lines})
    else:
        log(f"  MP: {len(bloques_mp)} bloques a descargar desde {ANO_DESDE}")
        bloques_ok      = set(cache_parcial.get("bloques_ok", []))
        todas_las_lines = cache_parcial.get("lines", [])
        header_ref      = todas_las_lines[0] if todas_las_lines else None
        if bloques_ok:
            log(f"  MP caché parcial: {len(bloques_ok)} bloques ya descargados")

        bloques_fallidos = []

        for i, (desde, hasta) in enumerate(bloques_mp, 1):
            clave = f"{desde}_{hasta}"
            if clave in bloques_ok:
                log(f"  MP bloque {i}/{len(bloques_mp)}: {desde} ya en caché — skip")
                continue
            log(f"  MP bloque {i}/{len(bloques_mp)}: {desde} → {hasta}")
            content = _mp_descargar_bloque(desde, hasta, headers, base)
            if not content:
                bloques_fallidos.append((desde, hasta))
                continue
            lines_bloque = content.splitlines()
            if not lines_bloque:
                bloques_fallidos.append((desde, hasta))
                continue
            if header_ref is None:
                header_ref = lines_bloque[0]
                todas_las_lines.extend(lines_bloque)
            else:
                todas_las_lines.extend(lines_bloque[1:])
            bloques_ok.add(clave)
            s3_guardar("mp_settlement_parcial.json", {
                "bloques_ok": list(bloques_ok),
                "lines": todas_las_lines
            })

        if bloques_fallidos:
            log(f"  MP: {len(bloques_fallidos)} bloques fallidos → reintentando")
            for desde, hasta in bloques_fallidos:
                clave = f"{desde}_{hasta}"
                log(f"  MP reintento: {desde} → {hasta}")
                content = _mp_descargar_bloque(desde, hasta, headers, base)
                if not content:
                    log(f"  [WARN] MP bloque {desde} falló en reintento — se omite")
                    continue
                lines_bloque = content.splitlines()
                if not lines_bloque:
                    continue
                if header_ref is None:
                    header_ref = lines_bloque[0]
                    todas_las_lines.extend(lines_bloque)
                else:
                    todas_las_lines.extend(lines_bloque[1:])
                bloques_ok.add(clave)
                s3_guardar("mp_settlement_parcial.json", {
                    "bloques_ok": list(bloques_ok),
                    "lines": todas_las_lines
                })

        total_bloques = len(bloques_mp)
        if len(bloques_ok) >= total_bloques:
            log("  MP histórico completo → guardando caché definitivo")
            s3_guardar("mp_settlement_lines.json", {"lines": todas_las_lines})
            s3_borrar("mp_settlement_parcial.json")
        else:
            faltantes = total_bloques - len(bloques_ok)
            log(f"  MP: {faltantes} bloques aún pendientes — caché parcial actualizado para próxima corrida")

    if not todas_las_lines:
        log("  [WARN] MP settlement vacío"); return {}

    lines = todas_las_lines
    sep = ";"
    if lines[0].count(",") > lines[0].count(";"):
        sep = ","; log("  [WARN] MP CSV: separador detectado como coma")

    log(f"  MP CSV: {len(lines)} lineas, sep='{sep}'")

    header  = [c.strip().strip('"').upper() for c in lines[0].split(sep)]
    idx_map = {col: i for i, col in enumerate(header)}
    ix = _mp_indices(idx_map)
    i_date, i_fee, i_fin_fee, i_mkp_fee, i_taxes, i_net, i_type, i_disagg = (
        ix["i_date"], ix["i_fee"], ix["i_fin_fee"], ix["i_mkp_fee"],
        ix["i_taxes"], ix["i_net"], ix["i_type"], ix["i_disagg"]
    )

    com_mp = defaultdict(float); ret_iibb = defaultdict(float)
    parsed = 0
    for line in lines[1:]:
        if not line.strip(): continue
        cols = line.split(sep)
        if len(cols) < 3: continue
        fecha   = cols[i_date].strip().strip('"') if i_date < len(cols) else ""
        fin_fee = safe_float(cols[i_fin_fee]) if i_fin_fee >= 0 and i_fin_fee < len(cols) else 0.0
        mkp_fee = safe_float(cols[i_mkp_fee]) if i_mkp_fee >= 0 and i_mkp_fee < len(cols) else 0.0
        taxes   = safe_float(cols[i_taxes])   if i_taxes   >= 0 and i_taxes   < len(cols) else 0.0
        if not fecha: continue
        com = fin_fee + mkp_fee
        if com:   acumular(com_mp,   fecha, com)
        if taxes: acumular(ret_iibb, fecha, taxes)
        parsed += 1

    log(f"  MP settlement OK — {parsed} filas, com_mp={len(com_mp)} meses")
    s3_guardar("mp_settlement_parcial.json", {})
    s3_guardar("mp_settlement_cache.json", {
        "timestamp": ahora_ar().isoformat(),
        "com_mp":   _mp_dict_to_str_keys(com_mp),
        "ret_iibb": _mp_dict_to_str_keys(ret_iibb),
    })
    log("  MP cache guardado en S3")

    return {
        "com_mp": dict(com_mp), "ret_iibb": dict(ret_iibb),
        "_raw": {"lines": lines, "header": header, "sep": sep,
                 "i_date": i_date, "i_fee": i_fee, "i_fin_fee": i_fin_fee,
                 "i_mkp_fee": i_mkp_fee, "i_taxes": i_taxes,
                 "i_net": i_net, "i_type": i_type, "i_disagg": i_disagg},
    }

# ═══════════════════════════════════════════════════════════════
# FUENTE 3: META ADS
# ═══════════════════════════════════════════════════════════════

def _meta_descargar_periodo(fecha_desde, fecha_hasta):
    account_id = META_ACCOUNT if META_ACCOUNT.startswith("act_") else f"act_{META_ACCOUNT}"
    url = f"https://graph.facebook.com/v19.0/{account_id}/insights"
    params = {
        "access_token": META_TOKEN, "level": "account",
        "fields": "spend,impressions,clicks,date_start,account_name,account_id",
        "time_increment": 1,
        "time_range": json.dumps({"since": fecha_desde, "until": fecha_hasta}),
        "limit": 500,
    }
    resultados = []
    while True:
        r = requests.get(url, params=params, timeout=30)
        r.raise_for_status()
        data = r.json()
        resultados.extend(data.get("data", []))
        cursor = data.get("paging",{}).get("cursors",{}).get("after")
        if not cursor: break
        params["after"] = cursor
    return resultados

def fetch_meta():
    log("Meta Ads: cargando cache S3...")
    if not META_TOKEN or not META_ACCOUNT:
        log("  [SKIP] sin credenciales Meta"); return {}

    meta_force = os.environ.get("META_FORCE_REFRESH","").lower() in ("1","true","yes")
    cache_list = [] if meta_force else (s3_leer("meta_gastos.json") or [])
    if meta_force: log("  Meta: forzando recarga completa")
    datos_dict = {d["date_start"]: d for d in cache_list}
    log(f"  Meta cache: {len(datos_dict)} dias")

    fecha_fin = ahora_ar().date()
    # Si hay caché, solo actualizar últimos 60 días
    # Si no hay caché, bajar todo desde ANO_DESDE
    fecha_ini = date(ANO_DESDE, 1, 1) if not datos_dict else (fecha_fin - timedelta(days=60))

    fecha_actual = fecha_ini
    while fecha_actual <= fecha_fin:
        fecha_lote_fin = min(fecha_actual + timedelta(days=89), fecha_fin)
        try:
            lote = _meta_descargar_periodo(
                fecha_actual.strftime("%Y-%m-%d"), fecha_lote_fin.strftime("%Y-%m-%d"))
            for reg in lote: datos_dict[reg["date_start"]] = reg
            log(f"  Meta {fecha_actual} -> {fecha_lote_fin}: {len(lote)} dias")
        except Exception as e:
            log(f"  [WARN] Meta lote {fecha_actual}: {e}")
        fecha_actual = fecha_lote_fin + timedelta(days=1)
        time.sleep(0.5)

    if s3_guardar("meta_gastos.json", list(datos_dict.values())):
        log(f"  Meta cache guardado S3 ({len(datos_dict)} dias)")

    gastos = defaultdict(float)
    for reg in datos_dict.values():
        spend = safe_float(reg.get("spend", 0))
        if spend:
            k = mes_key(reg.get("date_start",""))
            if k:
                mult = meta_mult(k)
                gastos[k] -= spend * mult

    log(f"  Meta: {len(gastos)} meses")
    return {"pub_meta": dict(gastos)}

# ═══════════════════════════════════════════════════════════════
# FUENTE 4: GOOGLE ADS
# ═══════════════════════════════════════════════════════════════

def _leer_gads_filas(verbose=True):
    """Filas de pagos de Google Ads desde el Sheet: {"k","fecha","tipo","descripcion","credito","mult","valor"}."""
    for hoja in ["Historico","historico","Google Ads","Hoja 1"]:
        rows = leer_hoja(SHEET_ID_GOOGLE_ADS, hoja)
        if not rows or len(rows) < 2: continue
        h = rows[0]
        i_f    = _col_idx(h, "fecha","date","dia")
        i_tipo = _col_idx(h, "tipo","type")
        i_c    = _col_idx(h, "crédit","credit","costo","cost","importe")
        i_d    = _col_idx(h, "descrip")
        if i_f < 0 or i_c < 0:
            if verbose: log(f"  Google Ads '{hoja}': columnas no encontradas en {h[:8]}")
            continue

        if verbose: log(f"  Google Ads '{hoja}': cols fecha={i_f} tipo={i_tipo} valor={i_c}")
        filas = []
        for row in rows[1:]:
            tipo = ""
            if i_tipo >= 0 and len(row) > i_tipo:
                tipo = str(row[i_tipo]).strip().lower()
                if tipo and "pago" not in tipo and "payment" not in tipo:
                    continue
            fecha = row[i_f] if len(row) > i_f else None
            val   = safe_float(row[i_c]) if len(row) > i_c and row[i_c] else 0.0
            if not fecha or not val: continue
            k = mes_key(fecha)
            if not k: continue
            mult = gads_mult(k)
            filas.append({
                "k": k, "fecha": fecha, "tipo": tipo,
                "descripcion": str(row[i_d]).strip() if i_d >= 0 and len(row) > i_d else "",
                "credito": abs(val), "mult": mult, "valor": -abs(val) * mult,
            })
        return filas, hoja
    return [], None

def fetch_google_ads():
    log("Google Ads: leyendo desde Sheet...")
    gastos = defaultdict(float)
    filas, hoja = _leer_gads_filas()
    for x in filas:
        gastos[x["k"]] += x["valor"]
    if hoja:
        log(f"  Google Ads '{hoja}': {len(gastos)} meses ({len(filas)} filas Pagos)")

    return {"pub_gads": dict(gastos)}

# ═══════════════════════════════════════════════════════════════
# FUENTE 5: PAGONUBE
# ═══════════════════════════════════════════════════════════════

def fetch_pagonube():
    log("PagoNube: leyendo desde Supabase + S3...")
    comisiones = defaultdict(float)
    ret_iibb   = defaultdict(float)

    # Fuente primaria: Supabase (historial completo acumulado de todos los runs)
    conn = get_db()
    if conn:
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT anio, mes, SUM(comision_total), SUM(iibb)
                    FROM pagonube
                    GROUP BY anio, mes
                """)
                db_rows = cur.fetchall()
            for anio, mes, com, iibb in db_rows:
                k = (int(anio), int(mes))
                if com:  comisiones[k] += float(com)
                if iibb: ret_iibb[k]   += float(iibb)
            log(f"  PagoNube Supabase: {len(db_rows)} meses")
        except Exception as e:
            log(f"  [WARN] PagoNube Supabase error: {e}")

    meses_supabase = set(comisiones.keys()) | set(ret_iibb.keys())

    # Complemento: S3 JSON para meses no cubiertos por Supabase (típicamente mes corriente)
    datos = s3_leer("pagonube.json")
    if not datos:
        log("  [WARN] pagonube.json no encontrado en S3")
    else:
        log(f"  PagoNube S3: {len(datos)} registros")
        if datos: log(f"  PagoNube claves muestra: {list(datos[0].keys())[:8]}")
        todas_cols = set()
        for row in datos[:20]: todas_cols.update(row.keys())
        iibb_cols = [c for c in todas_cols if "iibb" in c.lower() or "impuesto" in c.lower()]
        if iibb_cols: log(f"  PagoNube columnas IIBB: {iibb_cols}")

        sin_fecha = 0
        for row in datos:
            desc = str(row.get("Descripción", row.get("Descripcion","venta"))).lower()
            if any(x in desc for x in ["devolucion","devolución","refund","chargeback"]): continue
            fecha = (row.get("Fecha de creación") or row.get("Fecha de creacion")
                     or row.get("Fecha") or "")
            if not fecha: sin_fecha += 1; continue
            k = mes_key(fecha)
            if not k or k in meses_supabase: continue  # ya cubierto por Supabase
            tasa    = safe_float(row.get("Tasa Pago Nube", 0))
            cuota_s = safe_float(row.get("Costo de Cuota Simple", 0))
            cuota_p = safe_float(row.get("Costo de cuotas Pago Nube", 0))
            iibb    = (safe_float(row.get("Impuestos - IIBB", 0))
                       or safe_float(row.get("IIBB", 0))
                       or safe_float(row.get("Impuesto IIBB", 0))
                       or safe_float(row.get("Impuestos", 0)))
            com = tasa + cuota_s + cuota_p
            if com:  comisiones[k] += com
            if iibb: ret_iibb[k]   += iibb
        if sin_fecha: log(f"  PagoNube S3: {sin_fecha} registros sin fecha ignorados")

    log(f"  PagoNube: {len(comisiones)} meses comisiones, {len(ret_iibb)} meses IIBB")
    return {"com_pagonube": dict(comisiones), "ret_iibb_pn": dict(ret_iibb)}

# ═══════════════════════════════════════════════════════════════
# FUENTE 6: MP GETNET HISTORICO
# ═══════════════════════════════════════════════════════════════

def fetch_mp_getnet_historico():
    log("MP Getnet historico: leyendo desde S3...")
    comisiones = defaultdict(float); ret_iibb = defaultdict(float)
    datos = s3_leer("mp_getnet_historico.json")
    if not datos:
        log("  [WARN] mp_getnet_historico.json no encontrado en S3"); return {}
    for row in datos:
        fecha = row.get("fecha","")
        com   = safe_float(row.get("comision", 0))
        iibb  = safe_float(row.get("iibb", 0))
        if fecha and com:  acumular(comisiones, fecha, -com)
        if fecha and iibb: acumular(ret_iibb,   fecha, -abs(iibb))
    log(f"  MP Getnet historico: {len(comisiones)} meses ({len(datos)} registros)")
    return {"com_pagonube_hist": dict(comisiones), "ret_iibb_hist": dict(ret_iibb)}

# ═══════════════════════════════════════════════════════════════
# FUENTE 7: DATOS MANUALES
# ═══════════════════════════════════════════════════════════════

def _leer_solapa_filas(posibles_nombres, col_valor, es_ingreso, label, verbose=True):
    """Lee una solapa de Sheet GASTOS y devuelve (filas, nombre_solapa).
    Cada fila: {"k": (anio, mes), "fecha": valor crudo, "detalle": str, "valor": float con signo}.
    Es la misma lógica que usa el P&L (_leer_solapa agrega estas filas por mes)."""
    for nombre in posibles_nombres:
        rows = leer_hoja(SHEET_ID_GASTOS, nombre, unformatted=True)
        if not rows: continue
        h = [str(x).strip() for x in rows[0]]
        if verbose:
            log(f"    '{nombre}': {len(rows)} filas | header={h[:5]}")
            if len(rows) > 1: log(f"    fila1={rows[1][:5]}")

        i_f = _col_idx(h, "fecha", "date")
        i_v = _col_idx(h, "ingreso" if es_ingreso else "egreso",
                       "entrada" if es_ingreso else "salida")
        i_d = _col_idx(h, "detalle", "descrip", "concepto")
        if i_f < 0: i_f = 0
        if i_v < 0: i_v = col_valor
        if i_d < 0: i_d = 1

        primera = rows[0][i_f] if len(rows[0]) > i_f else ""
        data_rows = rows[1:] if mes_key(primera) is None else rows

        primer_anio_explicito = None
        for row in data_rows:
            f = row[i_f] if len(row) > i_f else None
            if not f: continue
            k_test = mes_key(str(f).strip(), ano_ctx=None)
            if k_test:
                primer_anio_explicito = k_test[0]; break

        if primer_anio_explicito is None:
            primer_anio_explicito = ano_hasta()

        filas = []
        ultimo_anio = primer_anio_explicito

        for row in data_rows:
            f = row[i_f] if len(row) > i_f else None
            if not f or str(f).strip() in ("", "Fecha", "fecha", "FECHA"): continue
            f_str = str(f).strip()
            k = mes_key(f_str, ano_ctx=None)
            if k:
                ultimo_anio = k[0]
            else:
                k = mes_key(f_str, ano_ctx=ultimo_anio)
            if not k: continue
            v = safe_float(row[i_v]) if len(row) > i_v and row[i_v] else 0.0
            if v:
                filas.append({
                    "k": k, "fecha": f,
                    "detalle": str(row[i_d]).strip() if len(row) > i_d else "",
                    "valor": v if es_ingreso else -v,
                })

        if verbose:
            col_name = h[i_v] if i_v < len(h) else f"col{i_v}"
            log(f"    -> {label}: {len(set(x['k'] for x in filas))} meses ('{nombre}' col '{col_name}')")
        return filas, nombre

    if verbose:
        log(f"    [WARN] {label}: solapa no encontrada en {posibles_nombres}")
    return [], None

def _leer_solapa(posibles_nombres, col_valor, es_ingreso, label):
    filas, _ = _leer_solapa_filas(posibles_nombres, col_valor, es_ingreso, label)
    acum = defaultdict(float)
    for x in filas:
        acum[x["k"]] += x["valor"]
    return dict(acum)

def _leer_tn_abono_filas(verbose=True):
    """Filas de la solapa Tiendanube_abono: {"k", "fecha", "importe"} (importe positivo)."""
    tn_rows = leer_hoja(SHEET_ID_GASTOS, "Tiendanube_abono")
    if verbose: log(f"  TN Abono Sheet: {len(tn_rows)} filas")
    filas = []
    if tn_rows:
        h = [str(x).strip() for x in tn_rows[0]]
        i_f = _col_idx(h, "fecha", "date") if mes_key(str(tn_rows[0][0]).strip()) is None else -1
        data_rows = tn_rows[1:] if i_f >= 0 else tn_rows
        i_f = max(i_f, 0)
        i_v = 1  # columna B = importe
        ultimo_anio = ano_hasta()
        for row in data_rows:
            f = str(row[i_f]).strip() if len(row) > i_f else ""
            if not f: continue
            k = mes_key(f, ano_ctx=None)
            if k:
                ultimo_anio = k[0]
            else:
                k = mes_key(f, ano_ctx=ultimo_anio)
            if not k: continue
            v = safe_float(row[i_v]) if len(row) > i_v and row[i_v] else 0.0
            if v: filas.append({"k": k, "fecha": f, "importe": v})
    return filas

SOLAPA_TN_TRANSACCION = "Tiendanube_transaccion"   # Fecha | Importe | Tipo | Origen

def _leer_tn_transaccion_filas(verbose=True):
    """Costo por transacción de Tiendanube (1% de lo cobrado fuera de Pago Nube):
    [{"k", "fecha", "importe", "tipo", "origen"}] (importe positivo), una fila por mes de
    factura y tipo. La llena recurrentes.sync_tn_transaccion() con las facturas de TN; la
    historia anterior a ago-2026 se reconstruyó con tn_transaccion_historico.py."""
    rows = leer_hoja(SHEET_ID_GASTOS, SOLAPA_TN_TRANSACCION, "A:D", unformatted=True)
    filas = []
    for r in rows[1:]:
        if len(r) < 2 or r[0] in ("", None):
            continue
        f = r[0]
        if isinstance(f, (int, float)):        # fecha guardada como fecha real del Sheet
            f = (date(1899, 12, 30) + timedelta(days=int(f))).isoformat()
        k, v = mes_key(str(f)), safe_float(r[1])
        if k and v:
            filas.append({"k": k, "fecha": str(f), "importe": v,
                          "tipo": str(r[2]).strip() if len(r) > 2 else "",
                          "origen": str(r[3]).strip() if len(r) > 3 else ""})
    if verbose: log(f"  TN costo por transacción: {len(filas)} filas")
    return filas

def leer_monotributo():
    """Monotributo mensual: [{"fecha", "importe"}]. Fuente: solapa «Monotributo» del Sheet de gastos
    (la carga el bot de Telegram); si no se puede leer, cae al histórico de S3 monotributo.json."""
    rows = leer_hoja(SHEET_ID_GASTOS, "Monotributo", "A:B", unformatted=True)
    out = []
    for r in rows[1:]:
        if len(r) < 2 or r[0] in ("", None):
            continue
        f, v = r[0], safe_float(r[1])
        if isinstance(f, (int, float)):        # fecha guardada como fecha real del Sheet
            f = (date(1899, 12, 30) + timedelta(days=int(f))).isoformat()
        if v and mes_key(str(f)):
            out.append({"fecha": str(f), "importe": v})
    if out:
        return out
    log("  [WARN] Monotributo: solapa vacía o ilegible, uso S3")
    return s3_leer("monotributo.json") or []

def fetch_manuales():
    log("Datos manuales: leyendo desde Sheet...")
    result = {}

    # Antes de leer: abono de Tiendanube del mes desde Facturación (ver recurrentes.py)
    try:
        from recurrentes import sync_tn_abono
        sync_tn_abono()
    except Exception as e:
        log(f"  [WARN] TN abono auto: {e}")
    try:
        from recurrentes import sync_tn_transaccion
        sync_tn_transaccion()
    except Exception as e:
        log(f"  [WARN] TN costo por transacción auto: {e}")

    result["ventas_manual"] = _leer_solapa(["Ventas","ventas"], 2, True, "Ventas manuales")
    result["compras"] = _leer_solapa(
        ["Compra Materia prima - Producto","Compras","compras"], 3, False, "Compras")
    result["sueldos"] = _leer_solapa(["Sueldos","sueldos"], 3, False, "Sueldos")
    result["pub_agencia"] = _leer_solapa(["Publicidad","publicidad"], 3, False, "Agencia pub")

    correo_s3 = s3_leer("correo_historico.json") or []
    correo_h  = defaultdict(float)
    for row in correo_s3:
        f = row.get("fecha",""); v = safe_float(row.get("importe", 0))
        if f and v: acumular(correo_h, f, -v)
    result["correo_hist"] = dict(correo_h)
    log(f"  Correo historico: {len(result['correo_hist'])} meses ({len(correo_s3)} registros)")

    # TN abono — leer desde solapa "TN Abono" del Sheet Ingresos y Gastos
    tn_filas = _leer_tn_abono_filas()
    tn_acum = defaultdict(float)
    for x in tn_filas:
        tn_acum[x["k"]] += x["importe"]
    # + costo por transacción (lo que TN descuenta de MercadoPago y lo que factura por
    # transferencias/efectivo): no está en com_mp ni en ningún otro rubro
    for x in _leer_tn_transaccion_filas():
        tn_acum[x["k"]] += x["importe"]
    result["com_tn"] = {k: -v for k, v in tn_acum.items() if k[0] >= ANO_DESDE}
    log(f"  TN abono: {len(result['com_tn'])} meses (desde Sheet)")

    mono_s3 = leer_monotributo()
    mono_acum = defaultdict(float)
    for row in mono_s3:
        f = row.get("fecha",""); v = safe_float(row.get("importe",0))
        if f and v: acumular(mono_acum, f, v)
    result["monotributo"] = {k: -v for k, v in mono_acum.items()}
    log(f"  Monotributo: {len(result['monotributo'])} meses")

    return result

# ═══════════════════════════════════════════════════════════════
# COMBINAR
# ═══════════════════════════════════════════════════════════════

def combinar_rubros(tn, mp, meta, gads, pagonube, mp_hist, manuales):
    datos = defaultdict(lambda: defaultdict(float))

    def merge(rubro, d):
        for k, v in d.items(): datos[rubro][k] += v

    for r in ["ventas_min","envio_min","dto_min","ventas_may","envio_may","dto_may"]:
        merge(r, tn.get(r,{}))

    merge("com_mp",   mp.get("com_mp",{}))
    merge("ret_iibb", mp.get("ret_iibb",{}))
    merge("envio_andreani", tn.get("envio_andreani",{}))
    merge("envio_moto",     tn.get("envio_moto",{}))
    merge("envio_otro",     tn.get("envio_otro",{}))

    for k, v in manuales.get("correo_hist",{}).items(): datos["envio_correo"][k] += v
    for k, v in tn.get("envio_correo_tn",{}).items():
        if k >= (2024, 8):  # histórico cubre hasta jul-2024
            datos["envio_correo"][k] += v

    merge("com_pagonube", mp_hist.get("com_pagonube_hist",{}))
    for k, v in pagonube.get("com_pagonube",{}).items():
        if k >= (2024, 2): datos["com_pagonube"][k] += v  # Getnet cubre hasta ene-2024

    merge("ret_iibb", mp_hist.get("ret_iibb_hist",{}))
    for k, v in pagonube.get("ret_iibb_pn",{}).items():
        if k >= (2024, 2): datos["ret_iibb"][k] += v  # Getnet cubre hasta ene-2024

    merge("pub_meta",    meta.get("pub_meta",{}))
    merge("pub_gads",    gads.get("pub_gads",{}))
    merge("pub_agencia", manuales.get("pub_agencia",{}))

    for r in ["ventas_manual","compras","sueldos","com_tn","monotributo"]:
        merge(r, manuales.get(r,{}))

    return {rubro: dict(meses) for rubro, meses in datos.items()}

# ═══════════════════════════════════════════════════════════════
# P&L Y ESCRITURA
# ═══════════════════════════════════════════════════════════════

def construir_pnl(datos):
    periodos = [(y, m) for y in range(ANO_DESDE, ano_hasta() + 1) for m in range(1, 13)
               if (y, m) <= (ahora_ar().year, ahora_ar().month)]
    tabla = {
        rid: {p: round(datos.get(rid,{}).get(p, 0.0), 2) for p in periodos}
        for rid, _, _ in PNL_FILAS
    }
    return periodos, tabla

def validar_fuentes(periodos, tabla):
    """Frena la corrida si un rubro que venía con datos queda vacío o con menos de la mitad
    de los meses (ej. no se pudo leer el Sheet de gastos y Compras da 0 en todos los años).
    Compara contra lo último grabado en detalle_pnl; sin base no puede comparar y sigue."""
    conn = get_db()
    if not conn: return
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT rubro, COUNT(*) FROM detalle_pnl WHERE monto <> 0 GROUP BY rubro")
            antes = dict(cur.fetchall())
        conn.commit()
    except Exception as e:
        log(f"  [WARN] validar_fuentes: no se pudo leer detalle_pnl ({e})")
        try: conn.rollback()
        except: pass
        return
    problemas = []
    for rid, desc, _ in PNL_FILAS:
        previos = int(antes.get(rid, 0))
        ahora = sum(1 for p in periodos if tabla.get(rid, {}).get(p, 0.0) != 0)
        if previos >= 6 and ahora < previos / 2:
            problemas.append(f"{desc} (antes {previos} meses con datos, ahora {ahora})")
    if not problemas:
        return
    detalle = "; ".join(problemas)
    if FORZAR:
        log(f"  [WARN] Fuentes incompletas, se graba igual (forzar): {detalle}")
        return
    raise RuntimeError(f"Fuente incompleta, no se grabó nada: {detalle}. "
                       "Volvé a actualizar; si el dato es correcto, usá /ejecutar?forzar=1")


def escribir_hojas_lote(sheet_id, hojas):
    """Escribe varias solapas de una vez: {nombre: filas}. Crea las que falten.
    Son 3-4 llamadas a la API en total en vez de 3 por solapa."""
    svc   = get_svc()
    meta  = svc.spreadsheets().get(spreadsheetId=sheet_id, fields="sheets.properties.title").execute()
    existentes = {s["properties"]["title"] for s in meta.get("sheets", [])}
    nuevas = [n for n in hojas if n not in existentes]
    if nuevas:
        svc.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": [
            {"addSheet": {"properties": {"title": n}}} for n in nuevas]}).execute()
        for n in nuevas: log(f"  Hoja '{n}' creada en Sheet")
    rangos = {n: f"'{n}'!A1:Z{len(filas)+3}" for n, filas in hojas.items()}
    svc.spreadsheets().values().batchClear(spreadsheetId=sheet_id,
        body={"ranges": list(rangos.values())}).execute()
    svc.spreadsheets().values().batchUpdate(spreadsheetId=sheet_id, body={
        "valueInputOption": "RAW",
        "data": [{"range": rangos[n], "values": filas} for n, filas in hojas.items()]}).execute()


def escribir_hoja1(periodos, tabla):
    log("Escribiendo hojas por año...")
    hojas = {}
    anos = sorted(set(y for y, m in periodos))
    log("  ─── Resumen P&L ───")
    for ano in anos:
        periodos_ano = [(y, m) for y, m in periodos if y == ano]
        nombre_hoja  = str(ano)
        filas = [["Row ID"] + [f"{y},{m}" for y, m in periodos_ano]]
        for cat in ["Ingresos","Costo de Mercaderia","Gastos por Ventas",
                    "Gastos de Comercializacion","Gastos de Administracion",
                    "Publicidad","Impuestos"]:
            subtotal = [
                round(sum(tabla.get(r,{}).get(p, 0.0) for r, _, c in PNL_FILAS if c == cat), 2)
                for p in periodos_ano
            ]
            filas.append([cat] + subtotal)
        ingresos  = {p: sum(tabla.get(r,{}).get(p,0.0) for r,_,c in PNL_FILAS if c=="Ingresos") for p in periodos_ano}
        egresos   = {p: sum(tabla.get(r,{}).get(p,0.0) for r,_,c in PNL_FILAS if c in CATEGORIAS_EGRESO) for p in periodos_ano}
        resultado = {p: round(ingresos[p]+egresos[p], 2) for p in periodos_ano}
        filas.append(["Totales"] + [resultado[p] for p in periodos_ano])
        est_real = _calcular_est_real(resultado, tabla, periodos_ano)
        filas.append(["Estimacion Resultado Real"] + [est_real[p] for p in periodos_ano])
        hojas[nombre_hoja] = filas
        log(f"  Hoja {ano}: {len(filas)} filas")

    escribir_hoja_detalle(periodos, tabla, hojas)
    escribir_hojas_lote(SHEET_ID_RESUMEN, hojas)

def escribir_hoja_detalle(periodos, tabla, hojas):
    """Escribe solapas detalladas '2026 detalle', '2025 detalle', etc.
    Muestra cada rubro individual con subtotales por categoría."""
    log("  ─── Detalle P&L ───")
    anos = sorted(set(y for y, m in periodos))

    for ano in anos:
        periodos_ano = [(y, m) for y, m in periodos if y == ano]
        nombre_hoja  = f"{ano} detalle"

        # Header
        filas = [["Categoría", "Descripción"] + [f"{y},{m}" for y, m in periodos_ano]]

        cats_orden = [
            "Ingresos",
            "Costo de Mercaderia",
            "Gastos por Ventas",
            "Gastos de Comercializacion",
            "Gastos de Administracion",
            "Publicidad",
            "Impuestos",
        ]

        for cat in cats_orden:
            # Rubros de esta categoría
            rubros_cat = [(rid, desc) for rid, desc, c in PNL_FILAS if c == cat]
            filas_con_datos = []
            for rid, desc in rubros_cat:
                valores = [round(tabla.get(rid, {}).get(p, 0.0), 2) for p in periodos_ano]
                if any(v != 0 for v in valores):
                    filas_con_datos.append([cat, desc] + valores)

            if not filas_con_datos:
                continue

            # Filas de detalle
            filas.extend(filas_con_datos)

            # Subtotal de categoría
            subtotal = [
                round(sum(tabla.get(r, {}).get(p, 0.0) for r, _, c in PNL_FILAS if c == cat), 2)
                for p in periodos_ano
            ]
            filas.append([f"SUBTOTAL {cat}", ""] + subtotal)
            filas.append(["", ""])  # línea en blanco entre categorías

        # Total final
        ingresos = {p: sum(tabla.get(r,{}).get(p,0.0) for r,_,c in PNL_FILAS if c=="Ingresos") for p in periodos_ano}
        egresos  = {p: sum(tabla.get(r,{}).get(p,0.0) for r,_,c in PNL_FILAS if c in CATEGORIAS_EGRESO) for p in periodos_ano}
        resultado = {p: round(ingresos[p]+egresos[p], 2) for p in periodos_ano}
        filas.append(["RESULTADO NETO", ""] + [resultado[p] for p in periodos_ano])
        est_real = _calcular_est_real(resultado, tabla, periodos_ano)
        filas.append(["ESTIMACION RESULTADO REAL", ""] + [est_real[p] for p in periodos_ano])

        hojas[nombre_hoja] = filas
        log(f"  Hoja '{nombre_hoja}': {len(filas)} filas")


def escribir_trigger(estado, detalle):
    try:
        escribir_hoja(SHEET_ID_RESUMEN, "Trigger!A1:A2", [[estado], [detalle]])
    except Exception as e:
        log(f"  [WARN] trigger: {e}")

# ═══════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════

def main():
    log("=" * 55)
    log(f"HECHIZO REPORTE NUEVO — año {ano_hasta()}")
    log(f"S3 bucket: {'configurado' if S3_BUCKET else 'NO configurado'}")
    log("=" * 55)

    if not SA_JSON:
        raise RuntimeError("GOOGLE_SERVICE_ACCOUNT_JSON no configurada")

    # MP_REWRITE_DB=true → solo releer S3 y reescribir mp_settlement en Supabase
    # sin bajar nada de la API de MP ni tocar otras fuentes
    if os.environ.get("MP_REWRITE_DB", "").lower() == "true":
        log("Modo MP_REWRITE_DB: reescribiendo mp_settlement desde S3...")
        if not DATABASE_URL:
            log("[ERROR] DATABASE_URL no configurada"); return
        cache = s3_leer("mp_settlement_lines.json") or {}
        lines = cache.get("lines", [])
        if not lines:
            log("[ERROR] mp_settlement_lines.json vacío o inexistente"); return
        sep = ";" if lines[0].count(";") >= lines[0].count(",") else ","
        header = [c.strip().strip('"').upper() for c in lines[0].split(sep)]
        idx_map = {col: i for i, col in enumerate(header)}
        ix = _mp_indices(idx_map)
        i_date, i_fee, i_fin_fee, i_mkp_fee, i_taxes, i_net, i_type, i_disagg = (
            ix["i_date"], ix["i_fee"], ix["i_fin_fee"], ix["i_mkp_fee"],
            ix["i_taxes"], ix["i_net"], ix["i_type"], ix["i_disagg"]
        )
        log(f"  {len(lines)} líneas, sep='{sep}'")
        # Truncar y reescribir limpio
        db_exec("TRUNCATE TABLE mp_settlement")
        log("  mp_settlement truncada")
        guardar_mp_db(lines, header, sep, i_date, i_fee, i_fin_fee, i_mkp_fee, i_taxes, i_net, i_type, i_disagg)
        log("Modo MP_REWRITE_DB completado.")
        return

    try:
        tn, tn_orders = fetch_tiendanube()
        mp       = fetch_mercadopago()
        meta     = fetch_meta()
        gads     = fetch_google_ads()
        pagonube = fetch_pagonube()
        mp_hist  = fetch_mp_getnet_historico()
        manuales = fetch_manuales()

        datos           = combinar_rubros(tn, mp, meta, gads, pagonube, mp_hist, manuales)
        periodos, tabla = construir_pnl(datos)
        validar_fuentes(periodos, tabla)
        escribir_hoja1(periodos, tabla)

        if DATABASE_URL:
            log("Guardando en Supabase...")
            if DB_COMPLETO:
                orders_db = tn_orders
                log(f"  DB: modo completo ({len(orders_db)} órdenes)")
            else:
                orders_db = [o for o in tn_orders if str(o.get("id")) in TN_IDS_REFRESCADOS]
                log(f"  DB: solo las {len(orders_db)} órdenes refrescadas de TN")
            guardar_ventas_db(orders_db)
            guardar_ventas_detalle_db(orders_db)
            raw = mp.get("_raw", {})
            if raw:
                guardar_mp_db(raw["lines"], raw["header"], raw["sep"],
                              raw["i_date"], raw["i_fee"], raw["i_fin_fee"],
                              raw["i_mkp_fee"], raw["i_taxes"],
                              raw["i_net"], raw["i_type"], raw.get("i_disagg", -1))
            pagonube_datos = s3_leer("pagonube.json") or []
            guardar_pagonube_db(pagonube_datos)
            meta_cache = s3_leer("meta_gastos.json") or []
            guardar_meta_db({d["date_start"]: d for d in meta_cache})
            guardar_gastos_manuales_db(manuales)
            guardar_pnl_db(periodos, tabla)
            guardar_detalle_pnl_db(periodos, tabla)
            log("Supabase OK")
        else:
            log("  [SKIP] DATABASE_URL no configurada — sin Supabase")

        escribir_trigger("LISTO", f"OK {ahora_ar().strftime('%d/%m/%Y %H:%M')}")
        log("=" * 55)
        log("COMPLETADO OK")
        log("=" * 55)

    except Exception as e:
        log(f"[ERROR] {e}")
        traceback.print_exc()
        escribir_trigger("ERROR", str(e)[:200])
        raise
    finally:
        # Cerrar la conexión persistente para que Railway pueda dormir el servicio
        close_db()

if __name__ == "__main__":
    main()
