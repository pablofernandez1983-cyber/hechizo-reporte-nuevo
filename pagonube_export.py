"""
pagonube_export.py — versión GitHub Actions / headless

Descarga el CSV de PagoNube desde el admin de Tiendanube usando Playwright
en modo headless y sube el resultado a S3.

Cómo funciona:
  1. Lee la sesión de Tiendanube desde la variable de entorno TN_STATE_JSON
     (contenido del tiendanube_state.json como string JSON)
  2. Navega al admin, abre PagoNube, descarga el CSV
  3. Convierte CSV → JSON y sube a S3 (pagonube.json)
  4. Railway lo lee automáticamente en el próximo reporte

Variables de entorno requeridas:
  TN_STATE_JSON          → contenido de tiendanube_state.json (JSON string)
  AWS_S3_BUCKET_NAME
  AWS_ACCESS_KEY_ID
  AWS_SECRET_ACCESS_KEY
  AWS_ENDPOINT_URL
  AWS_DEFAULT_REGION

Cuándo actualizar TN_STATE_JSON:
  Si el script falla con "Sesión vencida" → correr bootstrap en la PC de Lore
  una vez para regenerar tiendanube_state.json → actualizar el GitHub Secret.
"""

import json
import os
import re
import csv
import random
import time
import tempfile
from pathlib import Path
from playwright.sync_api import sync_playwright, TimeoutError as PWTimeout

# =========================
# CONFIG
# =========================
BASE_ADMIN        = "https://hechizobijou.mitiendanube.com/admin/v2"
MIN_STEP_SLEEP    = 0.30
MAX_STEP_SLEEP    = 0.70
SECTION_SLEEP_MIN = 0.80
SECTION_SLEEP_MAX = 1.50
MAX_TOTAL_SECONDS = 2 * 60   # espera de la descarga, por intento
INTENTOS_EXPORT   = 3         # a veces TN no entrega el CSV; con recargar alcanza

# S3
S3_BUCKET   = os.environ.get("AWS_S3_BUCKET_NAME", "")
S3_KEY_ID   = os.environ.get("AWS_ACCESS_KEY_ID", "")
S3_SECRET   = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
S3_ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "")
S3_REGION   = os.environ.get("AWS_DEFAULT_REGION", "auto")

# Sesión de Tiendanube (JSON string desde secret)
TN_STATE_JSON = os.environ.get("TN_STATE_JSON", "")


# =========================
# HELPERS
# =========================
def pace(section=False):
    time.sleep(
        random.uniform(SECTION_SLEEP_MIN, SECTION_SLEEP_MAX)
        if section
        else random.uniform(MIN_STEP_SLEEP, MAX_STEP_SLEEP)
    )

def safe_goto(page, url):
    page.goto(url, wait_until="domcontentloaded")
    pace(section=True)


def bloquear_userflow(context):
    """Tiendanube muestra carteles de novedades/onboarding con Userflow.
    En headless el cartel queda abierto y su fondo (#userflow-ui) tapa los
    clicks (pasó el 11/12/2026: "userflowjs-modal-backdrop intercepts pointer
    events" sobre el botón Exportar). Bloqueamos sus scripts de entrada."""
    context.route(re.compile(r"https?://[^/]*userflow\.com/"),
                  lambda route: route.abort())


def cerrar_carteles(page):
    """Respaldo por si el cartel aparece igual: Escape y, si sigue, sacarlo del DOM."""
    try:
        # Globitos de novedades del admin (ej. "Pago Nube ahora está en Finanzas").
        # Solo la página de afuera: los popovers del iframe de PagoNube no se tocan.
        page.add_style_tag(
            content="#nimbus-popover-floating{display:none!important}")
        if page.locator("#userflow-ui").count():
            page.keyboard.press("Escape")
            pace()
            quitados = page.evaluate(
                "() => { const n = document.querySelectorAll('#userflow-ui');"
                " n.forEach(e => e.remove()); return n.length; }")
            if quitados:
                print(f"[OK] Cartel emergente del admin cerrado ({quitados})")
    except Exception as e:
        print(f"[WARN] No se pudo cerrar el cartel emergente: {e}")


# =========================
# S3
# =========================
def subir_a_s3(data_bytes: bytes, key: str):
    if not S3_BUCKET:
        print("[S3] Sin credenciales — no se subió")
        return False
    try:
        import boto3
        from botocore.config import Config
        s3 = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            aws_access_key_id=S3_KEY_ID,
            aws_secret_access_key=S3_SECRET,
            region_name=S3_REGION,
            config=Config(signature_version="s3v4")
        )
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=data_bytes,
                      ContentType="application/json")
        print(f"[S3] {key} subido ({len(data_bytes):,} bytes)")
        return True
    except Exception as e:
        print(f"[S3][ERROR] {e}")
        return False


def csv_a_json(csv_text: str) -> list:
    """Convierte el texto CSV de PagoNube a lista de dicts."""
    sep = ";" if csv_text.count(";") > csv_text.count(",") else ","
    reader = csv.DictReader(csv_text.splitlines(), delimiter=sep)
    rows = [dict(row) for row in reader]
    print(f"[OK] CSV parseado: {len(rows)} registros")
    return rows


# =========================
# SESSION
# =========================
def cargar_session(context):
    """Carga cookies y localStorage desde TN_STATE_JSON."""
    if not TN_STATE_JSON:
        raise RuntimeError(
            "TN_STATE_JSON no configurada. "
            "Corré bootstrap en la PC de Lore y copiá tiendanube_state.json "
            "como secret TN_STATE_JSON en GitHub."
        )
    state = json.loads(TN_STATE_JSON)

    if state.get("cookies"):
        context.add_cookies(state["cookies"])
        print(f"[OK] {len(state['cookies'])} cookies cargadas")

    if state.get("origins"):
        p = context.new_page()
        for o in state["origins"]:
            origin = o.get("origin")
            if not origin:
                continue
            try:
                p.goto(origin, wait_until="domcontentloaded", timeout=15000)
                for it in o.get("localStorage", []):
                    p.evaluate("([k,v]) => localStorage.setItem(k,v)",
                               [it["name"], it["value"]])
                for it in o.get("sessionStorage", []):
                    p.evaluate("([k,v]) => sessionStorage.setItem(k,v)",
                               [it["name"], it["value"]])
            except Exception as e:
                print(f"[WARN] localStorage {origin}: {e}")
        p.close()


# =========================
# EXPORT PAGO NUBE
# Con GitHub Actions el archivo se descarga en un directorio temp
# y se intercepta via Playwright download event (headless-friendly)
# =========================
def export_pagonube(page) -> str | None:
    """Navega a PagoNube y dispara el export. Retorna el texto del CSV."""

    safe_goto(page, f"{BASE_ADMIN}/dashboard/")

    # Verificar que la sesión sigue activa
    if "login" in page.url.lower():
        raise RuntimeError(
            "Sesión vencida. Actualizá el secret TN_STATE_JSON en GitHub "
            "corriendo el bootstrap una vez en la PC de Lore."
        )
    print(f"[OK] Sesión activa: {page.url}")

    # Ir a PagoNube via link del dashboard
    # (evita redirect de re-auth que ocurre navegando directo a /payments/pago-nube)
    print("[NAV] Buscando link de Pago Nube en el dashboard...")
    try:
        # Por href y no por nombre: el 21/12/2026 TN renombró el menú
        # "Pago Nube" a "Finanzas" y el export dejó de encontrarlo.
        link = page.locator('a[href*="/admin/nuvempago"]').first
        link.wait_for(state="visible", timeout=15000)
        # dispatch_event: el globito "Pago Nube ahora está en Finanzas" tapa el link
        link.dispatch_event("click")
        page.wait_for_url("**/nuvempago/**", timeout=15000)
        page.wait_for_load_state("domcontentloaded", timeout=30000)
        pace(section=True)
        print(f"[OK] Navegado a: {page.url}")
    except PWTimeout:
        print("[WARN] Link no encontrado, navegando directo...")
        # /admin/v2/payments/pago-nube ya no existe: redirige al dashboard
        page.goto(BASE_ADMIN.replace("/v2", "") + "/nuvempago/",
                  wait_until="domcontentloaded", timeout=30000)
        if "code=" in page.url or "sessionId=" in page.url:
            print("[WAIT] Redirect de re-auth detectado, esperando...")
            page.wait_for_url("**/nuvempago/**", timeout=30000)
        pace(section=True)

    cerrar_carteles(page)

    # Esperar el iframe de PagoNube
    frame = page.frame_locator('[data-testid="iframe-app"]')
    try:
        frame.get_by_role("button", name="Exportar").wait_for(
            timeout=30000, state="visible"
        )
    except PWTimeout:
        print(f"[WARN] iframe no encontrado. URL actual: {page.url}")
        raise RuntimeError("No se encontró el botón Exportar de PagoNube")

    cerrar_carteles(page)

    # Click en "Exportar listado" si existe (abre modal)
    try:
        frame.get_by_role("button", name="Exportar listado").click(timeout=5000)
        pace()
    except PWTimeout:
        pass

    # Eliminar filtros de fecha activos (ej: "Último mes") para exportar TODO.
    # El botón de cierre del chip usa data-testid="dismiss-chip-button"
    # (aria-label="Dismiss chip"). Si no se quita, PagoNube exporta solo el
    # "Último mes" = mes calendario anterior, y el mes corriente nunca baja.
    chips = frame.locator(
        '[data-testid="dismiss-chip-button"], [aria-label="Dismiss chip"]'
    )
    # Se quitan de a uno: cada click reordena/recrea los chips restantes.
    quitados = 0
    while chips.count() and quitados < 10:
        chips.first.click()
        quitados += 1
        pace()
    if quitados:
        print(f"[OK] Eliminados {quitados} filtro(s) de fecha -> exporta todo")
    else:
        print("[WARN] No se encontró el chip de fecha; puede exportar solo el último mes")

    # Interceptar la descarga
    cerrar_carteles(page)
    print("[OK] Disparando export...")
    with page.expect_download(timeout=MAX_TOTAL_SECONDS * 1000) as dl_info:
        frame.get_by_role("button", name="Exportar").click()

    download = dl_info.value
    print(f"[OK] Descarga iniciada: {download.suggested_filename}")

    # Esperar mensaje de listo (opcional, la descarga ya arrancó)
    try:
        frame.get_by_text("¡Listo! Ya podés descargar el listado").wait_for(
            state="visible", timeout=30000
        )
        print("[OK] PagoNube: listado listo")
    except PWTimeout:
        print("[WARN] No apareció el mensaje de listo (igual seguimos)")

    # Guardar en temp y leer
    tmp = tempfile.mktemp(suffix=".csv")
    download.save_as(tmp)
    with open(tmp, "r", encoding="utf-8-sig", errors="replace") as f:
        content = f.read()
    Path(tmp).unlink(missing_ok=True)

    print(f"[OK] CSV leído: {len(content)} chars, "
          f"{len(content.splitlines())} líneas")
    return content


# =========================
# FACTURAS DE TIENDANUBE (Planes y pagos > Facturación)
# Lo que Tiendanube le cobra a la tienda. No está en la API pública.
# El reporte suma "Plan" + "Nuvem Chat" de cada mes → solapa Tiendanube_abono.
# =========================
MESES_ES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio",
            "agosto", "septiembre", "octubre", "noviembre", "diciembre"]

RE_MES     = re.compile(r"\b(" + "|".join(MESES_ES) + r")\s+(20\d{2})\b", re.I)
RE_FACTURA = re.compile(
    r"(\d{2}/\d{2}/\d{2})\s*-\s*(\d{2}/\d{2}/\d{2})\s+"   # período
    r"Factura\s+([A-Z])\s*#\s*(\d+)\s*-?\s*(.*?)\s*"      # tipo, número, concepto
    r"\$\s*([\d.]+,\d{2})",                               # importe
    re.S)


def parsear_facturas(texto: str) -> list:
    """Texto de la página de Facturación → [{mes, periodo, numero, concepto, importe}].

    Cada factura queda en el mes del encabezado que la precede ("Septiembre 2026"),
    que es el mismo mes con el que Lore cargaba la solapa a mano.
    """
    plano = re.sub(r"\s+", " ", texto)
    meses = [(m.start(), f"{m.group(2)}-{MESES_ES.index(m.group(1).lower()) + 1:02d}")
             for m in RE_MES.finditer(plano)]
    facturas = []
    for m in RE_FACTURA.finditer(plano):
        previos = [mes for pos, mes in meses if pos < m.start()]
        if not previos:
            continue
        facturas.append({
            "mes": previos[-1],
            "periodo": f"{m.group(1)} - {m.group(2)}",
            "numero": f"{m.group(3)}-{m.group(4)}",
            "concepto": m.group(5).strip(" -"),
            "importe": float(m.group(6).replace(".", "").replace(",", ".")),
        })
    return facturas


def export_facturas_tn(page) -> dict:
    url = "https://hechizobijou.mitiendanube.com/admin/account/invoices"
    page.goto(url, wait_until="domcontentloaded", timeout=30000)
    if "code=" in page.url or "sessionId=" in page.url:
        print("[WAIT] Redirect de re-auth detectado, esperando...")
        page.wait_for_url("**/account/invoices", timeout=30000)
    if "login" in page.url.lower():
        raise RuntimeError(f"Facturación pidió login: {page.url}")
    page.get_by_text(re.compile(r"Factura [A-Z]")).first.wait_for(timeout=30000)
    pace(section=True)
    texto = page.inner_text("body")
    facturas = parsear_facturas(texto)
    print(f"[OK] Facturas TN: {len(facturas)} leídas")
    return {"facturas": facturas, "texto": texto}


# =========================
# MAIN
# =========================
def run():
    print("=" * 55)
    print("PAGONUBE EXPORT — GitHub Actions")
    print("=" * 55)

    csv_text = None

    with sync_playwright() as p:
        # Lanzar Chromium headless (sin persistent context, sin rutas Windows)
        browser = p.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-dev-shm-usage",
            ]
        )
        context = browser.new_context(
            viewport={"width": 1280, "height": 800},
            accept_downloads=True,
        )

        bloquear_userflow(context)
        cargar_session(context)

        page = context.new_page()
        for intento in range(1, INTENTOS_EXPORT + 1):
            try:
                csv_text = export_pagonube(page)
                break
            except (PWTimeout, RuntimeError) as e:
                if "Sesión vencida" in str(e) or intento == INTENTOS_EXPORT:
                    raise
                print(f"[WARN] Intento {intento}/{INTENTOS_EXPORT} falló: "
                      f"{str(e).splitlines()[0]} -> reintento con página nueva")
                page.close()
                time.sleep(20)
                page = context.new_page()

        # Aparte: si Facturación falla, PagoNube igual se sube
        try:
            fact = export_facturas_tn(page)
        except Exception as e:
            print(f"[WARN] Facturas TN: {e}")
            fact = None

        context.close()
        browser.close()

    if not csv_text:
        raise RuntimeError("No se obtuvo el CSV de PagoNube")

    # Convertir a JSON
    rows = csv_a_json(csv_text)
    json_bytes = json.dumps(rows, ensure_ascii=False, indent=2).encode("utf-8")

    # Subir a S3
    ok = subir_a_s3(json_bytes, "pagonube.json")
    if not ok:
        raise RuntimeError("No se pudo subir pagonube.json a S3")

    from datetime import date
    meta = json.dumps({"ultimo_exito": date.today().isoformat()}).encode("utf-8")
    subir_a_s3(meta, "pagonube_last_run.json")

    if fact:
        from datetime import datetime
        fact["leido"] = datetime.now().isoformat(timespec="seconds")
        subir_a_s3(json.dumps(fact, ensure_ascii=False).encode("utf-8"),
                   "tn_facturas.json")

    print("=" * 55)
    print("COMPLETADO OK")
    print("=" * 55)


if __name__ == "__main__":
    run()
