"""
Pipeline de scraping histórico de noticias DMCS vía Wayback Machine (CDX API).

ARQUITECTURA (versión async):
1. Filtrado de URLs no-artículo ANTES de descargar (portadas, tags, imágenes,
   parámetros de tracking, etc.) -> reduce el volumen real en ~90%.
2. httpx.AsyncClient + asyncio: los 7 medios se procesan EN PARALELO (no uno
   tras otro), bajo un presupuesto de concurrencia GLOBAL (no por medio):
   SEM_CDX limita las consultas al índice CDX (servidor frágil, el que tira
   504 bajo carga) y SEM_ARTICULOS limita las descargas de artículos (mucho
   más tolerante a concurrencia). Un pool fijo de workers consume de una cola
   compartida, alimentada por una corutina productora por medio.
3. Consulta CDX partida en ventanas mensuales -> respuestas más chicas y
   manejables, con partición adaptativa recursiva si el servidor se satura.
4. Checkpointing por APPEND a un archivo JSONL (costo O(1) por escritura) en
   vez de reescribir el Parquet completo cada N registros. El Parquet final
   se consolida al terminar (o cuando tú quieras, ver consolidar_parquet()).
5. Reintentos con backoff tanto en CDX como en la descarga de cada artículo.
6. Filtro temático DMCS + territorial (Chile): solo se guarda una noticia si
   menciona al menos 1 término de Delito de Mayor Connotación Social Y al
   menos 1 comuna/región chilena (ver es_noticia_dmcs_chile()).
7. Resume robusto: además del JSONL de guardadas, se trackea en
   urls_intentadas.txt CADA URL que se llegó a descargar y procesar (haya
   calzado DMCS o no). Así, si el proceso se cae a mitad de un medio grande,
   un reinicio no vuelve a descargar/filtrar lo que ya se había descartado.
   Las URLs que fallaron por un problema de red (no se pudieron ni descargar)
   NO se marcan como intentadas, para que se reintenten en el próximo resume.
8. Logging a archivo (apto para correr en background) + estado.json con un
   snapshot periódico del progreso, para poder revisar el avance sin dejar
   la terminal abierta.

Antes de correr el histórico completo (2025-01-01 a 2026-08-09) para los 7
medios, te recomiendo probar con un solo medio y una ventana corta (ver
bloque MODO_PRUEBA).

NOTA: el filtro DMCS se aplica DESPUÉS de descargar y extraer el texto de
cada artículo (no antes), porque para saber si una noticia es de delincuencia
hay que leer su contenido. Por lo tanto este filtro reduce el TAMAÑO final
del dataset y el tiempo de la fase de consolidación/análisis, pero no reduce
el tiempo de red de la fase de descarga en sí (eso ya lo optimiza el filtro
de URLs no-artículo).
"""

import os
import re
import sys
import json
import time
import asyncio
import logging
import unicodedata
from datetime import date
from calendar import monthrange

import httpx
import pandas as pd
import trafilatura

# ============================================================
# CONFIGURACIÓN
# ============================================================

MEDIOS = {
    "Radio Bio Bio": "biobiochile.cl",
    "Emol": "emol.com",
    "La Tercera": "latercera.com",
    "24 Horas": "24horas.cl",
    "Meganoticias": "meganoticias.cl",
    "CHV Noticias": "chilevision.cl",
    "T13": "t13.cl",
}

FECHA_INICIO = "20250101"
FECHA_FIN = "20260810"

JSONL_PATH = "dataset_dmcs_chile_2025_2026.jsonl"      # checkpoint incremental (rápido)
INTENTADAS_PATH = "urls_intentadas.txt"                # TODAS las URLs ya descargadas/filtradas (calcen o no)
PARQUET_PATH = "dataset_dmcs_chile_2025_2026.parquet"  # consolidado final
ESTADO_PATH = "estado.json"                            # snapshot de progreso, se reescribe cada ESTADO_INTERVALO_SEG
LOG_PATH = "scrapper.log"

# --- Presupuesto de concurrencia GLOBAL (compartido entre los 7 medios,
#     NO por medio como en la versión con hilos). Conservador a propósito
#     para no gatillar bloqueos en una red corporativa. ---
SEM_CDX_MAX = 6            # consultas simultáneas al índice CDX (servidor frágil, tira 504 bajo carga)
SEM_ARTICULOS_MAX = 30     # descargas simultáneas de artículos (servidor de contenido, tolera más carga)
HTTP_MAX_CONNECTIONS = 40  # límite del pool de conexiones del cliente httpx

CDX_TIMEOUT = 90          # ventanas mensuales igual pueden ser pesadas en redes lentas
ARTICLE_TIMEOUT = 30
DELAY_ENTRE_MESES = 0.3   # pequeña pausa entre ventanas mensuales de CDX, por medio
CDX_LIMIT_POR_VENTANA = 20000  # si una ventana mensual sigue siendo muy pesada, bájalo a 5000-10000
COLA_MAXSIZE = 2000        # backpressure: tope de candidatas encoladas esperando descarga
ESTADO_INTERVALO_SEG = 30  # cada cuánto se loggea/escribe el snapshot de progreso

# --- MODO_PRUEBA: deja en True para validar con un solo medio y un mes antes
#     de lanzar el histórico completo. Cambia a False cuando confirmes que todo
#     funciona bien. ---
MODO_PRUEBA = False
MEDIOS_PRUEBA = {"T13": "t13.cl"}
FECHA_INICIO_PRUEBA = "20260701"
FECHA_FIN_PRUEBA = "20260731"

# ============================================================
# FILTRO DE URLs NO-ARTÍCULO
# Se aplica ANTES de descargar nada. Ajusta esta lista si detectas
# que algún medio usa patrones distintos.
# ============================================================

EXCLUDE_PATTERNS = [
    r"\?",                              # cualquier query string (?_gl=, ?attachment_id=, ?s=, etc.)
    r"/tag/", r"/tags/", r"/etiqueta/",
    r"/autor/", r"/author/", r"/columnista/",
    r"/categoria/", r"/category/", r"/seccion-",
    r"/page/\d+", r"/pagina/\d+",
    r"/feed/?$", r"/wp-json", r"/wp-content", r"/wp-admin",
    r"/search", r"/buscar",
    r"/en-vivo/?$", r"/envivo/?$",
    r"\.(jpg|jpeg|png|gif|webp|svg|ico|css|js|json|xml|pdf|mp4|mp3)(\?.*)?$",
    r"^https?://[^/]+/?$",              # solo el dominio (portada exacta)
    r"^https?://(www\.)?[^/]+/(amp/?)?$",
    # --- Añadidos tras auditar una muestra real de candidatas de Radio Bío-Bío:
    #     páginas de listado de autor y fragmentos de plantilla interna, nunca
    #     artículos. Volumen bajo (~2.6%) pero cero riesgo de perder notas
    #     reales (a diferencia de /especial/ o /biobiotv/, que sí contienen
    #     sub-rutas /noticias/ genuinas y por eso NO se excluyen). ---
    r"/lista/autor(es)?/",
    r"/escritorio/.+/includes/",
]
_EXCLUDE_RE = re.compile("|".join(EXCLUDE_PATTERNS), re.IGNORECASE)


def es_url_candidata_a_articulo(url: str) -> bool:
    """Filtro rápido y barato (sin red) para descartar URLs que casi seguro no son notas."""
    if _EXCLUDE_RE.search(url):
        return False
    # Heurística adicional: una nota real casi siempre tiene un path con algo de
    # longitud/estructura (slug), no solo el dominio + 1 segmento corto.
    path = re.sub(r"^https?://[^/]+", "", url)
    if len(path) < 8:
        return False
    return True


# ============================================================
# FILTRO TEMÁTICO DMCS + TERRITORIAL (CHILE)
# Solo se guardan noticias que (1) mencionen un DMCS y (2) mencionen una
# comuna/región chilena -> descarta sucesos internacionales y notas
# no relacionadas con delincuencia (deportes, política, espectáculos, etc.)
# ============================================================

def normalizar_texto(texto: str) -> str:
    """Minúsculas, sin tildes/diacríticos, guiones -> espacio. Permite comparar
    'Llay-Llay' == 'Llay Llay' == 'llay llay' sin fallar por puntuación."""
    if not texto:
        return ""
    texto = texto.lower()
    texto = texto.replace("-", " ")
    texto = unicodedata.normalize("NFKD", texto)
    texto = "".join(c for c in texto if not unicodedata.combining(c))
    texto = re.sub(r"[^\w\s]", " ", texto)
    texto = re.sub(r"\s+", " ", texto).strip()
    return texto


# --- Diccionario oficial DMCS (Delitos de Mayor Connotación Social) por tipología,
#     más términos institucionales/procesales complementarios. Ajusta/amplía según
#     necesites mayor precisión. ---
DMCS_TERMINOS = {
    "homicidios": [
        "homicidio", "homicidio frustrado", "parricidio", "femicidio",
        "sicariato", "ajuste de cuentas",
    ],
    "robos_violencia_intimidacion": [
        "robo con violencia", "robo con intimidacion", "robo con intimidación",
        "asalto", "portonazo", "encerrona", "robo con arma",
    ],
    "robos_sorpresa": [
        "robo por sorpresa", "lanzazo", "cogoteo",
    ],
    "robos_fuerza": [
        "robo con fuerza", "robo en lugar habitado", "robo en lugar no habitado",
        "robo de vehiculo", "robo de vehículo", "robo de accesorios de vehiculo",
    ],
    "lesiones": [
        "lesiones graves", "lesiones menos graves", "lesiones leves", "riña",
    ],
    "violaciones": [
        "violacion", "violación", "abuso sexual", "delito sexual",
    ],
    "otros_dmcs": [
        "hurto", "receptacion", "receptación", "narcotrafico", "narcotráfico",
        "microtrafico", "microtráfico", "secuestro", "extorsion", "extorsión",
        "balacera", "tiroteo", "disparos",
    ],
    "institucional_procesal": [
        "carabineros", "pdi", "policia de investigaciones", "fiscalia", "fiscalía",
        "formalizacion", "formalización", "prision preventiva", "prisión preventiva",
        "detenido", "detenidos", "imputado", "allanamiento", "orden de detencion",
        "orden de detención", "fiscal a cargo", "delito", "delincuencia",
    ],
}
_DMCS_TERMINOS_NORM = {
    cat: [normalizar_texto(t) for t in terminos]
    for cat, terminos in DMCS_TERMINOS.items()
}
_DMCS_TODOS_NORM = sorted({t for lista in _DMCS_TERMINOS_NORM.values() for t in lista},
                           key=len, reverse=True)

# --- Regiones de Chile ---
REGIONES_CHILE = [
    "arica y parinacota", "tarapaca", "antofagasta", "atacama", "coquimbo",
    "valparaiso", "metropolitana", "region metropolitana", "libertador bernardo o higgins",
    "ohiggins", "maule", "nuble", "biobio", "bio bio", "la araucania", "araucania",
    "los rios", "los lagos", "aysen", "magallanes",
]

# --- Comunas de la Región Metropolitana (52) ---
COMUNAS_RM = [
    "cerrillos", "cerro navia", "conchali", "el bosque", "estacion central",
    "huechuraba", "independencia", "la cisterna", "la florida", "la granja",
    "la pintana", "la reina", "las condes", "lo barnechea", "lo espejo",
    "lo prado", "macul", "maipu", "nunoa", "pedro aguirre cerda", "penalolen",
    "providencia", "pudahuel", "quilicura", "quinta normal", "recoleta",
    "renca", "san joaquin", "san miguel", "san ramon", "santiago", "vitacura",
    "puente alto", "pirque", "san jose de maipo",
    "colina", "lampa", "tiltil",
    "san bernardo", "buin", "calera de tango", "paine",
    "melipilla", "alhue", "curacavi", "maria pinto", "san pedro", "penaflor",
    "isla de maipo", "el monte", "talagante", "padre hurtado", "san pedro de melipilla",
]

# --- Comunas/ciudades principales de otras regiones (lista no exhaustiva a nivel
#     nacional; amplíala si necesitas cobertura fina fuera de la RM) ---
COMUNAS_OTRAS_REGIONES = [
    "arica", "iquique", "alto hospicio", "antofagasta", "calama", "copiapo",
    "vallenar", "la serena", "coquimbo", "ovalle", "valparaiso", "vina del mar",
    "quilpue", "villa alemana", "san antonio", "quillota", "rancagua", "san fernando",
    "rengo", "talca", "curico", "linares", "chillan", "concepcion", "talcahuano",
    "los angeles", "coronel", "san pedro de la paz", "temuco", "angol", "villarrica",
    "valdivia", "la union", "puerto montt", "osorno", "castro", "ancud",
    "coyhaique", "aysen", "punta arenas", "puerto natales",
]

COMUNAS_CHILE = COMUNAS_RM + COMUNAS_OTRAS_REGIONES
_COMUNAS_NORM = sorted({normalizar_texto(c) for c in COMUNAS_CHILE}, key=len, reverse=True)
_REGIONES_NORM = sorted({normalizar_texto(r) for r in REGIONES_CHILE}, key=len, reverse=True)
_TERRITORIO_NORM = sorted(set(_COMUNAS_NORM) | set(_REGIONES_NORM), key=len, reverse=True)


def es_noticia_dmcs_chile(titulo: str, texto: str):
    """
    Retorna (es_dmcs: bool, comunas_detectadas: list[str], terminos_dmcs_detectados: list[str]).
    Exige AL MENOS 1 término DMCS Y AL MENOS 1 comuna/región chilena para
    certificar que el hecho ocurrió en territorio nacional y descartar
    noticias internacionales o de otras temáticas.
    """
    contenido = normalizar_texto(f"{titulo} {texto}")

    terminos_detectados = [t for t in _DMCS_TODOS_NORM if t in contenido]
    comunas_detectadas = [c for c in _TERRITORIO_NORM if c in contenido]

    es_dmcs = len(terminos_detectados) > 0 and len(comunas_detectadas) > 0
    return es_dmcs, comunas_detectadas, terminos_detectados


# ============================================================
# LOGGING
# ============================================================

def configurar_logging():
    """FileHandler siempre activo (apto para background). StreamHandler a
    consola solo si hay una terminal interactiva de verdad, para no ensuciar
    scrapper.log ni la consola cuando corre desatendido."""
    handlers = [logging.FileHandler(LOG_PATH, encoding="utf-8")]
    if sys.stdout.isatty():
        handlers.append(logging.StreamHandler(sys.stdout))
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=handlers,
    )


# ============================================================
# UTILIDADES DE CHECKPOINT (JSONL + urls_intentadas.txt)
# ============================================================

_write_lock = asyncio.Lock()
_intentadas_lock = asyncio.Lock()


def cargar_progreso_existente() -> set:
    """Reconstruye el set de URLs que ya no hay que reprocesar: la unión de
    las URLs GUARDADAS (JSONL, calzaron DMCS) y las URLs INTENTADAS
    (urls_intentadas.txt, se descargaron y filtraron aunque no calzaran).
    Esto permite un resume robusto: un crash a mitad de un medio grande no
    obliga a re-descargar/re-filtrar lo que ya se había descartado."""
    urls_manejadas = set()
    if os.path.exists(JSONL_PATH):
        with open(JSONL_PATH, "r", encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if not linea:
                    continue
                try:
                    registro = json.loads(linea)
                    urls_manejadas.add(registro["url_original"])
                except Exception:
                    continue
    if os.path.exists(INTENTADAS_PATH):
        with open(INTENTADAS_PATH, "r", encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if linea:
                    urls_manejadas.add(linea)
    return urls_manejadas


async def guardar_registro_async(registro: dict):
    """Append atómico (async-safe) de un registro al JSONL. Costo O(1)."""
    async with _write_lock:
        with open(JSONL_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(registro, ensure_ascii=False) + "\n")


async def registrar_intentada(url_original: str):
    """Marca una URL como ya descargada y filtrada (haya calzado DMCS o no),
    para que un futuro resume la salte. Solo se llama cuando la descarga SÍ
    se completó -> las fallas de red no se marcan, y así se reintentan solas
    en el próximo resume en vez de perderse para siempre."""
    async with _intentadas_lock:
        with open(INTENTADAS_PATH, "a", encoding="utf-8") as f:
            f.write(url_original + "\n")


def consolidar_parquet():
    """Convierte el JSONL acumulado a Parquet. Llamar al final, o periódicamente si quieres."""
    if not os.path.exists(JSONL_PATH):
        logging.info("No hay checkpoint JSONL todavía, nada que consolidar.")
        return
    registros = []
    with open(JSONL_PATH, "r", encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if linea:
                registros.append(json.loads(linea))
    df = pd.DataFrame(registros)
    if not df.empty:
        df = df.drop_duplicates(subset=["url_original"])
        df.to_parquet(PARQUET_PATH, compression="snappy", index=False)
        logging.info(f"✔ Consolidado: {len(df)} registros únicos en {PARQUET_PATH}")


# ============================================================
# CDX API (por ventanas mensuales para respuestas manejables)
# ============================================================

def generar_ventanas_mensuales(fecha_inicio: str, fecha_fin: str):
    """Genera tuplas (YYYYMMDD, YYYYMMDD) por cada mes entre las dos fechas."""
    ini = date(int(fecha_inicio[:4]), int(fecha_inicio[4:6]), int(fecha_inicio[6:8]))
    fin = date(int(fecha_fin[:4]), int(fecha_fin[4:6]), int(fecha_fin[6:8]))

    actual = date(ini.year, ini.month, 1)
    while actual <= fin:
        ultimo_dia = monthrange(actual.year, actual.month)[1]
        inicio_mes = max(actual, ini)
        fin_mes = min(date(actual.year, actual.month, ultimo_dia), fin)
        yield inicio_mes.strftime("%Y%m%d"), fin_mes.strftime("%Y%m%d")
        if actual.month == 12:
            actual = date(actual.year + 1, 1, 1)
        else:
            actual = date(actual.year, actual.month + 1, 1)


async def consultar_cdx_async(client: httpx.AsyncClient, sem_cdx: asyncio.Semaphore,
                               dominio: str, desde: str, hasta: str, max_intentos: int = 3):
    """Consulta la API CDX para una ventana de fechas acotada.
    Retorna:
      - list  -> éxito (puede ser lista vacía si de verdad no hay capturas)
      - None  -> falló tras agotar los reintentos (para diferenciarlo de 'sin resultados')
    """
    url_cdx = "https://web.archive.org/cdx/search/cdx"
    params = {
        "url": dominio,
        "matchType": "domain",
        "from": desde,
        "to": hasta,
        "output": "json",
        "collapse": "urlkey",
        "filter": ["statuscode:200", "mimetype:text/html"],
        "fl": "timestamp,original",  # solo los campos que necesitamos -> respuesta más chica
        "limit": CDX_LIMIT_POR_VENTANA,
    }

    for intento in range(max_intentos):
        try:
            async with sem_cdx:
                resp = await client.get(url_cdx, params=params, timeout=CDX_TIMEOUT)
            if resp.status_code == 200:
                data = resp.json()
                if len(data) > 1:
                    return [{"timestamp": row[0], "original": row[1]} for row in data[1:]]
                return []
            elif resp.status_code == 429:
                espera = min(2 ** intento, 30)
                logging.info(f"  [CDX {desde}-{hasta}] 429 rate limit. Esperando {espera}s...")
                await asyncio.sleep(espera)
            elif resp.status_code == 504:
                # 504 = el servidor de Wayback se saturó calculando el índice para esta
                # ventana (típico en medios con MUCHO volumen, ej. Bio Bio). Reintentar
                # la misma ventana rara vez ayuda -> mejor cortar rápido y dejar que
                # obtener_capturas_adaptativo_async() la parta en tramos más chicos.
                logging.info(f"  [CDX {desde}-{hasta}] 504 (servidor saturado, intento {intento + 1}/{max_intentos}).")
                await asyncio.sleep(2)
            else:
                logging.info(f"  [CDX {desde}-{hasta}] Error {resp.status_code}. Reintentando...")
                await asyncio.sleep(3)
        except httpx.TimeoutException:
            logging.info(f"  [CDX {desde}-{hasta}] Timeout (intento {intento + 1}/{max_intentos}).")
            await asyncio.sleep(3)
        except Exception as e:
            logging.info(f"  [CDX {desde}-{hasta}] Error de conexión (intento {intento + 1}/{max_intentos}): {e}")
            await asyncio.sleep(3)

    return None  # falló de verdad tras agotar los reintentos a este nivel


MIN_DIAS_VENTANA = 3  # tramo mínimo antes de rendirse definitivamente en una sub-ventana


async def obtener_capturas_adaptativo_async(client: httpx.AsyncClient, sem_cdx: asyncio.Semaphore,
                                             dominio: str, desde: str, hasta: str) -> list:
    """Igual que consultar_cdx_async, pero si la ventana falla (504/timeout persistente),
    la parte automáticamente en dos mitades y reintenta cada una por separado.
    Sigue partiendo recursivamente hasta MIN_DIAS_VENTANA antes de rendirse en
    ese tramo puntual (sin afectar al resto del rango). Las dos mitades se
    consultan concurrentemente (el semáforo global ya evita que esto sature
    el servidor)."""
    resultado = await consultar_cdx_async(client, sem_cdx, dominio, desde, hasta)
    if resultado is not None:
        return resultado

    d_inicio = date(int(desde[:4]), int(desde[4:6]), int(desde[6:8]))
    d_fin = date(int(hasta[:4]), int(hasta[4:6]), int(hasta[6:8]))
    dias_totales = (d_fin - d_inicio).days + 1

    if dias_totales <= MIN_DIAS_VENTANA:
        logging.warning(f"  [CDX {desde}-{hasta}] ⚠ Se agotaron los reintentos incluso al tramo mínimo "
                         f"({MIN_DIAS_VENTANA} días). Se omite este tramo puntual (puedes re-ejecutar el "
                         f"script después para reintentarlo).")
        return []

    dias_primera_mitad = dias_totales // 2
    d_corte = d_inicio.fromordinal(d_inicio.toordinal() + dias_primera_mitad - 1)
    d_corte_siguiente = d_inicio.fromordinal(d_corte.toordinal() + 1)

    logging.info(f"  [CDX {desde}-{hasta}] Ventana pesada, dividiendo en dos tramos más chicos...")
    parte1, parte2 = await asyncio.gather(
        obtener_capturas_adaptativo_async(client, sem_cdx, dominio, desde, d_corte.strftime("%Y%m%d")),
        obtener_capturas_adaptativo_async(client, sem_cdx, dominio, d_corte_siguiente.strftime("%Y%m%d"), hasta),
    )
    return parte1 + parte2


# ============================================================
# EXTRACCIÓN DE ARTÍCULOS
# ============================================================

async def extraer_articulo_async(client: httpx.AsyncClient, sem_articulos: asyncio.Semaphore,
                                  url_original: str, timestamp: str):
    """Descarga la captura de Wayback y extrae texto/título/fecha con trafilatura.
    trafilatura.extract es síncrono/CPU-bound (parseo de HTML) -> se corre en
    un thread aparte (asyncio.to_thread) para no bloquear el event loop
    mientras otras descargas siguen en curso."""
    wayback_url = f"https://web.archive.org/web/{timestamp}/{url_original}"
    for intento in range(3):
        try:
            async with sem_articulos:
                resp = await client.get(wayback_url, timeout=ARTICLE_TIMEOUT)
            if resp.status_code == 429:
                await asyncio.sleep(2 ** intento)
                continue
            if resp.status_code != 200:
                return None
            datos_json = await asyncio.to_thread(
                trafilatura.extract, resp.text, output_format="json", include_comments=False
            )
            if not datos_json:
                return None
            datos = json.loads(datos_json)
            return {
                "titulo": datos.get("title", ""),
                "texto": datos.get("text", ""),
                "fecha": datos.get("date", ""),
                "wayback_url": wayback_url,
            }
        except Exception:
            await asyncio.sleep(2 ** intento)
    return None


async def procesar_url_async(client: httpx.AsyncClient, sem_articulos: asyncio.Semaphore,
                              medio: str, timestamp: str, url_original: str, contadores: dict) -> bool:
    """Extrae, filtra por DMCS+territorio, y guarda solo si la noticia es
    efectivamente sobre delincuencia ocurrida en Chile."""
    resultado = await extraer_articulo_async(client, sem_articulos, url_original, timestamp)
    contadores[medio]["procesadas"] += 1

    if not resultado:
        # Falla de red/descarga tras agotar reintentos: NO se marca como
        # intentada, para que se reintente en el próximo resume.
        return False

    # La descarga sí se completó (haya o no calzado DMCS después) -> se marca
    # como intentada para no repetir este trabajo en un futuro resume.
    await registrar_intentada(url_original)

    if not resultado["texto"] or len(resultado["texto"]) <= 200:
        return False

    es_dmcs, comunas_detectadas, terminos_detectados = es_noticia_dmcs_chile(
        resultado["titulo"], resultado["texto"]
    )
    if not es_dmcs:
        return False

    registro = {
        "medio": medio,
        "url_original": url_original,
        "timestamp": timestamp,
        **resultado,
        "comuna_detectada": comunas_detectadas,
        "terminos_dmcs_detectados": terminos_detectados,
    }
    await guardar_registro_async(registro)
    contadores[medio]["guardadas"] += 1
    return True


# ============================================================
# PRODUCTOR/CONSUMIDOR: 7 medios en paralelo, pool fijo de workers
# ============================================================

async def worker_articulos(client: httpx.AsyncClient, sem_articulos: asyncio.Semaphore,
                            cola: asyncio.Queue, contadores: dict):
    """Consume candidatas de la cola compartida hasta recibir el sentinel None."""
    while True:
        item = await cola.get()
        if item is None:
            cola.task_done()
            break
        medio, timestamp, url_original = item
        try:
            await procesar_url_async(client, sem_articulos, medio, timestamp, url_original, contadores)
        except Exception as e:
            logging.error(f"  Error procesando {url_original}: {e}")
        finally:
            cola.task_done()


async def productor_medio(medio: str, dominio: str, client: httpx.AsyncClient, sem_cdx: asyncio.Semaphore,
                           cola: asyncio.Queue, urls_manejadas: set, urls_encoladas: set,
                           contadores: dict, fecha_inicio: str, fecha_fin: str):
    """Recolecta candidatas de un medio ventana a ventana y las encola para
    los workers. Corre concurrentemente con las productoras de los otros 6
    medios -> la descarga de artículos de un medio puede empezar mientras
    otro medio todavía está consultando CDX."""
    logging.info(f"[{medio}] Recolectando URLs candidatas por ventana mensual...")
    contadores[medio] = {"candidatas": 0, "procesadas": 0, "guardadas": 0}

    try:
        for desde, hasta in generar_ventanas_mensuales(fecha_inicio, fecha_fin):
            capturas = await obtener_capturas_adaptativo_async(client, sem_cdx, dominio, desde, hasta)
            for c in capturas:
                url = c["original"]
                if url in urls_manejadas or url in urls_encoladas:
                    continue
                if not es_url_candidata_a_articulo(url):
                    continue
                urls_encoladas.add(url)
                contadores[medio]["candidatas"] += 1
                await cola.put((medio, c["timestamp"], url))
            await asyncio.sleep(DELAY_ENTRE_MESES)
    except Exception as e:
        logging.error(f"[{medio}] Error inesperado recolectando candidatas: {e}")

    logging.info(f"[{medio}] Terminó de encolar candidatas ({contadores[medio]['candidatas']} nuevas).")


# ============================================================
# ESTADO / PROGRESO (apto para monitorear sin terminal en primer plano)
# ============================================================

def _escribir_estado(contadores: dict, inicio_ts: float):
    ahora = time.time()
    transcurrido = max(ahora - inicio_ts, 1e-6)
    total_procesadas = sum(m["procesadas"] for m in contadores.values())
    total_guardadas = sum(m["guardadas"] for m in contadores.values())
    tasa = total_procesadas / transcurrido

    estado = {
        "actualizado": time.strftime("%Y-%m-%d %H:%M:%S"),
        "segundos_transcurridos": round(transcurrido, 1),
        "articulos_por_segundo": round(tasa, 3),
        "total_procesadas": total_procesadas,
        "total_guardadas": total_guardadas,
        "por_medio": contadores,
    }
    with open(ESTADO_PATH, "w", encoding="utf-8") as f:
        json.dump(estado, f, ensure_ascii=False, indent=2)

    resumen_medios = ", ".join(
        f"{medio}={c['guardadas']}/{c['procesadas']}" for medio, c in contadores.items()
    )
    logging.info(
        f"[progreso] {total_procesadas} procesadas, {total_guardadas} guardadas, "
        f"{tasa:.2f} art/s | {resumen_medios}"
    )


async def reportar_estado(contadores: dict, inicio_ts: float, detener_evento: asyncio.Event):
    while not detener_evento.is_set():
        await asyncio.sleep(ESTADO_INTERVALO_SEG)
        _escribir_estado(contadores, inicio_ts)


# ============================================================
# ORQUESTADOR PRINCIPAL
# ============================================================

async def ejecutar_pipeline():
    medios = MEDIOS_PRUEBA if MODO_PRUEBA else MEDIOS
    fecha_inicio = FECHA_INICIO_PRUEBA if MODO_PRUEBA else FECHA_INICIO
    fecha_fin = FECHA_FIN_PRUEBA if MODO_PRUEBA else FECHA_FIN

    if MODO_PRUEBA:
        logging.info("=== MODO_PRUEBA activo: 1 medio, 1 mes. Cambia MODO_PRUEBA=False cuando valides. ===")

    logging.info("=== INICIANDO PIPELINE DE SCRAPING HISTÓRICO (async, 7 medios en paralelo) ===")
    urls_manejadas = cargar_progreso_existente()
    logging.info(f"Progreso previo: {len(urls_manejadas)} URLs ya manejadas (guardadas o intentadas).")

    urls_encoladas = set()
    contadores = {}
    cola = asyncio.Queue(maxsize=COLA_MAXSIZE)
    inicio_ts = time.time()
    detener_evento = asyncio.Event()

    headers = {"User-Agent": "Mozilla/5.0 (compatible; MonitorSeguridadUFT/1.0)"}
    limits = httpx.Limits(max_connections=HTTP_MAX_CONNECTIONS, max_keepalive_connections=HTTP_MAX_CONNECTIONS)

    async with httpx.AsyncClient(headers=headers, limits=limits, follow_redirects=True) as client:
        sem_cdx = asyncio.Semaphore(SEM_CDX_MAX)
        sem_articulos = asyncio.Semaphore(SEM_ARTICULOS_MAX)

        workers = [
            asyncio.create_task(worker_articulos(client, sem_articulos, cola, contadores))
            for _ in range(SEM_ARTICULOS_MAX)
        ]
        reportero = asyncio.create_task(reportar_estado(contadores, inicio_ts, detener_evento))

        productores = [
            productor_medio(medio, dominio, client, sem_cdx, cola, urls_manejadas, urls_encoladas,
                             contadores, fecha_inicio, fecha_fin)
            for medio, dominio in medios.items()
        ]
        await asyncio.gather(*productores)

        # Todas las productoras terminaron de encolar -> avisar a los workers que corten.
        for _ in workers:
            await cola.put(None)
        await cola.join()
        await asyncio.gather(*workers)

        detener_evento.set()
        reportero.cancel()
        try:
            await reportero
        except asyncio.CancelledError:
            pass

    _escribir_estado(contadores, inicio_ts)  # snapshot final

    for medio in medios:
        c = contadores.get(medio, {"candidatas": 0, "procesadas": 0, "guardadas": 0})
        logging.info(f"[{medio}] ✔ {c['guardadas']} artículos DMCS nuevos guardados "
                     f"(de {c['procesadas']} procesadas, {c['candidatas']} candidatas).")

    logging.info("=== PIPELINE FINALIZADO. Consolidando a Parquet... ===")
    consolidar_parquet()


if __name__ == "__main__":
    configurar_logging()
    asyncio.run(ejecutar_pipeline())
