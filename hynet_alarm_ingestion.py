"""
Ingesta HYNET y generacion de alarmas para HYBRAIN.

Flujo de una ejecucion real, de arriba hacia abajo:
1. main lee los argumentos. Con --loop espera la siguiente cita :01, :16, :31 o :46.
2. run_once abre la memoria output/alarm_state.json y lee el token con load_api_token.
3. load_sites toma los 16 sitios de SITIOS.xlsx.
4. check_hynet_connection prueba el API. fetch_site_telemetry baja cada /ts/{ps_id}.
5. process_new_samples recorre solo los puntos nuevos de cada sitio.
6. Cada punto pasa por las 12 reglas. advance_alarm_episode mueve el estado:
   idle, observando, confirmada, levantada o normal.
7. La confirmacion agrega una linea en alarmas/alarms_YYYY.jsonl y tambien
   intenta POST a HYBRAIN (HYBRAIN_URL). Al volver a normal, esa misma linea
   pasa a status=normal y requiere_ot=false; tras 15 min se borra del JSONL.
8. Alarmas con ventana horaria: fuera de ventana no se cierra ni se abre OT nueva.
9. save_state guarda la memoria para que el siguiente ciclo no repita la alarma.

El token no vive en este archivo. load_api_token lo toma de la variable
HYNET_API_TOKEN o, si no existe, de la linea HYNET_API_TOKEN en el .env vecino.
build_headers lo pone en Authorization: Token <valor> para todas las consultas.
HYBRAIN_URL sale de entorno o .env; si falla el POST, el ciclo sigue.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import pandas as pd
import requests
from requests import Response
from requests.exceptions import RequestException, Timeout


LOGGER = logging.getLogger("hynet_alarm_ingestion")

# =============================================================================
# CONFIGURACION GENERAL
# =============================================================================
# BASE_URL apunta al API de Stellar/HYNET.
BASE_URL = "https://api.stellar.newsunroad.com/api/v0"
LOCAL_TIMEZONE_OFFSET = timezone(timedelta(hours=-5))

# Zona horaria por pais. Se usa para evaluar ventanas horarias segun la hora
# local real del sitio, por ejemplo ventana solar o ventana de descarga.
COUNTRY_TIMEZONE_OFFSETS = {
    "CO": timezone(timedelta(hours=-5)),
    "GT": timezone(timedelta(hours=-6)),
    "HN": timezone(timedelta(hours=-6)),
}

DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_SITES_FILE = DEFAULT_PROJECT_ROOT / "SITIOS.xlsx"
DEFAULT_OUTPUT_DIR = DEFAULT_PROJECT_ROOT / "output"
DEFAULT_ALARMS_DIR = DEFAULT_PROJECT_ROOT / "alarmas"
DEFAULT_LOGS_DIR = DEFAULT_PROJECT_ROOT / "logs"
# False = solo terminal; no escribe logs/run_*.log. Volver a True para reactivar.
ENABLE_FILE_LOGS = True
# Archivo local, al lado de este script. No se imprime ni se copia al JSON.
TOKEN_FILE = DEFAULT_PROJECT_ROOT / ".env"
DEFAULT_HYBRAIN_URL = "http://10.55.150.174:8000/api/v1/alarmas/alerta"
HYBRAIN_POST_TIMEOUT_SECONDS = 30

# Variables que se solicitan a HYNET en cada consulta /ts/{ps_id}.
# Si un sitio no tiene alguna variable, HYNET simplemente no la retorna.
HYNET_PARAMS = [
    "loadPower",
    "acLoadPower",
    "dcLoadPower",
    "solarChargerPower",
    "inverterArrayPower",
    "generatorRuntime",
    "generatorPower",
    "gridPower",
    "batteryStateOfCharge",
    "batteryStateOfChargeMin",
    "batteryStateOfChargeMax",
    "batteryVoltage",
    "batteryCurrent",
    "*:inverterLoadPower",
    "*:solarChargerPower",
    "edgeOfflineAlarm",
]


# =============================================================================
# CATALOGO DE ALARMAS DE NEGOCIO
# =============================================================================
# Alarmas activas del piloto: ALM-ENER-01 a ALM-ENER-12.
ALARM_CATALOG: Dict[str, Dict[str, Any]] = {
    "ALM-ENER-01": {
        "name": "Off-grid de noche, bateria sin entregar",
        "default_severity": "critical",
        "description": "Off-grid, de 17:00 a 08:00, en linea, con carga mayor de 0.05 kW, solar que no cubre esa carga y batteryCurrent en 0 o positivo. El SOC no abre esta alarma.",
    },
    "ALM-ENER-02": {
        "name": "Off-grid sin produccion solar en ventana solar",
        "default_severity": "critical",
        "description": "Sitio off-grid, de dia y con comunicacion, sin produccion solar, y con SOC en 1% o menos o carga entre 0 y 0.05 kW. En CUN7042 el cero de carga solo cuenta de 05:00 a 16:00 y el dia solar empieza a las 05:00. En CUN7009 el dia solar empieza a las 05:00.",
    },
    "ALM-ENER-03": {
        "name": "Off-grid con solar y sin servicio en ventana solar",
        "default_severity": "critical",
        "description": "Sitio off-grid, de dia, con comunicacion y solar produciendo, pero con SOC en 1% o menos o carga entre 0 y 0.05 kW. En CUN7042 el cero de carga solo cuenta de 05:00 a 16:00 y el dia solar empieza a las 05:00. En CUN7009 el dia solar empieza a las 05:00.",
    },
    "ALM-ENER-04": {
        "name": "On-grid con carga caida y comunicacion activa",
        "default_severity": "critical",
        "description": "Sitio on-grid, con comunicacion, y loadPower entre 0 y 0.05 kW. Un negativo no abre. La red en cero y el SOC no abren esta alarma. El cero de carga cuenta a cualquier hora, salvo el horario propio de un sitio.",
    },
    "ALM-ENER-05": {
        "name": "Generador no entrega potencia cuando debe respaldar",
        "default_severity": "critical",
        "description": "Solo en sitios con generador. En linea, carga entre 0 y 0.05 kW, solar en 0.05 kW o menos, gridPower entre 0 y 0.05 kW, bateria sin descargar y generatorPower en 0. Un valor mayor que 0 es generador encendido y no abre.",
    },
    "ALM-ENER-06": {
        "name": "Carga caida con comunicacion activa",
        "default_severity": "critical",
        "description": "Sitio off-grid, con comunicacion, y loadPower entre 0 y 0.05 kW. Un negativo no cuenta, salvo en Los Tres Pinos de 09:00 a 17:00. No exige SOC en 1%. En CUN7042 el cero solo cuenta de 05:00 a 16:00. En CUN7009 el cero cuenta de 05:00 a 01:00. En GUI7016 el cero cuenta de 05:00 a 15:00. En Los Tres Pinos el cero cuenta de 09:00 a 17:00.",
    },
    "ALM-ENER-07": {
        "name": "Comunicacion perdida",
        "default_severity": "critical",
        "description": "edgeOfflineAlarm en 1 durante 30 minutos. No exige el SOC del ultimo dato en linea.",
    },
    "ALM-ENER-08": {
        "name": "Bateria sin entregar con carga presente",
        "default_severity": "critical",
        "description": (
            "Off-grid de dia: carga > 0.05 kW, solar que no cubre, sin red/gen y batteryCurrent >= 0. "
            "En CUN7009 y Los Tres Pinos solo si solar <= 0.05 kW (solar < carga con produccion es normal). "
            "On-grid: no abre solo porque solar < carga. Solo si carga viva, solar <= 0.05 kW, "
            "gridPower entre 0 y 0.05 kW, generador ausente o en 0, e I ≈ 0 (no cuenta corriente de carga). "
            "De noche en off-grid la misma familia es A01."
        ),
    },
    "ALM-ENER-09": {
        "name": "Generador entrega y el sitio sigue sin servicio",
        "default_severity": "critical",
        "description": "Hay comunicacion, generatorPower es mayor que 0 y la carga esta entre 0 y 0.05 kW. Un valor de 0.10 kW ya cuenta como generador entregando.",
    },
    "ALM-ENER-10": {
        "name": "On-grid sin red ni solar y sin respaldo",
        "default_severity": "critical",
        "description": "On-grid en linea, carga entre 0 y 0.05 kW, solar en 0.05 kW o menos, gridPower entre 0 y 0.05 kW y bateria sin descargar. Si el generador entrega mas de 0 kW, no abre. Un gridPower vacio no entra.",
    },
    "ALM-ENER-11": {
        "name": "En linea con mediciones faltantes",
        "default_severity": "critical",
        "description": "El sitio sigue en linea y falta al menos un dato que deberia llegar en esa hora. Off-grid: carga, SOC o solar. On-grid: carga, SOC o red. El texto nombra solo lo que vino vacio. Un cero no cuenta como vacio. Si edgeOfflineAlarm esta en 1, esta alarma no entra.",
    },
    "ALM-ENER-12": {
        "name": "Full solar con SOC bajo antes de la noche",
        "default_severity": "major",
        "description": "Predictiva. Solo CUN7009 y GUI7016. De 15:00 a 19:00 hora del sitio, en linea, con batteryStateOfCharge en 1% o menos. Avisa que la bateria no cargo lo suficiente para aguantar la noche y madrugada. Un SOC vacio no abre: eso es A11. CUN7042, BOY7022 y MAG7002 no entran. Severidad MAJOR frente a CRITICAL de A01-A11.",
    },
}

# Codigo corto que viaja en el JSON como tipo_alarma. El texto largo queda en detalle.
ALARM_TYPE_CODES: Dict[str, str] = {
    "ALM-ENER-01": "OFFGRID_NIGHT_BATTERY_NOT_DELIVERING",
    "ALM-ENER-02": "OFFGRID_NO_SOLAR",
    "ALM-ENER-03": "OFFGRID_SOLAR_NO_SERVICE",
    "ALM-ENER-04": "ONGRID_LOAD_DOWN",
    "ALM-ENER-05": "GENERATOR_NOT_BACKING",
    "ALM-ENER-06": "OFFGRID_LOAD_DOWN",
    "ALM-ENER-07": "COMM_LOST",
    "ALM-ENER-08": "BATTERY_NOT_DELIVERING",
    "ALM-ENER-09": "GENERATOR_DELIVERS_NO_SERVICE",
    "ALM-ENER-10": "ONGRID_NO_BACKUP",
    "ALM-ENER-11": "ONLINE_MISSING_DATA",
    "ALM-ENER-12": "OFFGRID_LOW_SOC_PRE_NIGHT",
}


# =============================================================================
# CATALOGO DE SENALES TECNICAS
# =============================================================================
# Las senales SIG-* NO son alarmas finales. Son condiciones derivadas desde la
# telemetria y sirven como evidencia para construir una alarma deductiva.
SIGNAL_CATALOG: Dict[str, str] = {
    "SIG-COMM-OFFLINE": "edgeOfflineAlarm activo de forma persistente.",
    "SIG-NO-TELEMETRY": "HYNET no retorno registros para la ventana evaluada.",
    "SIG-LOAD-ZERO": "loadPower esta en cero o casi cero de forma persistente.",
    "SIG-SOC-CRITICAL": "batteryStateOfCharge esta por debajo del umbral critico.",
    "SIG-SOC-EXTREME": "batteryStateOfCharge esta por debajo del umbral extremo del caso off-grid.",
    "SIG-DISCHARGE-WINDOW": "La hora local esta dentro de la ventana de descarga solar.",
    "SIG-SOLAR-WINDOW": "La hora local esta dentro de la ventana esperada de generacion solar.",
    "SIG-SITE-DOWN": "Hay evidencia de caida por carga ausente o perdida de comunicacion.",
}


# =============================================================================
# UMBRALES Y VENTANAS HORARIAS
# =============================================================================
# Estos valores controlan la logica del ensayo. Deben validarse con NOC e
# Ingenieria antes de pasar a una regla oficial.
DEFAULT_THRESHOLDS: Dict[str, Any] = {
    "persistence_minutes": 30,
    "sample_minutes": 15,
    "soc_critical_pct": 20.0,
    "soc_extreme_pct": 1.0,
    "soc_attention_pct": 40.0,
    "load_zero_kw": 0.05,
    "solar_min_kw": 0.05,
    "soc_full_pct": 95.0,
    "grid_min_kw": 0.05,
    "generator_min_kw": 0.10,
    "battery_current_idle_a": 1.0,
    "battery_voltage_min": 44.0,
    "battery_voltage_max": 58.0,
    "solar_window_start_hour": 8,
    "solar_window_end_hour": 17,
    "discharge_window_start_hour": 17,
    "discharge_window_end_hour": 8,
    "a12_window_start_hour": 15,
    "a12_window_end_hour": 19,
}


@dataclass(frozen=True)
class Site:
    """Representa un sitio piloto con los datos minimos para consultar HYNET."""

    ps_id: str
    hyforce_code: str
    official_name: str
    country: str
    topology: str
    operational_topology: str = ""


def local_now() -> datetime:
    """Retorna la hora local base usada para logs y nombres de archivos."""
    return datetime.now(tz=LOCAL_TIMEZONE_OFFSET)


def site_timezone(country: str) -> timezone:
    """Obtiene la zona horaria local segun el pais del sitio."""
    return COUNTRY_TIMEZONE_OFFSETS.get(str(country).upper().strip(), LOCAL_TIMEZONE_OFFSET)


def to_hynet_utc(value: datetime) -> str:
    """Convierte una fecha local a formato UTC requerido por el API de HYNET."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_local_iso(value: Any) -> str:
    """Convierte un timestamp UTC al timezone local base del proceso."""
    ts = pd.to_datetime(value, utc=True)
    return ts.tz_convert(LOCAL_TIMEZONE_OFFSET).isoformat()


def to_site_local_iso(value: Any, site: Site) -> str:
    """Convierte un timestamp UTC a la hora local del pais del sitio."""
    ts = pd.to_datetime(value, utc=True)
    return ts.tz_convert(site_timezone(site.country)).isoformat()


def is_hour_in_window(hour: int, start_hour: int, end_hour: int) -> bool:
    """Evalua si una hora esta dentro de una ventana; soporta cruces de medianoche."""
    if start_hour < end_hour:
        return start_hour <= hour < end_hour
    return hour >= start_hour or hour < end_hour


def is_solar_window(value: Any, site: Site, thresholds: Dict[str, Any]) -> bool:
    """Indica si el timestamp cae en la ventana de generacion solar."""
    ts = pd.to_datetime(value, utc=True).tz_convert(site_timezone(site.country))
    return is_hour_in_window(
        hour=ts.hour,
        start_hour=site_solar_start_hour(site, thresholds),
        end_hour=site_solar_end_hour(site, thresholds),
    )


def is_discharge_window(value: Any, site: Site, thresholds: Dict[str, Any]) -> bool:
    """Indica si el timestamp cae en la ventana de descarga del sistema solar."""
    ts = pd.to_datetime(value, utc=True).tz_convert(site_timezone(site.country))
    return is_hour_in_window(
        hour=ts.hour,
        start_hour=thresholds["discharge_window_start_hour"],
        end_hour=thresholds["discharge_window_end_hour"],
    )


def safe_float(value: Any) -> Optional[float]:
    """Normaliza valores numericos para snapshots JSON; evita romper por nulos."""
    if value is None or pd.isna(value):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load_sites(path: Path) -> List[Site]:
    """Lee SITIOS.xlsx y crea la lista de sitios piloto a consultar."""
    df = pd.read_excel(path)
    required = ["Identificador hynet (ps_id)", "Código Hyforce", "Nombre Oficial", "País"]
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"Columnas faltantes en {path}: {missing}")

    topology_col = "Topologia" if "Topologia" in df.columns else None
    operational_col = "Topología Operativa" if "Topología Operativa" in df.columns else None
    sites: List[Site] = []
    for _, row in df.iterrows():
        ps_id = str(row["Identificador hynet (ps_id)"]).strip()
        if not ps_id or ps_id.lower() == "nan":
            continue
        operational = ""
        if operational_col:
            operational = str(row[operational_col]).strip()
            if operational.lower() == "nan":
                operational = ""
        sites.append(
            Site(
                ps_id=ps_id,
                hyforce_code=str(row["Código Hyforce"]).strip(),
                official_name=str(row["Nombre Oficial"]).strip(),
                country=str(row["País"]).strip(),
                topology=str(row[topology_col]).strip() if topology_col else "PENDIENTE_VALIDACION",
                operational_topology=operational,
            )
        )
    return sites


def build_headers(api_token: str) -> Dict[str, str]:
    """Arma el header Authorization que HYNET exige en /sites y en /ts/{ps_id}."""
    return {
        "Authorization": f"Token {api_token}",
        "Accept": "application/json",
    }


def load_env_value(key: str, default: str = "") -> str:
    """Lee una clave desde el entorno o, si falta, desde el archivo .env local."""
    env_value = os.getenv(key)
    if env_value and env_value.strip():
        return env_value.strip()
    if not TOKEN_FILE.exists():
        return default
    for line in TOKEN_FILE.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        file_key, value = stripped.split("=", 1)
        if file_key.strip() == key:
            return value.strip().strip('"').strip("'") or default
    return default


def load_api_token() -> str:
    """
    Devuelve el token que autoriza las consultas a HYNET.

    Primero mira la variable de entorno HYNET_API_TOKEN. Si no esta definida,
    abre .env y busca la linea HYNET_API_TOKEN=... El valor no se escribe en
    logs ni en los JSON de alarma. run_once lo pasa a build_headers.
    """
    return load_env_value("HYNET_API_TOKEN", "")


def load_hybrain_url() -> str:
    """URL del POST de alarmas a HYBRAIN. Por defecto apunta al host ZeroTier local."""
    return load_env_value("HYBRAIN_URL", DEFAULT_HYBRAIN_URL)


def alarm_severity_for_hybrain(alarm_id: str) -> str:
    """A01-A11 son CRITICAL (falla operativa). A12 predictiva va como MAJOR."""
    if alarm_id == "ALM-ENER-12":
        return "MAJOR"
    return "CRITICAL"


def build_hybrain_payload(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Arma el JSON que se envia a HYBRAIN.

    Parte del evento local y agrega severidad en mayusculas y topologia con tilde.
    No incluye equipo. Campos extra (ps_id, status, etc.) viajan para 'Otros datos'.
    """
    payload = dict(event)
    topology = payload.pop("topologia", None)
    if topology is not None:
        payload["topología"] = topology
    alarm_id = str(payload.get("alarm_id") or "")
    payload["severidad"] = alarm_severity_for_hybrain(alarm_id)
    payload.pop("equipo", None)
    return payload


def post_alarm_to_hybrain(event: Dict[str, Any], hybrain_url: str) -> bool:
    """
    Envia una alarma confirmada a HYBRAIN.

    Usa timeout de 30 segundos. Cualquier error de red o HTTP se registra y
    no interrumpe el ciclo de ingesta.
    """
    if not hybrain_url:
        LOGGER.warning("HYBRAIN_URL vacia: se omite el POST de %s", event.get("evento_id"))
        return False
    payload = build_hybrain_payload(event)
    try:
        response = requests.post(
            hybrain_url,
            json=payload,
            headers={"Accept": "application/json", "Content-Type": "application/json"},
            timeout=HYBRAIN_POST_TIMEOUT_SECONDS,
        )
        if 200 <= response.status_code < 300:
            LOGGER.info(
                "HYBRAIN OK | evento=%s | http=%s",
                event.get("evento_id"),
                response.status_code,
            )
            return True
        LOGGER.warning(
            "HYBRAIN rechazo | evento=%s | http=%s | body=%s",
            event.get("evento_id"),
            response.status_code,
            (response.text or "")[:300],
        )
        return False
    except (Timeout, RequestException) as exc:
        LOGGER.warning(
            "HYBRAIN no disponible | evento=%s | error=%s",
            event.get("evento_id"),
            exc,
        )
        return False
    except Exception as exc:
        LOGGER.warning(
            "HYBRAIN error inesperado | evento=%s | error=%s",
            event.get("evento_id"),
            exc,
        )
        return False


def setup_logging() -> Path:
    """Muestra el ciclo en la terminal. Si ENABLE_FILE_LOGS, tambien escribe logs/run_*.log."""
    LOGGER.setLevel(logging.INFO)
    LOGGER.handlers.clear()
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    LOGGER.addHandler(console_handler)

    if not ENABLE_FILE_LOGS:
        return Path("(logs en archivo suspendidos)")

    DEFAULT_LOGS_DIR.mkdir(parents=True, exist_ok=True)
    log_path = DEFAULT_LOGS_DIR / f"run_{local_now().strftime('%Y%m%d_%H%M%S')}.log"
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    LOGGER.addHandler(file_handler)
    return log_path


def check_hynet_connection(headers: Dict[str, str]) -> int:
    """Valida conexion consultando el directorio /sites de HYNET."""
    response = request_with_retries(f"{BASE_URL}/sites", headers=headers, params={})
    sites = response.json().get("data", [])
    return len(sites)


def request_with_retries(
    url: str,
    headers: Dict[str, str],
    params: Dict[str, Any],
    retries: int = 3,
    timeout_seconds: int = 25,
    pause_seconds: float = 2.0,
) -> Response:
    """Ejecuta requests GET con reintentos para reducir fallas temporales."""
    last_error: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, headers=headers, params=params, timeout=timeout_seconds)
            if response.status_code == 200:
                return response
            last_error = RuntimeError(f"HTTP {response.status_code}: {response.text[:200]}")
        except (Timeout, RequestException) as exc:
            last_error = exc

        if attempt < retries:
            time.sleep(pause_seconds)

    raise RuntimeError(f"No fue posible consultar {url}: {last_error}")


def fetch_site_telemetry(
    site: Site,
    headers: Dict[str, str],
    start_local: datetime,
    end_local: datetime,
    sample_minutes: int,
) -> pd.DataFrame:
    """Consulta telemetria HYNET de un sitio para una ventana de tiempo."""
    params = {
        "params": ",".join(HYNET_PARAMS),
        "start": to_hynet_utc(start_local),
        "end": to_hynet_utc(end_local),
        "binDuration": f"{sample_minutes}-min",
    }
    response = request_with_retries(f"{BASE_URL}/ts/{site.ps_id}", headers=headers, params=params)
    payload = response.json().get("data", [])
    time_series = payload[0].get("timeSeries", []) if payload else []

    if not time_series:
        return pd.DataFrame()

    df = pd.DataFrame(time_series)
    df["ps_id"] = site.ps_id
    df["site_code"] = site.hyforce_code
    df["site_name"] = site.official_name
    df["country"] = site.country
    df["time"] = pd.to_datetime(df["time"], utc=True)
    df = df.sort_values("time")
    return df


def latest_snapshot(records: pd.DataFrame) -> Dict[str, Any]:
    """Toma el ultimo registro de telemetria y lo prepara para el JSON."""
    if records.empty:
        return {}

    row = records.sort_values("time").iloc[-1]
    snapshot: Dict[str, Any] = {}
    for param in HYNET_PARAMS:
        if param.startswith("*:"):
            continue
        snapshot[param] = safe_float(row[param]) if param in row else None
    return snapshot


def published_topology(site: Site) -> str:
    """Topologia operativa del Excel. Si no viene, usa la familia ON-GRID u OFF-GRID."""
    if site.operational_topology:
        return site.operational_topology
    return site.topology


def published_telemetry(snapshot: Dict[str, Any]) -> Dict[str, Any]:
    """Telemetria del JSON. Conserva el valor medido y agrega red y generador como si o no."""
    row = pd.Series(snapshot)
    grid = safe_float(snapshot.get("gridPower"))
    generator = safe_float(snapshot.get("generatorPower"))
    offline = safe_float(snapshot.get("edgeOfflineAlarm"))
    grid_min = DEFAULT_THRESHOLDS["grid_min_kw"]
    return {
        "load_kw": safe_float(snapshot.get("loadPower")),
        "battery_soc": safe_float(snapshot.get("batteryStateOfCharge")),
        "battery_voltage": safe_float(snapshot.get("batteryVoltage")),
        "battery_current": safe_float(snapshot.get("batteryCurrent")),
        "solar_kw": solar_kw(row),
        "grid_kw": grid,
        "grid_present": True if grid is not None and (grid < 0 or grid > grid_min) else None,
        "generator_kw": generator,
        "generator_running": True if generator is not None and generator > 0 else None,
        "edge_offline": offline == 1,
    }


def snapshot_from_published(event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Recupera una fila de telemetria desde el JSON nuevo o desde el formato anterior."""
    if event.get("telemetry_snapshot"):
        return event["telemetry_snapshot"]
    telemetria = event.get("telemetria") or {}
    if not telemetria:
        return None
    return {
        "loadPower": telemetria.get("load_kw"),
        "batteryStateOfCharge": telemetria.get("battery_soc"),
        "batteryVoltage": telemetria.get("battery_voltage"),
        "batteryCurrent": telemetria.get("battery_current"),
        "solarChargerPower": telemetria.get("solar_kw"),
        "gridPower": telemetria.get("grid_kw"),
        "generatorPower": telemetria.get("generator_kw"),
        "edgeOfflineAlarm": 1.0 if telemetria.get("edge_offline") else 0.0,
    }


def make_alarm_event(
    site: Site,
    alarm_id: str,
    timestamp: str,
    telemetry_snapshot: Dict[str, Any],
    rule_evaluation: Dict[str, Any],
    status: str = "confirmed",
) -> Dict[str, Any]:
    """Arma el JSON publicado. sitio_codigo y tipo_alarma van primero."""
    started_at = rule_evaluation.get("started_at") or timestamp
    if alarm_id == "ALM-ENER-11":
        detalle = ALARM_CATALOG[alarm_id]["name"]
    else:
        # describe_alarm ya arma la frase de contexto; no se concatena de nuevo.
        title, _comparison = describe_alarm(
            alarm_id,
            pd.Series(telemetry_snapshot) if telemetry_snapshot else None,
            None,
            site,
        )
        detalle = title
    return {
        "sitio_codigo": site.hyforce_code,
        "tipo_alarma": ALARM_TYPE_CODES.get(alarm_id, alarm_id),
        "pais": site.country,
        "requiere_ot": True,
        "detalle": detalle,
        "timestamp": timestamp,
        "evento_id": f"{site.hyforce_code}-{alarm_id}-{started_at}",
        "topologia": published_topology(site),
        "telemetria": published_telemetry(telemetry_snapshot),
        "ps_id": site.ps_id,
        "site_name": site.official_name,
        "alarm_id": alarm_id,
        "status": status,
        "started_at": started_at,
        "confirmed_at": rule_evaluation.get("confirmed_at") or timestamp,
        "cleared_at": None,
    }


def to_utc_datetime(value: Any) -> datetime:
    """Normaliza cualquier timestamp a datetime UTC."""
    return pd.to_datetime(value, utc=True).to_pydatetime()


def empty_episode() -> Dict[str, Any]:
    """Estado inicial: no hay evaluacion abierta ni alarma notificada."""
    return {
        "status": "idle",
        "started_at": None,
        "last_seen_at": None,
        "notified": False,
    }


def load_state(path: Path) -> Dict[str, Any]:
    """Carga la memoria entre ciclos. Si no existe, empieza vacia."""
    if not path.exists():
        return {"sites": {}}
    return json.loads(path.read_text(encoding="utf-8"))


def save_state(path: Path, state: Dict[str, Any]) -> None:
    """Guarda la memoria de evaluaciones para el siguiente ciclo de 15 minutos."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


ACTIVE_ALARMS = (
    "ALM-ENER-01",
    "ALM-ENER-02",
    "ALM-ENER-03",
    "ALM-ENER-04",
    "ALM-ENER-05",
    "ALM-ENER-06",
    "ALM-ENER-07",
    "ALM-ENER-08",
    "ALM-ENER-09",
    "ALM-ENER-10",
    "ALM-ENER-11",
    "ALM-ENER-12",
)


def site_memory(state: Dict[str, Any], ps_id: str) -> Dict[str, Any]:
    """Obtiene o crea la memoria de un sitio, con un seguimiento por alarma."""
    sites = state.setdefault("sites", {})
    if ps_id not in sites:
        sites[ps_id] = {
            "last_processed_time": None,
            "recent_points": [],
            "episodes": {},
        }
    memory = sites[ps_id]
    memory.setdefault("recent_points", [])
    episodes = memory.setdefault("episodes", {})
    legacy_episode = memory.pop("episode", None)
    if legacy_episode and "ALM-ENER-01" not in episodes:
        episodes["ALM-ENER-01"] = legacy_episode
    for alarm_id in ACTIVE_ALARMS:
        episodes.setdefault(alarm_id, empty_episode())
    return memory


def solar_kw(row: pd.Series) -> Optional[float]:
    """Produccion solar del punto. Primero el cargador; si no existe, el arreglo inversor."""
    if "solarChargerPower" in row.index:
        solar = safe_float(row["solarChargerPower"])
        if solar is not None:
            return solar
    if "inverterArrayPower" in row.index:
        return safe_float(row["inverterArrayPower"])
    return None


# Cada funcion point_* responde solo si UN punto de 15 minutos es critico.
# No confirma la alarma. La confirmacion a los 30 minutos la hace advance_alarm_episode.
# 01 off-grid de noche, bateria sin entregar. 02 dia sin solar. 03 dia con solar y sin servicio.
# 04 on-grid con carga en cero. 05 generador sin entrega. 06 off-grid con carga en cero.
# 07 sitio sin comunicacion. 08 bateria sin entregar de dia o en on-grid.
# 09 generador entregando y sitio caido. 10 sin entrega de red, sin solar y sin respaldo.
# 11 dato esperado vacio. 12 SOC bajo 15:00-19:00 en CUN7009/GUI7016 (predictiva).
def battery_should_be_delivering(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Hay carga, el solar no la cubre y ni la red ni el generador estan entregando."""
    if row_is_offline(row):
        return False
    load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
    if load is None or load <= thresholds["load_zero_kw"]:
        return False
    solar = solar_kw(row)
    if solar is None or solar > load:
        return False
    grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
    if site_is_on_grid(site) and grid is None:
        return False
    if power_is_delivering(grid, thresholds["grid_min_kw"]):
        return False
    generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
    if generator is not None and generator > 0:
        return False
    current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
    if current is None:
        return False
    return current >= 0


def point_is_critical(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-01.

    Off-grid, de 17:00 a 08:00, con carga presente y la bateria sin descargar.
    De dia, o en on-grid, esta misma condicion es A08.
    """
    if str(site.topology).upper().strip() != "OFF-GRID":
        return False
    if not is_discharge_window(row["time"], site, thresholds):
        return False
    return battery_should_be_delivering(site, row, thresholds)


def power_is_delivering(value: Optional[float], minimum: float) -> bool:
    """Hay potencia saliendo. Un negativo en la red es exportacion y tambien cuenta."""
    return value is not None and (value < 0 or value > minimum)


def battery_current_is_idle(row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Corriente de bateria cerca de 0 A. Una corriente positiva alta es carga, no falla de entrega."""
    current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
    if current is None:
        return False
    return abs(current) <= thresholds["battery_current_idle_a"]


def point_a08_on_grid(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    A08 en on-grid: no basta solar < carga.

    Carga viva + solar casi en cero + red sin entrega + gen ausente/en 0 + I ≈ 0.
    """
    if row_is_offline(row):
        return False
    load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
    if load is None or load <= thresholds["load_zero_kw"]:
        return False
    solar = solar_kw(row)
    if solar is None or solar > thresholds["solar_min_kw"]:
        return False
    grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
    if grid is None:
        return False
    if power_is_delivering(grid, thresholds["grid_min_kw"]):
        return False
    if grid < 0 or grid > thresholds["grid_min_kw"]:
        return False
    generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
    if generator is not None and generator > 0:
        return False
    return battery_current_is_idle(row, thresholds)


def point_soc_critical_online(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-08.

    Off-grid de dia: bateria no descarga y el solar no cubre la carga.
    CUN7009 y Los Tres Pinos: solo si solar <= 0.05 kW.
    On-grid: solo si solar <= 0.05, red sin entrega, gen en 0/ausente e I ≈ 0.
    No corre de noche en off-grid: esa hora es A01.
    """
    if str(site.topology).upper().strip() == "OFF-GRID" and is_discharge_window(row["time"], site, thresholds):
        return False
    if site_is_on_grid(site):
        return point_a08_on_grid(site, row, thresholds)
    if site_a08_requires_near_zero_solar(site):
        solar = solar_kw(row)
        if solar is None or solar > thresholds["solar_min_kw"]:
            return False
    return battery_should_be_delivering(site, row, thresholds)


def load_is_collapsed(row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Carga entre 0 y 0.05 kW. Un negativo es medicion invalida, no un sitio caido."""
    load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
    return load is not None and 0 <= load <= thresholds["load_zero_kw"]


def soc_is_extreme(row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """La bateria ya no alcanza para sostener el sitio."""
    soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
    return soc is not None and soc <= thresholds["soc_extreme_pct"]


def service_is_down(row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """El sitio dejo de entregar carga. El SOC en 1% o menos no cuenta como caida."""
    return load_is_collapsed(row, thresholds)


def grid_is_absent(row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """La potencia de red en cero no demuestra que la red este ausente."""
    return False


def site_lost_service(row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """La carga quedo entre 0 y 0.05 kW, o el controlador dejo de comunicar."""
    offline = safe_float(row["edgeOfflineAlarm"]) if "edgeOfflineAlarm" in row.index else 0.0
    if offline == 1:
        return True
    return load_is_collapsed(row, thresholds)


def point_has_no_solar(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un solo punto para ALM-ENER-02.

    Sitio off-grid, de dia, con comunicacion, sin produccion solar y sin servicio.
    El solar en cero con la carga viva y el SOC por encima de 1% no abre evaluacion.
    En CUN7042 el cero de carga solo cuenta de 05:00 a 16:00. El SOC en 1% o menos
    sigue contando en toda la ventana solar.
    """
    if str(site.topology).upper().strip() != "OFF-GRID":
        return False
    if not is_solar_window(row["time"], site, thresholds):
        return False
    offline = safe_float(row["edgeOfflineAlarm"]) if "edgeOfflineAlarm" in row.index else 0.0
    if offline == 1:
        return False
    solar = solar_kw(row)
    if solar is None or solar > thresholds["solar_min_kw"]:
        return False
    return service_is_down_for_load_hours(site, row, thresholds)


def point_soc_not_recovering(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-03.

    Hay sol, hay comunicacion y el sitio ya no sostiene el servicio.
    El solar produciendo con carga viva y SOC por encima de 1% no abre evaluacion.
    En CUN7042 el cero de carga solo cuenta de 05:00 a 16:00. El SOC en 1% o menos
    sigue contando en toda la ventana solar.
    """
    if str(site.topology).upper().strip() != "OFF-GRID":
        return False
    if not is_solar_window(row["time"], site, thresholds):
        return False
    offline = safe_float(row["edgeOfflineAlarm"]) if "edgeOfflineAlarm" in row.index else 0.0
    if offline == 1:
        return False
    solar = solar_kw(row)
    if solar is None or solar <= thresholds["solar_min_kw"]:
        return False
    return service_is_down_for_load_hours(site, row, thresholds)


def point_has_no_grid(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-04.

    Sitio on-grid, con comunicacion y carga entre 0 y 0.05 kW.
    La red en cero, el solar en cero y el SOC no abren esta alarma.
    Una carga negativa no abre. Fuera del horario de carga del sitio, el cero no cuenta.
    """
    if not site_is_on_grid(site):
        return False
    if row_is_offline(row):
        return False
    return load_down_for_site(site, row, thresholds)


def point_generator_not_backing(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-05.

    Solo en los sitios que ya tienen generador. La carga esta entre 0 y 0.05 kW,
    el solar no produce, la red no entrega, la bateria no descarga y
    generatorPower llega en 0. Cualquier valor mayor que 0 es generador
    encendido y no abre. Si falta el solar, la red o la corriente, no se evalua.
    """
    if row_is_offline(row):
        return False
    if not site_has_generator(site):
        return False
    generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
    if generator is None or generator > 0:
        return False
    if not load_is_collapsed(row, thresholds) or not site_counts_load_zero(site, row):
        return False
    solar = solar_kw(row)
    if solar is None or solar > thresholds["solar_min_kw"]:
        return False
    grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
    if grid is None or grid < 0 or grid > thresholds["grid_min_kw"]:
        return False
    current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
    if current is None or current < 0:
        return False
    return True


def point_generator_delivers_without_service(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-09.

    El generador ya entrega potencia y la carga sigue entre 0 y 0.05 kW.
    Un generatorPower mayor que 0, incluido 0.10 kW, cuenta como entregando.
    Si el dato no llega, el sitio no entra.
    """
    offline = safe_float(row["edgeOfflineAlarm"]) if "edgeOfflineAlarm" in row.index else 0.0
    if offline == 1:
        return False
    generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
    if generator is None or generator <= 0:
        return False
    return service_is_down_respecting_site_hours(site, row, thresholds)


def point_grid_without_backup(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-10.

    On-grid, en linea, sin servicio de carga, sin solar, sin potencia de red
    y con la bateria sin descargar. gridPower en cero no dice que la red
    desaparecio: dice que no esta entregando. Si el generador entrega, no abre.
    Si la red viene vacia, no entra: eso es A11.
    """
    if not site_is_on_grid(site):
        return False
    if row_is_offline(row):
        return False
    if not load_is_collapsed(row, thresholds) or not site_counts_load_zero(site, row):
        return False
    solar = solar_kw(row)
    if solar is None or solar > thresholds["solar_min_kw"]:
        return False
    grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
    if grid is None or grid < 0 or grid > thresholds["grid_min_kw"]:
        return False
    current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
    if current is None or current < 0:
        return False
    generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
    if generator is not None and generator > 0:
        return False
    return True


def point_load_down(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-06.

    Sitio off-grid, con comunicacion y carga entre 0 y 0.05 kW.
    No exige SOC en 1%. Una carga negativa no abre, salvo en Los Tres Pinos
    de 09:00 a 17:00. En CUN7042 el cero solo cuenta de 05:00 a 16:00.
    En CUN7009 el cero cuenta de 05:00 a 01:00. En GUI7016, de 05:00 a 15:00.
    En Los Tres Pinos el cero cuenta de 09:00 a 17:00.
    """
    if str(site.topology).upper().strip() != "OFF-GRID":
        return False
    if row_is_offline(row):
        return False
    return load_down_for_site(site, row, thresholds)


def site_key_text(site: Site) -> str:
    """Codigo, identificador y nombre del sitio, en minusculas."""
    return f"{site.hyforce_code} {site.ps_id} {site.official_name}".lower()


def site_has_generator(site: Site) -> bool:
    """Sitios donde el mapeo ya confirmo que hay generador."""
    site_key = site_key_text(site)
    tokens = (
        "qch035",
        "10_de_mayo",
        "barillas",
        "hn1973",
        "politron",
        "hn726",
        "isletas",
        "hn847",
        "cajon",
        "cajón",
        "hn1039",
        "chivana",
    )
    return any(token in site_key for token in tokens)


def service_is_down_for_site(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Sin servicio: carga entre 0 y 0.05 kW. El SOC no define la caida."""
    return service_is_down(row, thresholds)


def service_is_down_for_load_hours(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Sin servicio. El cero de carga solo cuenta en el horario del sitio."""
    if not load_is_collapsed(row, thresholds):
        return False
    return site_counts_load_zero(site, row)


def site_is_cun7009(site: Site) -> bool:
    """CUN7009, por codigo o por nombre."""
    return "cun7009" in site_key_text(site)


def site_is_gui7016(site: Site) -> bool:
    """GUI7016, por codigo o por nombre."""
    return "gui7016" in site_key_text(site)


def site_solar_starts_at_five(site: Site) -> bool:
    """CUN7009 y CUN7042 producen desde las 05:00. A las 04:00 el solar todavia esta en el umbral."""
    site_key = site_key_text(site)
    return "cun7009" in site_key or "cun7042" in site_key


def site_solar_start_hour(site: Site, thresholds: Dict[str, Any]) -> int:
    """Hora en que empieza a evaluarse el solar."""
    if site_solar_starts_at_five(site) or site_is_gui7016(site):
        return 5
    if site_is_los_tres_pinos(site):
        return 6
    return thresholds["solar_window_start_hour"]


def site_solar_end_hour(site: Site, thresholds: Dict[str, Any]) -> int:
    """Hora en que deja de evaluarse el solar. En GUI7016 incluye las 15:00 y cierra antes de las 16:00."""
    if site_is_gui7016(site):
        return 16
    return thresholds["solar_window_end_hour"]


def site_is_los_tres_pinos(site: Site) -> bool:
    """Los Tres Pinos, por nombre o por codigo QCH921."""
    site_key = site_key_text(site)
    return "tres_pinos" in site_key or "qch921" in site_key


def site_a08_requires_near_zero_solar(site: Site) -> bool:
    """
    Sitios donde solar < carga es normal de dia (bateria cubre el hueco).

    A08 solo abre si solar esta casi en cero (<= 0.05 kW).
    Hoy: CUN7009 y Los Tres Pinos.
    """
    return site_is_cun7009(site) or site_is_los_tres_pinos(site)


def site_local_minute(site: Site, row: pd.Series) -> int:
    """Minuto del dia en la hora local del sitio."""
    local_time = pd.to_datetime(row["time"], utc=True).tz_convert(site_timezone(site.country))
    return local_time.hour * 60 + local_time.minute


def soc_is_extreme_for_site(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """SOC en 1% o menos. En CUN7009, de 01:00 a 06:00, ese nivel es el arranque normal."""
    if site_is_cun7009(site):
        minute_of_day = site_local_minute(site, row)
        if 1 * 60 <= minute_of_day < 6 * 60:
            return False
    if site_is_gui7016(site):
        minute_of_day = site_local_minute(site, row)
        if 15 * 60 <= minute_of_day < 21 * 60:
            return False
    return soc_is_extreme(row, thresholds)


def service_is_down_respecting_site_hours(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Sin servicio para A09. En CUN7009 respeta la madrugada y el horario de carga."""
    if site_is_cun7009(site):
        return service_is_down_for_load_hours(site, row, thresholds)
    return service_is_down_for_site(site, row, thresholds)


def site_counts_load_zero(site: Site, row: pd.Series) -> bool:
    """Dice si el cero de carga de esta hora cuenta para el sitio."""
    minute_of_day = site_local_minute(site, row)
    if "cun7042" in site_key_text(site):
        return 5 * 60 <= minute_of_day <= 16 * 60
    if site_is_cun7009(site):
        return minute_of_day >= 5 * 60 or minute_of_day <= 1 * 60
    if site_is_gui7016(site):
        return 5 * 60 <= minute_of_day <= 15 * 60
    if site_is_los_tres_pinos(site):
        return 9 * 60 <= minute_of_day <= 17 * 60
    return True


def load_down_for_site(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """Carga caida para A06. En Los Tres Pinos un negativo cuenta de 09:00 a 17:00."""
    if load_is_collapsed(row, thresholds):
        return site_counts_load_zero(site, row)
    load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
    if load is None or load >= 0 or not site_is_los_tres_pinos(site):
        return False
    minute_of_day = site_local_minute(site, row)
    return 9 * 60 <= minute_of_day <= 17 * 60


def site_expects_load_reading(site: Site, row: pd.Series) -> bool:
    """La carga deberia llegar como numero en las horas en que el cero cuenta."""
    return site_counts_load_zero(site, row)


def site_expects_soc_reading(site: Site, row: Optional[pd.Series] = None) -> bool:
    """El SOC deberia llegar. En CUN7042 no comunica; en CUN7009 reposa de 01:00 a 06:00."""
    if "cun7042" in site_key_text(site):
        return False
    if row is not None and site_is_cun7009(site):
        minute_of_day = site_local_minute(site, row)
        if 1 * 60 <= minute_of_day < 6 * 60:
            return False
    return True


def site_is_on_grid(site: Site) -> bool:
    """La topologia del sitio usa la red comercial, no el solar, en A11."""
    return str(site.topology).upper().strip() == "ON-GRID"


def a11_missing_labels(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> List[str]:
    """Datos vacios que este sitio deberia estar enviando en esta hora."""
    labels: List[str] = []
    load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
    soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
    if load is None and site_expects_load_reading(site, row):
        labels.append("carga")
    if soc is None and site_expects_soc_reading(site, row):
        labels.append("SOC")
    if site_is_on_grid(site):
        grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
        if grid is None:
            labels.append("red")
    elif solar_kw(row) is None and is_solar_window(row["time"], site, thresholds):
        labels.append("solar")
    return labels


def a11_join_labels(labels: List[str]) -> str:
    """Une nombres de campos faltantes en espanol natural."""
    if not labels:
        return "dato esperado"
    if len(labels) == 1:
        return labels[0]
    if len(labels) == 2:
        return f"{labels[0]} y {labels[1]}"
    return f"{', '.join(labels[:-1])} y {labels[-1]}"


def a11_status_text(labels: List[str]) -> str:
    """Texto de A11: sitio en linea pero con mediciones vacias."""
    if not labels:
        return "En linea, falta medicion esperada: Null"
    named = a11_join_labels(labels)
    if len(labels) == 1:
        return f"En linea, falta medicion de {named}: Null"
    return f"En linea, faltan mediciones de {named}: Null"


def a11_metrics_text(labels: List[str]) -> str:
    """Metricas compactas de A11 para Comparacion / Dato actual."""
    if not labels:
        return "dato=null"
    return " ".join(f"{label}=null" for label in labels)


def fmt_metric(value: Optional[float], digits: int = 2, suffix: str = "") -> str:
    """Numero corto para textos de alarma; null si falta."""
    if value is None:
        return "null"
    if abs(value) < 0.0005:
        shown = "0"
    else:
        shown = f"{value:.{digits}f}".rstrip("0").rstrip(".")
    return f"{shown}{suffix}"


def point_measurement_missing(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-11.

    El sitio sigue en linea y falta al menos un dato esperado en esta hora.
    Un cero no se trata como campo vacio. Fuera de linea no entra: eso es A07.
    """
    if row_is_offline(row):
        return False
    return bool(a11_missing_labels(site, row, thresholds))


def site_uses_a12_low_soc_pre_night(site: Site) -> bool:
    """A12 solo en CUN7009 y GUI7016: full solar con carga de noche y SOC confiable."""
    return site_is_cun7009(site) or site_is_gui7016(site)


def is_a12_pre_night_window(value: Any, site: Site, thresholds: Dict[str, Any]) -> bool:
    """Ventana predictiva A12: de 15:00 hasta antes de las 19:00 hora del sitio."""
    ts = pd.to_datetime(value, utc=True).tz_convert(site_timezone(site.country))
    return is_hour_in_window(
        hour=ts.hour,
        start_hour=thresholds["a12_window_start_hour"],
        end_hour=thresholds["a12_window_end_hour"],
    )


def point_low_soc_pre_night(site: Site, row: pd.Series, thresholds: Dict[str, Any]) -> bool:
    """
    Condicion de un punto para ALM-ENER-12.

    Predictiva: CUN7009 o GUI7016, de 15:00 a 19:00, en linea, SOC <= 1%.
    Avisa que la bateria no cargo lo suficiente para la noche/madrugada.
    SOC vacio no abre. CUN7042, BOY7022 y MAG7002 no entran.
    """
    if not site_uses_a12_low_soc_pre_night(site):
        return False
    if row_is_offline(row):
        return False
    if not is_a12_pre_night_window(row["time"], site, thresholds):
        return False
    soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
    if soc is None:
        return False
    return soc <= thresholds["soc_extreme_pct"]


def row_is_offline(row: pd.Series) -> bool:
    """El controlador dejo de reportar en este punto."""
    offline = safe_float(row["edgeOfflineAlarm"]) if "edgeOfflineAlarm" in row.index else 0.0
    return offline == 1


def online_snapshot(row: pd.Series, current_time: datetime) -> Dict[str, Any]:
    """Guarda carga y SOC del ultimo punto en el que todavia habia comunicacion."""
    return {
        "time": current_time.isoformat(),
        "load": safe_float(row["loadPower"]) if "loadPower" in row.index else None,
        "soc": safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None,
    }


def point_is_offline(row: pd.Series) -> bool:
    """
    Condicion de un punto para ALM-ENER-07.

    El controlador dejo de comunicar. No mira el SOC ni la carga del ultimo
    dato en linea: un sitio caido abre evaluacion aunque ese dato no exista
    o la bateria estuviera sana.
    """
    return row_is_offline(row)


def a07_suppressed_by_a11(site: Site, memory: Dict[str, Any]) -> bool:
    """
    Suprime apertura de A07 nueva si el sitio ya tiene A11 confirmada sin
    telemetria principal (carga y SOC vacios, o solo carga en CUN7042).

    Evita OTs diarias de COMM_LOST en sitios inactivos cuyo Edge oscila
    online/offline sin datos (p. ej. MAG7002), manteniendo A07 activa si
    A11 es solo parcial (p. ej. solo falta red en EL CAJON).
    """
    episodes = memory.get("episodes") or {}
    a11 = episodes.get("ALM-ENER-11") or {}
    if a11.get("status") not in ("confirmed", "lifted"):
        return False
    a07 = episodes.get("ALM-ENER-07") or {}
    if a07.get("status") in ("confirmed", "lifted"):
        return False
    last_online = memory.get("last_online") or {}
    if last_online:
        load_missing = last_online.get("load") is None
        soc_missing = last_online.get("soc") is None
        if "cun7042" in site_key_text(site):
            return load_missing
        return load_missing and soc_missing
    comp = str(a11.get("comparacion_incidente") or "")
    if "cun7042" in site_key_text(site):
        return "carga=null" in comp
    return "carga=null" in comp and "SOC=null" in comp


def stamp_last_online(episode: Dict[str, Any], memory: Dict[str, Any]) -> None:
    """Copia el ultimo dato bueno al seguimiento, para mostrarlo en la tabla."""
    last_online = memory.get("last_online") or {}
    episode["last_load"] = last_online.get("load")
    episode["last_soc"] = last_online.get("soc")


def trim_decision_window(
    points: List[Dict[str, Any]],
    current_time: datetime,
    window_minutes: int,
) -> List[Dict[str, Any]]:
    """Conserva solo los puntos dentro de la ventana movil de decision."""
    cutoff = current_time - timedelta(minutes=window_minutes)
    return [point for point in points if to_utc_datetime(point["time"]) >= cutoff]


def format_site_clock(value: Any, site: Site) -> str:
    """Hora local del sitio, corta, para que la fila no se parta en la terminal."""
    ts = pd.to_datetime(value, utc=True).tz_convert(site_timezone(site.country))
    offset = ts.strftime("%z")
    offset = f"{offset[:3]}" if offset else ""
    return f"{ts.strftime('%H:%M')} {offset}".strip()


def window_label(points: List[Dict[str, Any]], site: Site) -> str:
    """Ventana movil de 30 minutos que participa en la decision."""
    if not points:
        return "sin_puntos"
    start = pd.to_datetime(points[0]["time"], utc=True).tz_convert(site_timezone(site.country))
    end = pd.to_datetime(points[-1]["time"], utc=True).tz_convert(site_timezone(site.country))
    return f"{start.strftime('%H:%M')} -> {end.strftime('%H:%M')}"


def backfill_incident_comparisons(state: Dict[str, Any], alarms_path: Path) -> None:
    """Completa la comparacion guardada al confirmar, para episodios que ya estaban abiertos."""
    if not alarms_path.exists():
        return
    snapshots: Dict[tuple, Dict[str, Any]] = {}
    for line in alarms_path.read_text(encoding="utf-8-sig").splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        if event.get("status") != "confirmed":
            continue
        snapshot = snapshot_from_published(event)
        if not snapshot:
            continue
        snapshots[(event.get("ps_id"), event.get("alarm_id"))] = snapshot
    for ps_id, site_state in state.get("sites", {}).items():
        for alarm_id, episode in site_state.get("episodes", {}).items():
            if episode.get("comparacion_incidente"):
                continue
            if episode.get("status") not in ("confirmed", "lifted"):
                continue
            snapshot = snapshots.get((ps_id, alarm_id))
            if not snapshot:
                continue
            _, text = describe_alarm(alarm_id, pd.Series(snapshot), episode)
            episode["comparacion_incidente"] = text


def incident_window_label(episode: Optional[Dict[str, Any]], site: Site) -> str:
    """Hora local en que se abrio el incidente y hora local en que se confirmo."""
    if not episode or episode.get("status") not in ("confirmed", "lifted"):
        return "-"
    started = episode.get("started_at")
    confirmed = episode.get("confirmed_at") or episode.get("last_seen_at")
    if not started or not confirmed:
        return "-"
    start = pd.to_datetime(started, utc=True).tz_convert(site_timezone(site.country))
    end = pd.to_datetime(confirmed, utc=True).tz_convert(site_timezone(site.country))
    return f"{start.strftime('%H:%M')} -> {end.strftime('%H:%M')}"


def describe_alarm(
    alarm_id: str,
    row: Optional[pd.Series],
    episode: Optional[Dict[str, Any]],
    site: Optional[Site] = None,
) -> tuple[str, str]:
    """
    Texto de la columna Alarma (que paso) y metricas de Comparacion / Dato actual.

    Alarma: frase legible del contexto.
    Comparacion/Dato: valores cortos que sostienen la decision.
    """
    title = ALARM_CATALOG.get(alarm_id, {}).get("name", "-")
    if row is None and alarm_id != "ALM-ENER-07":
        return title, "-"

    if alarm_id == "ALM-ENER-01":
        current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        solar = solar_kw(row)
        if current is None:
            return title, "-"
        i_txt = fmt_metric(current)
        load_txt = fmt_metric(load)
        sol_txt = fmt_metric(solar)
        alarma = (
            f"De noche hay carga ({load_txt} kW) y la bateria no descarga "
            f"(I={i_txt} A); solar {sol_txt} kW no cubre"
        )
        return alarma, f"I={i_txt}A c={load_txt} sol={sol_txt}"

    if alarm_id == "ALM-ENER-02":
        solar = solar_kw(row)
        if solar is None:
            return title, "-"
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
        sol_txt = fmt_metric(solar, 3)
        if load is not None and load <= DEFAULT_THRESHOLDS["load_zero_kw"]:
            load_txt = fmt_metric(load)
            alarma = f"De dia no hay solar ({sol_txt} kW) y la carga esta caida ({load_txt} kW)"
            return alarma, f"sol={sol_txt} c={load_txt}"
        if soc is not None and soc <= DEFAULT_THRESHOLDS["soc_extreme_pct"]:
            soc_txt = fmt_metric(soc, 1)
            alarma = f"De dia no hay solar ({sol_txt} kW) y el SOC esta critico ({soc_txt}%)"
            return alarma, f"sol={sol_txt} SOC={soc_txt}%"
        return f"De dia no hay produccion solar ({sol_txt} kW)", f"sol={sol_txt}"

    if alarm_id == "ALM-ENER-03":
        solar = solar_kw(row)
        if solar is None:
            return title, "-"
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
        sol_txt = fmt_metric(solar, 3)
        if load is not None and load <= DEFAULT_THRESHOLDS["load_zero_kw"]:
            load_txt = fmt_metric(load)
            alarma = f"Hay solar ({sol_txt} kW) pero el sitio sigue sin servicio (carga {load_txt} kW)"
            return alarma, f"sol={sol_txt} c={load_txt}"
        if soc is not None and soc <= DEFAULT_THRESHOLDS["soc_extreme_pct"]:
            soc_txt = fmt_metric(soc, 1)
            alarma = f"Hay solar ({sol_txt} kW) pero el SOC sigue critico ({soc_txt}%)"
            return alarma, f"sol={sol_txt} SOC={soc_txt}%"
        return f"Hay solar ({sol_txt} kW) pero el sitio sigue sin servicio", f"sol={sol_txt}"

    if alarm_id == "ALM-ENER-04":
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        if load is None:
            return title, "-"
        load_txt = fmt_metric(load, 3)
        alarma = f"On-grid en linea con carga caida: ({load_txt} kW)"
        return alarma, f"carga={load_txt}kW"

    if alarm_id == "ALM-ENER-05":
        generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        solar = solar_kw(row)
        grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
        current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
        if generator is None:
            return title, "-"
        gen_txt = fmt_metric(generator, 3)
        load_txt = fmt_metric(load)
        sol_txt = fmt_metric(solar)
        grid_txt = fmt_metric(grid, 3)
        i_txt = fmt_metric(current)
        alarma = (
            f"Debe respaldar con generador pero no entrega (gen={gen_txt} kW); "
            f"carga {load_txt}, solar {sol_txt}, red {grid_txt}, I={i_txt} A"
        )
        return alarma, f"gen={gen_txt} c={load_txt} sol={sol_txt} red={grid_txt}"

    if alarm_id == "ALM-ENER-06":
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        if load is None:
            return title, "-"
        load_txt = fmt_metric(load)
        alarma = f"Off-grid en linea con carga caida: ({load_txt} kW)"
        return alarma, f"carga={load_txt}kW"

    if alarm_id == "ALM-ENER-07":
        load = None if episode is None else episode.get("last_load")
        soc = None if episode is None else episode.get("last_soc")
        alarma = "Sin comunicacion con el sitio (edge offline)"
        if load is None and soc is None:
            return alarma, "offline"
        parts = ["offline"]
        if load is not None:
            parts.append(f"c={fmt_metric(float(load))}")
        if soc is not None:
            parts.append(f"SOC={fmt_metric(float(soc), 1)}%")
        return alarma, " ".join(parts)

    if alarm_id == "ALM-ENER-08":
        current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        solar = solar_kw(row)
        if current is None or load is None:
            return title, "-"
        i_txt = fmt_metric(current)
        load_txt = fmt_metric(load)
        sol_txt = fmt_metric(solar)
        metrics = f"I={i_txt}A c={load_txt} sol={sol_txt}"
        if site is not None and site_is_on_grid(site):
            grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
            grid_txt = fmt_metric(grid, 3)
            alarma = (
                f"On-grid con carga viva ({load_txt} kW) sin solar ni red entregando "
                f"(sol={sol_txt}, red={grid_txt}); bateria en reposo (I={i_txt} A)"
            )
            return alarma, f"{metrics} red={grid_txt}"
        if solar is None or solar <= DEFAULT_THRESHOLDS["solar_min_kw"]:
            alarma = (
                f"Hay carga ({load_txt} kW) y la bateria no descarga (I={i_txt} A); "
                f"sin solar ({sol_txt} kW)"
            )
        else:
            alarma = (
                f"Hay carga ({load_txt} kW) y la bateria no descarga (I={i_txt} A); "
                f"solar {sol_txt} kW no cubre la carga"
            )
        return alarma, metrics

    if alarm_id == "ALM-ENER-09":
        generator = safe_float(row["generatorPower"]) if "generatorPower" in row.index else None
        if generator is None:
            return title, "-"
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
        gen_txt = fmt_metric(generator, 3)
        if load is not None and load <= DEFAULT_THRESHOLDS["load_zero_kw"]:
            load_txt = fmt_metric(load)
            alarma = (
                f"El generador entrega ({gen_txt} kW) pero el sitio sigue sin servicio "
                f"(carga {load_txt} kW)"
            )
            return alarma, f"gen={gen_txt} c={load_txt}"
        if soc is not None and soc <= DEFAULT_THRESHOLDS["soc_extreme_pct"]:
            soc_txt = fmt_metric(soc, 1)
            alarma = (
                f"El generador entrega ({gen_txt} kW) pero el SOC sigue critico ({soc_txt}%)"
            )
            return alarma, f"gen={gen_txt} SOC={soc_txt}%"
        return f"El generador entrega ({gen_txt} kW) pero el sitio sigue sin servicio", f"gen={gen_txt}"

    if alarm_id == "ALM-ENER-10":
        grid = safe_float(row["gridPower"]) if "gridPower" in row.index else None
        load = safe_float(row["loadPower"]) if "loadPower" in row.index else None
        solar = solar_kw(row)
        current = safe_float(row["batteryCurrent"]) if "batteryCurrent" in row.index else None
        if grid is None or load is None:
            return title, "-"
        grid_txt = fmt_metric(grid, 3)
        load_txt = fmt_metric(load)
        sol_txt = fmt_metric(solar)
        i_txt = fmt_metric(current)
        alarma = (
            f"On-grid sin red ni solar y sin respaldo de bateria "
            f"(carga {load_txt} kW, red {grid_txt}, sol {sol_txt}, I={i_txt} A)"
        )
        return alarma, f"red={grid_txt} c={load_txt} sol={sol_txt} I={i_txt}"

    if alarm_id == "ALM-ENER-11":
        if row is None or site is None:
            return title, title
        labels = a11_missing_labels(site, row, DEFAULT_THRESHOLDS)
        return a11_status_text(labels), a11_metrics_text(labels)

    if alarm_id == "ALM-ENER-12":
        soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
        if soc is None:
            return title, "-"
        soc_txt = fmt_metric(soc, 1)
        alarma = (
            f"SOC bajo ({soc_txt}%) antes de la noche; riesgo de autonomia nocturna"
        )
        return alarma, f"SOC={soc_txt}%"

    soc = safe_float(row["batteryStateOfCharge"]) if row is not None and "batteryStateOfCharge" in row.index else None
    offline = safe_float(row["edgeOfflineAlarm"]) if row is not None and "edgeOfflineAlarm" in row.index else 0.0
    load = safe_float(row["loadPower"]) if row is not None and "loadPower" in row.index else None
    if soc is None:
        return title, "offline" if offline == 1 else "carga caida"
    if offline == 1:
        return title, f"SOC {soc:.1f}% offline"
    if load is None:
        return title, f"SOC {soc:.1f}%"
    return title, f"SOC {soc:.1f}% {load:.2f}kW"


def status_row(
    estado: str,
    site: Site,
    current_time: datetime,
    points: List[Dict[str, Any]],
    alarm_id: Optional[str] = None,
    row: Optional[pd.Series] = None,
    episode: Optional[Dict[str, Any]] = None,
) -> Dict[str, str]:
    """Fila final que se muestra en la terminal para un sitio."""
    alarma, dato_actual = ("-", "-")
    if alarm_id and estado != "NORMAL":
        alarma, dato_actual = describe_alarm(alarm_id, row, episode, site)
    comparacion = dato_actual
    if episode and episode.get("comparacion_incidente") and episode.get("status") in ("confirmed", "lifted"):
        comparacion = episode["comparacion_incidente"]
    return {
        "sitio": site.official_name,
        "pais": site.country,
        "topologia": site.topology,
        "hora_sitio": format_site_clock(current_time, site),
        "estado": estado,
        "tipo_alarma": ALARM_TYPE_CODES.get(alarm_id, alarm_id) if alarm_id and estado != "NORMAL" else "-",
        "alarma": alarma,
        "comparacion": comparacion,
        "ventana_incidente": incident_window_label(episode, site),
        "ventana": window_label(points, site),
        "dato_actual": dato_actual,
    }


def open_observing_episode(current_time: datetime, row: pd.Series, alarm_id: str) -> Dict[str, Any]:
    """Abre una evaluacion de 30 minutos para la alarma de este punto."""
    return {
        "status": "observing",
        "started_at": current_time.isoformat(),
        "last_seen_at": current_time.isoformat(),
        "notified": False,
    }


def alarm_point_is_critical(point: Dict[str, Any], alarm_id: str) -> bool:
    """Lee la marca critica de una alarma, incluso en puntos guardados antes de ALM-ENER-02."""
    critical = point.get("critical")
    if isinstance(critical, dict):
        return bool(critical.get(alarm_id))
    return alarm_id == "ALM-ENER-01" and bool(critical)


def alarm_is_in_evaluation_window(
    site: Site,
    row: pd.Series,
    thresholds: Dict[str, Any],
    alarm_id: str,
) -> bool:
    """
    True si en esta hora se puede abrir o cerrar la alarma.

    Fuera de ventana, un incidente ya confirmado se mantiene abierto: no contar
    como recuperacion el solo hecho de haber salido del horario de evaluacion.
    A07 y demas sin ventana horaria siempre retornan True.
    """
    if alarm_id == "ALM-ENER-07":
        return True
    if alarm_id == "ALM-ENER-01":
        return is_discharge_window(row["time"], site, thresholds)
    if alarm_id in ("ALM-ENER-02", "ALM-ENER-03"):
        return is_solar_window(row["time"], site, thresholds)
    if alarm_id == "ALM-ENER-12":
        return site_uses_a12_low_soc_pre_night(site) and is_a12_pre_night_window(
            row["time"], site, thresholds
        )
    if alarm_id == "ALM-ENER-08":
        if str(site.topology).upper().strip() == "OFF-GRID":
            return not is_discharge_window(row["time"], site, thresholds)
        return True
    if alarm_id == "ALM-ENER-11":
        if row_is_offline(row):
            return False
        if site_expects_load_reading(site, row):
            return True
        if site_is_on_grid(site):
            return True
        if is_solar_window(row["time"], site, thresholds):
            return True
        soc = safe_float(row["batteryStateOfCharge"]) if "batteryStateOfCharge" in row.index else None
        if site_expects_soc_reading(site, row) and soc is None:
            return True
        return False
    if alarm_id in ("ALM-ENER-04", "ALM-ENER-05", "ALM-ENER-06", "ALM-ENER-09", "ALM-ENER-10"):
        return site_counts_load_zero(site, row)
    return True


def advance_alarm_episode(
    site: Site,
    row: pd.Series,
    memory: Dict[str, Any],
    thresholds: Dict[str, Any],
    alarm_id: str,
    critical: bool,
) -> tuple[Optional[Dict[str, Any]], Dict[str, str]]:
    """
    Mueve una alarma de un sitio segun el punto nuevo.

    idle: todavia no hay condicion.
    observing: ABIERTA o CONTINUA. Si pasan 30 minutos seguidos, confirma y
    devuelve el JSON una sola vez.
    confirmed: se repite el texto de notificada y no se crea otro JSON.
    lifted: la condicion ya no se cumple dentro de ventana. A los 30 minutos
    la linea pasa a normal + requiere_ot false.
    Fuera de ventana horaria no se cierra un incidente confirmado ni se abre OT.
    Si la condicion regresa antes de esos 30 minutos, sigue la misma alarma confirmada.
    """
    current_time = to_utc_datetime(row["time"])
    local_ts = to_site_local_iso(current_time, site)
    window = window_label(memory["recent_points"], site)
    episodes = memory.setdefault("episodes", {})
    episode = episodes.setdefault(alarm_id, empty_episode())
    if alarm_id == "ALM-ENER-07":
        stamp_last_online(episode, memory)

    in_window = alarm_is_in_evaluation_window(site, row, thresholds, alarm_id)

    if not critical:
        # Fuera de ventana: no interpretar "no critica" como recuperacion.
        if not in_window and episode["status"] in ("confirmed", "lifted"):
            if episode["status"] == "lifted":
                episode["status"] = "confirmed"
                episode.pop("lifted_at", None)
            return None, status_row(
                "YA_NOTIFICADA", site, current_time, memory["recent_points"], alarm_id, row, episode
            )
        if episode["status"] == "observing":
            previous = dict(episode)
            episodes[alarm_id] = empty_episode()
            return None, status_row("DESCARTADA", site, current_time, memory["recent_points"], alarm_id, row, previous)
        if episode["status"] == "confirmed":
            episode["status"] = "lifted"
            episode["lifted_at"] = current_time.isoformat()
            return None, status_row("SITIO_LEVANTADO", site, current_time, memory["recent_points"], alarm_id, row, episode)
        if episode["status"] == "lifted":
            lifted_at = to_utc_datetime(episode["lifted_at"])
            elapsed = (current_time - lifted_at).total_seconds() / 60.0
            if elapsed + 0.1 >= thresholds["persistence_minutes"]:
                started_raw = episode.get("started_at")
                clear_event = {
                    "ps_id": site.ps_id,
                    "alarm_id": alarm_id,
                    "started_at": (
                        to_site_local_iso(to_utc_datetime(started_raw), site) if started_raw else None
                    ),
                    "status": "normal",
                    "cleared_at": local_ts,
                    "requiere_ot": False,
                }
                episodes[alarm_id] = empty_episode()
                return clear_event, status_row("NORMAL", site, current_time, memory["recent_points"])
            return None, status_row("SITIO_LEVANTADO", site, current_time, memory["recent_points"], alarm_id, row, episode)
        return None, status_row("NORMAL", site, current_time, memory["recent_points"])

    # Critica fuera de ventana: no abrir evaluacion nueva; si ya hay OT, mantenerla.
    if not in_window:
        if episode["status"] in ("confirmed", "lifted"):
            if episode["status"] == "lifted":
                episode["status"] = "confirmed"
                episode.pop("lifted_at", None)
            return None, status_row(
                "YA_NOTIFICADA", site, current_time, memory["recent_points"], alarm_id, row, episode
            )
        if episode["status"] == "observing":
            previous = dict(episode)
            episodes[alarm_id] = empty_episode()
            return None, status_row(
                "DESCARTADA", site, current_time, memory["recent_points"], alarm_id, row, previous
            )
        return None, status_row("NORMAL", site, current_time, memory["recent_points"])

    if episode["status"] == "lifted":
        episode["status"] = "confirmed"
        episode.pop("lifted_at", None)
        return None, status_row("YA_NOTIFICADA", site, current_time, memory["recent_points"], alarm_id, row, episode)

    if episode["status"] == "confirmed" and episode.get("notified"):
        return None, status_row("YA_NOTIFICADA", site, current_time, memory["recent_points"], alarm_id, row, episode)

    if episode["status"] != "observing":
        opened = open_observing_episode(current_time, row, alarm_id)
        if alarm_id == "ALM-ENER-07":
            stamp_last_online(opened, memory)
        episodes[alarm_id] = opened
        return None, status_row("EVALUACION_ABIERTA", site, current_time, memory["recent_points"], alarm_id, row, opened)

    started_at = to_utc_datetime(episode["started_at"])
    last_seen_at = to_utc_datetime(episode["last_seen_at"])
    gap_minutes = (current_time - last_seen_at).total_seconds() / 60.0
    if gap_minutes > thresholds["sample_minutes"] + 5:
        opened = open_observing_episode(current_time, row, alarm_id)
        if alarm_id == "ALM-ENER-07":
            stamp_last_online(opened, memory)
        episodes[alarm_id] = opened
        return None, status_row("EVALUACION_REINICIADA", site, current_time, memory["recent_points"], alarm_id, row, opened)

    episode["last_seen_at"] = current_time.isoformat()
    elapsed_minutes = (current_time - started_at).total_seconds() / 60.0
    if elapsed_minutes + 0.1 < thresholds["persistence_minutes"]:
        return None, status_row("EVALUACION_CONTINUA", site, current_time, memory["recent_points"], alarm_id, row, episode)

    points_since_start = [
        point
        for point in memory["recent_points"]
        if to_utc_datetime(point["time"]) >= started_at - timedelta(seconds=1)
        and alarm_point_is_critical(point, alarm_id)
    ]
    expected_points = [
        point
        for point in memory["recent_points"]
        if to_utc_datetime(point["time"]) >= started_at - timedelta(seconds=1)
    ]
    if not expected_points or len(points_since_start) != len(expected_points):
        episodes[alarm_id] = empty_episode()
        return None, status_row("DESCARTADA", site, current_time, memory["recent_points"], alarm_id, row, episode)

    episode["status"] = "confirmed"
    episode["notified"] = True
    episode["confirmed_at"] = current_time.isoformat()
    _, comparacion_incidente = describe_alarm(alarm_id, row, episode, site)
    episode["comparacion_incidente"] = comparacion_incidente
    snapshot = latest_snapshot(pd.DataFrame([row]))
    if alarm_id == "ALM-ENER-03":
        rule_evaluation = {
            "condition": (
                "OFF-GRID + ventana solar + comunicacion activa + solar > 0.05 kW + SOC <= 1% o carga entre 0 y 0.05 kW, sostenido 30 minutos"
                + (
                    ". En CUN7042 el cero de carga solo cuenta de 05:00 a 16:00, salvo SOC <= 1%"
                    if "cun7042" in site_key_text(site)
                    else ""
                )
            ),
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "solar_window": {
                "start_hour": thresholds["solar_window_start_hour"],
                "end_hour": thresholds["solar_window_end_hour"],
            },
            "solar_min_kw": thresholds["solar_min_kw"],
            "load_zero_kw": thresholds["load_zero_kw"],
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "site_down_definition": (
                "batteryStateOfCharge <= 1%, o loadPower entre 0 y 0.05 kW solo de 05:00 a 16:00"
                if "cun7042" in site_key_text(site)
                else "batteryStateOfCharge <= 1% o loadPower entre 0 y 0.05 kW"
            ),
        }
    elif alarm_id == "ALM-ENER-02":
        rule_evaluation = {
            "condition": (
                "OFF-GRID + ventana solar + comunicacion activa + solar <= 0.05 kW + SOC <= 1% o carga entre 0 y 0.05 kW, sostenido 30 minutos"
                + (
                    ". En CUN7042 el cero de carga solo cuenta de 05:00 a 16:00, salvo SOC <= 1%"
                    if "cun7042" in site_key_text(site)
                    else ""
                )
            ),
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "solar_window": {
                "start_hour": thresholds["solar_window_start_hour"],
                "end_hour": thresholds["solar_window_end_hour"],
            },
            "solar_min_kw": thresholds["solar_min_kw"],
            "load_zero_kw": thresholds["load_zero_kw"],
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "site_down_definition": (
                "batteryStateOfCharge <= 1%, o loadPower entre 0 y 0.05 kW solo de 05:00 a 16:00"
                if "cun7042" in site_key_text(site)
                else "batteryStateOfCharge <= 1% o loadPower entre 0 y 0.05 kW"
            ),
            "solar_variable": "solarChargerPower o inverterArrayPower",
        }
    elif alarm_id == "ALM-ENER-04":
        rule_evaluation = {
            "condition": "ON-GRID + comunicacion activa + loadPower entre 0 y 0.05 kW, sostenido 30 minutos",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "load_zero_kw": thresholds["load_zero_kw"],
            "site_down_definition": "loadPower entre 0 y 0.05 kW",
        }
    elif alarm_id == "ALM-ENER-05":
        rule_evaluation = {
            "condition": "sitio con generador + comunicacion activa + carga entre 0 y 0.05 kW + solar <= 0.05 kW + gridPower entre 0 y 0.05 kW + bateria sin descargar + generatorPower en 0, sostenido 30 minutos",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "generator_min_kw": thresholds["generator_min_kw"],
            "load_zero_kw": thresholds["load_zero_kw"],
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "site_down_definition": "carga entre 0 y 0.05 kW, solar <= 0.05 kW, gridPower entre 0 y 0.05 kW, batteryCurrent >= 0 y generatorPower en 0",
        }
    elif alarm_id == "ALM-ENER-06":
        rule_evaluation = {
            "condition": (
                "OFF-GRID + comunicacion activa + loadPower entre 0 y 0.05 kW, sostenido 30 minutos"
                + (
                    ", solo de 05:00 a 16:00 hora del sitio"
                    if "cun7042" in site_key_text(site)
                    else ", solo de 05:00 a 01:00 hora del sitio"
                    if site_is_cun7009(site)
                    else ", solo de 05:00 a 15:00 hora del sitio"
                    if site_is_gui7016(site)
                    else ". En Los Tres Pinos el cero y la carga negativa cuentan de 09:00 a 17:00"
                    if site_is_los_tres_pinos(site)
                    else ""
                )
            ),
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "load_zero_kw": thresholds["load_zero_kw"],
            "site_down_definition": (
                "loadPower entre 0 y 0.05 kW, o negativo, de 09:00 a 17:00"
                if site_is_los_tres_pinos(site)
                else "loadPower entre 0 y 0.05 kW de 05:00 a 01:00"
                if site_is_cun7009(site)
                else "loadPower entre 0 y 0.05 kW de 05:00 a 16:00"
                if "cun7042" in site_key_text(site)
                else "loadPower entre 0 y 0.05 kW de 05:00 a 15:00"
                if site_is_gui7016(site)
                else "loadPower entre 0 y 0.05 kW"
            ),
        }
    elif alarm_id == "ALM-ENER-07":
        rule_evaluation = {
            "condition": "edgeOfflineAlarm == 1, sostenido 30 minutos",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "last_load_kw": episode.get("last_load"),
            "last_soc_pct": episode.get("last_soc"),
            "site_down_definition": "edgeOfflineAlarm == 1",
        }
    elif alarm_id == "ALM-ENER-08":
        if site_is_on_grid(site):
            a08_condition = (
                "ON-GRID + comunicacion activa + carga > 0.05 kW + solar <= 0.05 kW + "
                "gridPower entre 0 y 0.05 kW + generador ausente o en 0 + "
                f"|batteryCurrent| <= {thresholds['battery_current_idle_a']} A, sostenido 30 minutos"
            )
        elif site_a08_requires_near_zero_solar(site):
            a08_condition = (
                "OFF-GRID de dia + comunicacion activa + carga > 0.05 kW + solar <= 0.05 kW + "
                "batteryCurrent >= 0, sostenido 30 minutos. "
                "Solar menor que la carga con produccion > 0.05 no abre "
                "(CUN7009 / Los Tres Pinos)"
            )
        else:
            a08_condition = (
                "comunicacion activa + carga mayor de 0.05 kW + solar sin cubrir la carga + "
                "red y generador sin entregar + batteryCurrent en 0 o positivo, sostenido 30 minutos"
            )
        rule_evaluation = {
            "condition": a08_condition,
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "solar_min_kw": thresholds["solar_min_kw"],
            "battery_current_idle_a": thresholds["battery_current_idle_a"],
            "discharge_window": {
                "start_hour": thresholds["discharge_window_start_hour"],
                "end_hour": thresholds["discharge_window_end_hour"],
            },
        }
    elif alarm_id == "ALM-ENER-09":
        rule_evaluation = {
            "condition": "comunicacion activa + generatorPower > 0.10 kW + SOC <= 1% o carga entre 0 y 0.05 kW, sostenido 30 minutos",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "generator_min_kw": thresholds["generator_min_kw"],
            "load_zero_kw": thresholds["load_zero_kw"],
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "site_down_definition": "batteryStateOfCharge <= 1%",
        }
    elif alarm_id == "ALM-ENER-10":
        rule_evaluation = {
            "condition": "ON-GRID + comunicacion activa + carga entre 0 y 0.05 kW + solar <= 0.05 kW + gridPower entre 0 y 0.05 kW + bateria sin descargar, sostenido 30 minutos. Si el generador entrega mas de 0 kW, no abre",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "grid_min_kw": thresholds["grid_min_kw"],
            "solar_min_kw": thresholds["solar_min_kw"],
            "load_zero_kw": thresholds["load_zero_kw"],
            "site_down_definition": "carga entre 0 y 0.05 kW, solar <= 0.05 kW, gridPower entre 0 y 0.05 kW y batteryCurrent >= 0",
        }
    elif alarm_id == "ALM-ENER-11":
        missing = a11_missing_labels(site, row, thresholds)
        named = ", ".join(missing) if missing else "carga, SOC o solar"
        rule_evaluation = {
            "condition": f"muestra presente + comunicacion activa + vacio: {named}, sostenido 30 minutos",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "site_down_definition": named,
        }
    elif alarm_id == "ALM-ENER-12":
        rule_evaluation = {
            "condition": (
                "CUN7009 o GUI7016 + 15:00 a 19:00 + comunicacion activa + "
                "batteryStateOfCharge <= 1%, sostenido 30 minutos. Predictiva de autonomia nocturna"
            ),
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "a12_window": {
                "start_hour": thresholds["a12_window_start_hour"],
                "end_hour": thresholds["a12_window_end_hour"],
            },
            "site_down_definition": "batteryStateOfCharge <= 1% entre 15:00 y 19:00",
        }
    else:
        rule_evaluation = {
            "condition": "OFF-GRID + 17:00 a 08:00 + comunicacion activa + carga mayor de 0.05 kW + solar sin cubrir la carga + bateria sin descargar, sostenido 30 minutos",
            "started_at": to_site_local_iso(started_at, site),
            "confirmed_at": local_ts,
            "persistence_minutes": thresholds["persistence_minutes"],
            "sample_minutes": thresholds["sample_minutes"],
            "decision_window": window,
            "soc_threshold_pct": thresholds["soc_extreme_pct"],
            "load_zero_kw": thresholds["load_zero_kw"],
            "site_down_definition": "loadPower <= 0.05 kW o edgeOfflineAlarm == 1",
        }
    event = make_alarm_event(
        site,
        alarm_id,
        local_ts,
        snapshot,
        rule_evaluation,
    )
    if alarm_id == "ALM-ENER-11":
        event["detalle"] = a11_status_text(a11_missing_labels(site, row, thresholds))
    if alarm_id == "ALM-ENER-12":
        title, _comparison = describe_alarm(alarm_id, row, episode, site)
        event["detalle"] = title
    return event, status_row("ALARMA_CONFIRMADA", site, current_time, memory["recent_points"], alarm_id, row, episode)


def visible_alarm_estado(statuses: List[tuple[str, str]]) -> str:
    """Elige el estado visible cuando un sitio evalua varias alarmas a la vez."""
    rank = {
        "ALARMA_CONFIRMADA": 6,
        "EVALUACION_CONTINUA": 5,
        "EVALUACION_ABIERTA": 4,
        "EVALUACION_REINICIADA": 4,
        "YA_NOTIFICADA": 6,
        "SITIO_LEVANTADO": 3,
        "DESCARTADA": 2,
        "RECUPERADA": 2,
        "NORMAL": 1,
    }
    label = {
        "ALARMA_CONFIRMADA": "CONFIRMADA - NOTIFICADO (Incidente activo)",
        "EVALUACION_CONTINUA": "CONTINUA (En revision)",
        "EVALUACION_ABIERTA": "ABIERTA (En revision)",
        "EVALUACION_REINICIADA": "REINICIO",
        "YA_NOTIFICADA": "CONFIRMADA - NOTIFICADO (Incidente activo)",
        "SITIO_LEVANTADO": "SITIO LEVANTADO(Vuelta a Normalidad)",
        "DESCARTADA": "DESCARTADA(Vuelta a Normalidad)",
        "RECUPERADA": "RECUPERADA",
    }
    short = {
        "ALM-ENER-01": "A01",
        "ALM-ENER-02": "A02",
        "ALM-ENER-03": "A03",
        "ALM-ENER-04": "A04",
        "ALM-ENER-05": "A05",
        "ALM-ENER-06": "A06",
        "ALM-ENER-07": "A07",
        "ALM-ENER-08": "A08",
        "ALM-ENER-09": "A09",
        "ALM-ENER-10": "A10",
        "ALM-ENER-11": "A11",
        "ALM-ENER-12": "A12",
    }
    best_rank = max(rank.get(estado, 0) for _, estado in statuses)
    if best_rank <= 1:
        return "NORMAL"
    chosen = [(alarm_id, estado) for alarm_id, estado in statuses if rank.get(estado, 0) == best_rank]
    text = label[chosen[0][1]]
    alarm_ids = "+".join(short.get(alarm_id, alarm_id) for alarm_id, _estado in chosen)
    return f"{alarm_ids} {text}"


def visible_alarm_fields(statuses: List[tuple[str, str]], details: List[Dict[str, str]]) -> Dict[str, str]:
    """Junta el texto de cada alarma activa o en revision. Si no hay, deja guion."""
    chosen = [
        (alarm_id, detail)
        for (alarm_id, estado), detail in zip(statuses, details)
        if estado != "NORMAL"
    ]
    if not chosen:
        return {
            "tipo_alarma": "-",
            "alarma": "-",
            "comparacion": "-",
            "dato_actual": "-",
            "ventana_incidente": "-",
        }
    windows = []
    for _, detail in chosen:
        window = detail.get("ventana_incidente", "-")
        if window != "-" and window not in windows:
            windows.append(window)
    return {
        "tipo_alarma": " + ".join(ALARM_TYPE_CODES.get(alarm_id, alarm_id) for alarm_id, _ in chosen),
        "alarma": " | ".join(detail.get("alarma", "-") for _, detail in chosen),
        "comparacion": " | ".join(detail.get("comparacion", "-") for _, detail in chosen),
        "dato_actual": " | ".join(detail.get("dato_actual", "-") for _, detail in chosen),
        "ventana_incidente": " | ".join(windows) if windows else "-",
    }


def process_new_samples(
    site: Site,
    records: pd.DataFrame,
    memory: Dict[str, Any],
    thresholds: Dict[str, Any],
) -> tuple[List[Dict[str, Any]], List[Dict[str, str]]]:
    """
    Evalua las muestras que este sitio todavia no habia procesado.

    Ignora los puntos anteriores a last_processed_time. En cada punto nuevo
    marca las 12 alarmas, guarda el punto en la ventana de 30 minutos y llama
    advance_alarm_episode. Devuelve los JSON confirmados y la fila visible.
    """
    if records.empty:
        return [], []

    df = records.sort_values("time")
    last_processed = memory.get("last_processed_time")
    if last_processed:
        last_dt = to_utc_datetime(last_processed)
        df = df[df["time"].map(to_utc_datetime) > last_dt]

    events: List[Dict[str, Any]] = []
    rows: List[Dict[str, str]] = []
    checks = (
        ("ALM-ENER-01", point_is_critical),
        ("ALM-ENER-02", point_has_no_solar),
        ("ALM-ENER-03", point_soc_not_recovering),
        ("ALM-ENER-04", point_has_no_grid),
        ("ALM-ENER-05", point_generator_not_backing),
        ("ALM-ENER-06", point_load_down),
        ("ALM-ENER-07", None),
        ("ALM-ENER-08", point_soc_critical_online),
        ("ALM-ENER-09", point_generator_delivers_without_service),
        ("ALM-ENER-10", point_grid_without_backup),
        ("ALM-ENER-11", point_measurement_missing),
        ("ALM-ENER-12", point_low_soc_pre_night),
    )
    for _, row in df.iterrows():
        current_time = to_utc_datetime(row["time"])
        flags = {}
        for alarm_id, check in checks:
            if alarm_id == "ALM-ENER-07":
                flags[alarm_id] = point_is_offline(row) and not a07_suppressed_by_a11(site, memory)
            else:
                flags[alarm_id] = check(site, row, thresholds)
        if not row_is_offline(row):
            memory["last_online"] = online_snapshot(row, current_time)
        recent_points = memory.setdefault("recent_points", [])
        recent_points.append({"time": current_time.isoformat(), "critical": flags})
        memory["recent_points"] = trim_decision_window(
            recent_points,
            current_time,
            thresholds["persistence_minutes"],
        )
        memory["last_processed_time"] = current_time.isoformat()
        statuses = []
        details = []
        for alarm_id, _check in checks:
            event, status = advance_alarm_episode(
                site,
                row,
                memory,
                thresholds,
                alarm_id,
                flags[alarm_id],
            )
            statuses.append((alarm_id, status["estado"]))
            details.append(status)
            if event is not None:
                events.append(event)
        visible = visible_alarm_estado(statuses)
        best_index = max(
            range(len(statuses)),
            key=lambda index: {
                "ALARMA_CONFIRMADA": 6,
                "EVALUACION_CONTINUA": 5,
                "EVALUACION_ABIERTA": 4,
                "EVALUACION_REINICIADA": 4,
                "YA_NOTIFICADA": 6,
                "SITIO_LEVANTADO": 3,
                "DESCARTADA": 2,
                "RECUPERADA": 2,
                "NORMAL": 1,
            }.get(statuses[index][1], 0),
        )
        row_status = dict(details[best_index])
        row_status["estado"] = visible
        row_status.update(visible_alarm_fields(statuses, details))
        rows.append(row_status)
    return events, rows


def alarm_year_path(alarms_dir: Path, moment: datetime) -> Path:
    """Un solo archivo de alarmas para todo el año. En 2027 pasa a alarms_2027.jsonl."""
    local_moment = moment.astimezone(LOCAL_TIMEZONE_OFFSET)
    return alarms_dir / f"alarms_{local_moment.strftime('%Y')}.jsonl"


def load_alarm_records(path: Path) -> List[Dict[str, Any]]:
    """Lee las lineas publicadas. Un archivo vacio o ausente no tiene alarmas abiertas."""
    if not path.exists():
        return []
    records = []
    # utf-8-sig tolera BOM (p. ej. archivos reescritos en Windows/PowerShell).
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        if line.strip():
            records.append(json.loads(line))
    return records


def save_alarm_records(path: Path, records: List[Dict[str, Any]]) -> None:
    """Reescribe el archivo completo y lo reemplaza de una vez."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records)
    temporary = path.with_suffix(".jsonl.tmp")
    temporary.write_text(payload, encoding="utf-8")
    temporary.replace(path)


def same_alarm_episode(record: Dict[str, Any], event: Dict[str, Any]) -> bool:
    """La misma alarma del mismo sitio, abierta en la misma hora."""
    return (
        record.get("ps_id") == event.get("ps_id")
        and record.get("alarm_id") == event.get("alarm_id")
        and record.get("started_at") == event.get("started_at")
    )


def publish_alarm_file(
    path: Path,
    events: List[Dict[str, Any]],
    now: datetime,
    retain_normal_minutes: int,
    hybrain_url: Optional[str] = None,
) -> int:
    """
    Publica confirmaciones y cierres en el archivo anual.

    Una confirmacion se agrega una sola vez, con requiere_ot en true.
    Al confirmar tambien intenta POST a HYBRAIN (si hay URL); un fallo de
    red no evita guardar el JSONL.
    Al volver a normal: status=normal, requiere_ot=false y cleared_at.
    Tras retain_normal_minutes (15 por defecto) la linea se borra del JSONL.
    Si ya hay una confirmada para el mismo sitio y la misma alarma, no se
    agrega otra: la recaida durante el levantamiento no duplica el aviso.
    """
    records = load_alarm_records(path)
    added = 0
    changed = False
    target_url = hybrain_url if hybrain_url is not None else load_hybrain_url()

    # Migracion: cierres viejos con requiere_ot true pasan a false para poder limpiarse.
    for record in records:
        if record.get("status") == "normal" and record.get("requiere_ot") is True:
            record["requiere_ot"] = False
            changed = True

    for event in events:
        status = event.get("status")
        if status == "confirmed":
            already_open = any(
                record.get("ps_id") == event.get("ps_id")
                and record.get("alarm_id") == event.get("alarm_id")
                and record.get("status") == "confirmed"
                for record in records
            )
            already_written = any(same_alarm_episode(record, event) for record in records)
            if already_open or already_written:
                continue
            records.append(event)
            added += 1
            changed = True
            post_alarm_to_hybrain(event, target_url)
        elif status == "normal":
            for record in records:
                same_episode = same_alarm_episode(record, event)
                same_open_alarm = (
                    record.get("ps_id") == event.get("ps_id")
                    and record.get("alarm_id") == event.get("alarm_id")
                    and record.get("status") == "confirmed"
                )
                if record.get("status") == "confirmed" and (same_episode or same_open_alarm):
                    record["status"] = "normal"
                    record["cleared_at"] = event.get("cleared_at")
                    record["requiere_ot"] = False
                    changed = True
                    break
    kept: List[Dict[str, Any]] = []
    now_utc = now.astimezone(timezone.utc)
    for record in records:
        status = record.get("status")
        cleared_at = record.get("cleared_at")
        if status == "normal" and cleared_at:
            age_minutes = (now_utc - to_utc_datetime(cleared_at)).total_seconds() / 60.0
            if age_minutes + 0.1 >= retain_normal_minutes:
                changed = True
                continue
            # Gracia: se conserva en normal + requiere_ot false hasta cumplir el tiempo.
            record["requiere_ot"] = False
            kept.append(record)
            continue
        if status == "confirmed":
            kept.append(record)
            continue
        if record.get("requiere_ot") is False:
            changed = True
            continue
        kept.append(record)
    if changed:
        save_alarm_records(path, kept)
    return added


def import_open_daily_alarms(alarms_dir: Path, year_path: Path, state: Dict[str, Any]) -> None:
    """Copia al archivo anual las confirmaciones diarias que siguen abiertas en la memoria."""
    records = load_alarm_records(year_path)
    existing = {
        (record.get("ps_id"), record.get("alarm_id"), record.get("started_at"))
        for record in records
    }
    changed = False
    for daily in sorted(alarms_dir.glob("alarms_*.jsonl")):
        if not daily.name[7:15].isdigit() or len(daily.stem) != len("alarms_20261110"):
            continue
        for line in daily.read_text(encoding="utf-8-sig").splitlines():
            if not line.strip():
                continue
            event = json.loads(line)
            if event.get("status") != "confirmed":
                continue
            key = (event.get("ps_id"), event.get("alarm_id"), event.get("started_at"))
            if key in existing:
                continue
            episode = (
                state.get("sites", {})
                .get(event.get("ps_id"), {})
                .get("episodes", {})
                .get(event.get("alarm_id"), {})
            )
            if episode.get("status") in ("confirmed", "lifted") and episode.get("notified"):
                records.append(event)
                existing.add(key)
                changed = True
    if changed:
        save_alarm_records(year_path, records)


def write_jsonl(events: Iterable[Dict[str, Any]], output_path: Path) -> int:
    """Escribe eventos JSON en formato JSON Lines: una alarma por linea."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output_path.open("a", encoding="utf-8") as fh:
        for event in events:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            count += 1
    return count


def build_demo_dataframe(site: Site) -> pd.DataFrame:
    """
    Simula dos episodios dentro de la ventana de descarga.

    00:15 critica y 00:30 recuperada: se descarta.
    01:00 normal, 01:15 critica, 01:30 continua y 01:45 confirma.
    02:00 el sitio se levanta y 02:15 vuelve a caer: evaluacion nueva.
    A la 01:45 la muestra de la 01:00 ya queda fuera de la ventana.
    """
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 0, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 0, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 1, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 1, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 1, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 1, 45, tzinfo=timezone_site),
        datetime(2026, 11, 4, 2, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 2, 15, tzinfo=timezone_site),
    ]
    loads = [0.0, 2.0, 2.0, 0.0, 0.0, 0.0, 1.5, 1.5]
    socs = [0.9, 55.0, 80.0, 0.9, 0.8, 0.7, 40.0, 0.6]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": loads,
            "dcLoadPower": loads,
            "solarChargerPower": [0.0] * len(times),
            "batteryStateOfCharge": socs,
            "batteryVoltage": [46.0] * len(times),
            "batteryCurrent": [-10.0] * len(times),
            "edgeOfflineAlarm": [1, 0, 0, 1, 1, 1, 0, 1],
        }
    )


def build_demo_solar_dataframe(site: Site) -> pd.DataFrame:
    """Simula un off-grid de dia: solar en cero con carga viva no abre; con carga caida confirma."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 9, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 9, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 45, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [1.5, 1.5, 1.4, 0.0, 0.0, 0.0],
            "solarChargerPower": [1.2, 0.0, 2.0, 0.0, 0.0, 0.0],
            "batteryStateOfCharge": [80, 78, 82, 0.9, 0.8, 0.7],
            "edgeOfflineAlarm": [0, 0, 0, 0, 0, 0],
        }
    )


def build_demo_soc_dataframe(site: Site) -> pd.DataFrame:
    """Simula solar produciendo: con carga viva no abre; con carga caida confirma a los 30 minutos."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 9, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 9, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 30, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [4.2, 4.2, 0.0, 0.0, 0.0],
            "solarChargerPower": [3.2, 3.2, 1.4, 1.4, 1.3],
            "batteryStateOfCharge": [35.3, 34.6, 0.9, 0.8, 0.7],
            "edgeOfflineAlarm": [0, 0, 0, 0, 0],
        }
    )


def build_demo_grid_dataframe(site: Site) -> pd.DataFrame:
    """Simula un on-grid: carga viva no abre; carga en cero confirma, aunque la red tambien este en cero."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 11, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 11, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 12, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 12, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 12, 30, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [3.0, 3.0, 0.0, 0.0, 0.0],
            "gridPower": [0.02, 2.0, 0.01, 0.0, 0.0],
            "batteryStateOfCharge": [50.0, 48.0, 0.9, 0.8, 0.7],
            "batteryCurrent": [-8.0, 4.0, -1.0, -0.2, 0.0],
            "edgeOfflineAlarm": [0, 0, 0, 0, 0],
        }
    )


def build_demo_generator_dataframe(site: Site) -> pd.DataFrame:
    """Simula de noche: generador entregando no abre; sin entrega y sin carga confirma."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 20, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 20, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 30, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [1.5, 0.0, 0.0, 0.0, 0.0],
            "generatorPower": [0.0, 2.5, 0.0, 0.0, 0.0],
            "generatorRuntime": [10.0, 10.2, 10.2, 10.2, 10.2],
            "solarChargerPower": [0.0, 0.0, 0.0, 0.0, 0.0],
            "batteryStateOfCharge": [40.0, 40.0, 40.0, 30.0, 20.0],
            "edgeOfflineAlarm": [0, 0, 0, 0, 0],
        }
    )


def build_demo_load_dataframe(site: Site) -> pd.DataFrame:
    """Simula de noche: carga viva no abre; carga en cero con comunicacion confirma."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 20, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 20, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 30, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [4.0, 3.5, 0.0, 0.0, 0.0],
            "solarChargerPower": [0.0, 0.0, 0.0, 0.0, 0.0],
            "batteryStateOfCharge": [40.0, 40.0, 40.0, 40.0, 40.0],
            "edgeOfflineAlarm": [0, 0, 0, 0, 0],
        }
    )


def build_demo_offline_dataframe(site: Site) -> pd.DataFrame:
    """Simula de noche: silencio con datos sanos no abre; silencio tras carga en cero confirma."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 20, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 20, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 20, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 20, 45, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 21, 15, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [3.0, 3.0, 0.0, 0.0, 0.0, 0.0],
            "solarChargerPower": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            "batteryStateOfCharge": [40.0, 40.0, 40.0, 40.0, 40.0, 40.0],
            "edgeOfflineAlarm": [0, 1, 0, 1, 1, 1],
        }
    )


def build_demo_soc_night_dataframe(site: Site) -> pd.DataFrame:
    """Simula de noche: SOC en 1% con carga viva confirma; a las 08:00 sale de la ventana."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 1, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 1, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 1, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 7, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 7, 45, tzinfo=timezone_site),
        datetime(2026, 11, 4, 8, 0, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [3.0, 3.0, 3.0, 3.0, 3.0, 3.0],
            "solarChargerPower": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            "batteryStateOfCharge": [0.8, 0.7, 0.6, 0.8, 0.8, 0.8],
            "edgeOfflineAlarm": [0, 0, 0, 0, 0, 0],
        }
    )


def build_demo_generator_delivers_dataframe(site: Site) -> pd.DataFrame:
    """Simula un generador entregando: con el sitio sano no abre; con SOC en 1% confirma."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 10, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 30, tzinfo=timezone_site),
        datetime(2026, 11, 4, 10, 45, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [2.0, 2.0, 2.0, 2.0],
            "generatorPower": [3.0, 2.5, 2.4, 2.2],
            "gridPower": [2.0, 2.0, 2.0, 2.0],
            "solarChargerPower": [1.5, 1.5, 1.5, 1.5],
            "batteryStateOfCharge": [40.0, 0.8, 0.7, 0.6],
            "edgeOfflineAlarm": [0, 0, 0, 0],
        }
    )


def build_demo_no_backup_dataframe(site: Site) -> pd.DataFrame:
    """Simula un on-grid sin red, sin solar, con bateria quieta y carga en cero."""
    timezone_site = site_timezone(site.country)
    times = [
        datetime(2026, 11, 4, 11, 0, tzinfo=timezone_site),
        datetime(2026, 11, 4, 11, 15, tzinfo=timezone_site),
        datetime(2026, 11, 4, 11, 30, tzinfo=timezone_site),
    ]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(times, utc=True),
            "loadPower": [0.0, 0.0, 0.0],
            "gridPower": [0.0, 0.0, 0.0],
            "solarChargerPower": [0.0, 0.0, 0.0],
            "batteryCurrent": [0.2, 0.1, 0.0],
            "batteryStateOfCharge": [0.8, 0.7, 0.6],
            "edgeOfflineAlarm": [0, 0, 0],
        }
    )


def run_demo_alarm(args: argparse.Namespace) -> int:
    """Recorre la ventana movil simulada y debe confirmar una sola alarma."""
    output_dir = Path(args.output_dir)
    log_path = setup_logging()
    LOGGER.info("DEMO | ventana movil de 30 min | ciclo cada 15 min")

    site = Site(
        ps_id="demo_offgrid_soc_critico",
        hyforce_code="DEMO001",
        official_name="DEMO OFF-GRID SOC CRITICO",
        country="GT",
        topology="OFF-GRID",
    )
    memory = site_memory({"sites": {}}, site.ps_id)
    events, rows = process_new_samples(site, build_demo_dataframe(site), memory, DEFAULT_THRESHOLDS)
    for row in rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )

    solar_site = Site(
        ps_id="demo_offgrid_sin_solar",
        hyforce_code="DEMO002",
        official_name="DEMO OFF-GRID SIN SOLAR",
        country="CO",
        topology="OFF-GRID",
    )
    solar_memory = site_memory({"sites": {}}, solar_site.ps_id)
    solar_events, solar_rows = process_new_samples(
        solar_site,
        build_demo_solar_dataframe(solar_site),
        solar_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO solar | ventana 08:00-17:00")
    for row in solar_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(solar_events)

    soc_site = Site(
        ps_id="demo_offgrid_soc_sin_subir",
        hyforce_code="DEMO003",
        official_name="DEMO OFF-GRID SOC SIN SUBIR",
        country="CO",
        topology="OFF-GRID",
    )
    soc_memory = site_memory({"sites": {}}, soc_site.ps_id)
    soc_events, soc_rows = process_new_samples(
        soc_site,
        build_demo_soc_dataframe(soc_site),
        soc_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO servicio | solar produciendo y carga caida")
    for row in soc_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(soc_events)

    grid_site = Site(
        ps_id="demo_ongrid_sin_red",
        hyforce_code="DEMO004",
        official_name="DEMO ON-GRID SIN RED",
        country="CO",
        topology="ON-GRID",
    )
    grid_memory = site_memory({"sites": {}}, grid_site.ps_id)
    grid_events, grid_rows = process_new_samples(
        grid_site,
        build_demo_grid_dataframe(grid_site),
        grid_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO carga on-grid | comunicacion activa y loadPower en cero")
    for row in grid_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(grid_events)

    generator_site = Site(
        ps_id="demo_generador_sin_respaldo",
        hyforce_code="DEMO005",
        official_name="DEMO GENERADOR SIN RESPALDO",
        country="CO",
        topology="OFF-GRID",
    )
    generator_memory = site_memory({"sites": {}}, generator_site.ps_id)
    generator_events, generator_rows = process_new_samples(
        generator_site,
        build_demo_generator_dataframe(generator_site),
        generator_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO generador | sin entrega cuando el sitio ya no sostiene el servicio")
    for row in generator_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(generator_events)

    load_site = Site(
        ps_id="demo_carga_caida",
        hyforce_code="DEMO006",
        official_name="DEMO CARGA CAIDA",
        country="CO",
        topology="OFF-GRID",
    )
    load_memory = site_memory({"sites": {}}, load_site.ps_id)
    load_events, load_rows = process_new_samples(
        load_site,
        build_demo_load_dataframe(load_site),
        load_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO carga | comunicacion activa y loadPower en cero")
    for row in load_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(load_events)

    offline_site = Site(
        ps_id="demo_sin_comunicacion",
        hyforce_code="DEMO007",
        official_name="DEMO SIN COMUNICACION",
        country="CO",
        topology="OFF-GRID",
    )
    offline_memory = site_memory({"sites": {}}, offline_site.ps_id)
    offline_events, offline_rows = process_new_samples(
        offline_site,
        build_demo_offline_dataframe(offline_site),
        offline_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO offline | silencio solo si el ultimo dato ya era critico")
    for row in offline_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(offline_events)

    night_site = Site(
        ps_id="demo_soc_noche_en_linea",
        hyforce_code="DEMO008",
        official_name="DEMO SOC NOCHE EN LINEA",
        country="CO",
        topology="OFF-GRID",
    )
    night_memory = site_memory({"sites": {}}, night_site.ps_id)
    night_events, night_rows = process_new_samples(
        night_site,
        build_demo_soc_night_dataframe(night_site),
        night_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO SOC noche | off-grid en linea con SOC en 1 por ciento")
    for row in night_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(night_events)

    delivering_site = Site(
        ps_id="demo_generador_entrega_sin_servicio",
        hyforce_code="DEMO009",
        official_name="DEMO GENERADOR ENTREGA SIN SERVICIO",
        country="CO",
        topology="ON-GRID",
    )
    delivering_memory = site_memory({"sites": {}}, delivering_site.ps_id)
    delivering_events, delivering_rows = process_new_samples(
        delivering_site,
        build_demo_generator_delivers_dataframe(delivering_site),
        delivering_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO generador entrega | hay potencia de generador y el sitio sigue sin servicio")
    for row in delivering_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(delivering_events)

    backup_site = Site(
        ps_id="demo_ongrid_sin_respaldo",
        hyforce_code="DEMO010",
        official_name="DEMO ON-GRID SIN RESPALDO",
        country="CO",
        topology="ON-GRID",
    )
    backup_memory = site_memory({"sites": {}}, backup_site.ps_id)
    backup_events, backup_rows = process_new_samples(
        backup_site,
        build_demo_no_backup_dataframe(backup_site),
        backup_memory,
        DEFAULT_THRESHOLDS,
    )
    LOGGER.info("DEMO sin respaldo | red y solar en cero, bateria quieta y carga caida")
    for row in backup_rows:
        LOGGER.info(
            "DEMO | %s | %s | %s | hora_sitio=%s | estado=%s | ventana=%s",
            row["sitio"],
            row["pais"],
            row["topologia"],
            row["hora_sitio"],
            row["estado"],
            row["ventana"],
        )
    events.extend(backup_events)

    output_file = output_dir / f"demo_alarm_{local_now().strftime('%Y%m%d_%H%M%S')}.jsonl"
    total_events = write_jsonl(events, output_file)
    LOGGER.info("DEMO resumen | eventos_json=%s | archivo=%s | log=%s", total_events, output_file, log_path)
    return total_events


def log_plain(message: str = "") -> None:
    """Escribe una linea de tabla sin la hora automatica del logger."""
    saved = []
    plain = logging.Formatter("%(message)s")
    for handler in LOGGER.handlers:
        saved.append(handler.formatter)
        handler.setFormatter(plain)
    LOGGER.info(message)
    for handler, formatter in zip(LOGGER.handlers, saved):
        handler.setFormatter(formatter)


TABLE_COLUMNS = [
    ("Sitio", "sitio", 16),
    ("Pais", "pais", 4),
    ("Topo", "topologia", 8),
    ("Hora", "hora_sitio", 9),
    ("Estado", "estado", 30),
    ("Tipo alarma", "tipo_alarma", 32),
    ("Alarma", "alarma", 44),
    ("Comparacion", "comparacion", 22),
    ("Ventana de incidente", "ventana_incidente", 20),
    ("Ventana Actual", "ventana", 14),
    ("Dato actual", "dato_actual", 16),
]

DISPLAY_ESTADO = {
    "EVALUACION_ABIERTA": "ABIERTA (En revision)",
    "EVALUACION_CONTINUA": "CONTINUA (En revision)",
    "EVALUACION_REINICIADA": "REINICIADA",
    "ALARMA_CONFIRMADA": "CONFIRMADA - NOTIFICADO (Incidente activo)",
    "YA_NOTIFICADA": "CONFIRMADA - NOTIFICADO (Incidente activo)",
    "SITIO_LEVANTADO": "SITIO LEVANTADO(Vuelta a Normalidad)",
    "DESCARTADA": "DESCARTADA(Vuelta a Normalidad)",
    "SIN_PUNTOS_NUEVOS": "SIN_DATOS",
}


def wrap_cell(text: str, width: int) -> List[str]:
    """Parte un texto largo dentro del ancho de su columna."""
    words = str(text).split()
    if not words:
        return [""]
    lines: List[str] = []
    current = ""
    for word in words:
        while len(word) > width:
            if current:
                lines.append(current)
                current = ""
            lines.append(word[:width])
            word = word[width:]
        if not word:
            continue
        candidate = word if not current else f"{current} {word}"
        if len(candidate) <= width:
            current = candidate
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def table_width() -> int:
    """Ancho total de la tabla, incluyendo los separadores de columna."""
    return sum(width for _, _, width in TABLE_COLUMNS) + (3 * (len(TABLE_COLUMNS) - 1))


def format_table_block(row: Dict[str, str]) -> List[str]:
    """
    Arma la ficha de un sitio.

    El nombre, el pais, la topologia y la hora salen solo en la primera linea.
    Si el estado o la alarma no caben, siguen en la misma columna debajo.
    """
    wrapped: List[List[str]] = []
    for _, key, width in TABLE_COLUMNS:
        text = str(row.get(key, ""))
        if key == "estado":
            text = DISPLAY_ESTADO.get(text, text)
        wrapped.append(wrap_cell(text, width))
    height = max(len(lines) for lines in wrapped)
    first_line_only = {"pais", "topologia", "hora_sitio"}
    lines = []
    for index in range(height):
        cells = []
        for column, (_, key, width) in enumerate(TABLE_COLUMNS):
            if index > 0 and key in first_line_only:
                piece = ""
            elif index < len(wrapped[column]):
                piece = wrapped[column][index]
            else:
                piece = ""
            cells.append(piece.ljust(width))
        lines.append(" | ".join(cells).rstrip())
    return lines


def log_table_header(reviewed_at: datetime) -> None:
    """Explica la hora de la revision y los titulos de cada columna."""
    header = {key: title for title, key, _ in TABLE_COLUMNS}
    log_plain("")
    log_plain(f"Hora revision: {reviewed_at.strftime('%Y-%m-%d %H:%M:%S')} | hora local de esta terminal")
    log_plain("Hora sitio: hora local del pais del sitio, la que usa la regla de la alarma")
    for line in format_table_block(header):
        log_plain(line)
    log_plain("-" * table_width())


def summary_bucket(estado: str) -> str:
    """Agrupa el estado visible de la tabla para el resumen del ciclo."""
    if estado in ("SIN_PUNTOS_NUEVOS", "SIN_DATOS"):
        return "SIN_PUNTOS_NUEVOS"
    if estado == "ERROR":
        return "ERROR"
    if "LEVANTADO" in estado:
        return "SITIO_LEVANTADO"
    if "CONFIRM" in estado:
        return "ALARMA_CONFIRMADA"
    if any(word in estado for word in ("CONTINUA", "ABIERTA", "REINICIO")):
        return "EVALUACION_CONTINUA"
    if "DESCART" in estado:
        return "DESCARTADA"
    return "NORMAL"


def log_site_row(row: Dict[str, str]) -> None:
    """Muestra un sitio y lo cierra con una linea, sin repetir su nombre."""
    for line in format_table_block(row):
        log_plain(line)
    log_plain("-" * table_width())


def run_once(args: argparse.Namespace) -> int:
    """
    Ejecuta un ciclo completo de los 16 sitios.

    Lee el token, conecta a HYNET, baja telemetria, evalua alarmas y guarda.
    alarm_state.json recuerda el seguimiento. alarmas/alarms_YYYY.jsonl
    publica la confirmacion; al cerrar pone normal+requiere_ot false y borra
    la linea 15 minutos despues (sample_minutes).
    """
    output_dir = Path(args.output_dir)
    log_path = setup_logging()
    state_path = output_dir / "alarm_state.json"
    thresholds = dict(DEFAULT_THRESHOLDS)
    thresholds["sample_minutes"] = args.sample_minutes
    thresholds["persistence_minutes"] = args.window_minutes

    LOGGER.info("Iniciando ciclo HYNET para HYBRAIN")
    LOGGER.info(
        "Config | ciclo=%s min | ventana_movil=%s min | estado=%s",
        args.sample_minutes,
        args.window_minutes,
        state_path,
    )

    if args.reset_state and state_path.exists():
        state_path.unlink()
        LOGGER.info("Memoria de evaluaciones reiniciada")

    # El token sale de .env o de HYNET_API_TOKEN. No se imprime.
    token = load_api_token()
    if not token:
        raise RuntimeError("Falta token HYNET.")
    LOGGER.info("Token HYNET disponible")
    hybrain_url = load_hybrain_url()
    LOGGER.info("HYBRAIN_URL | %s", hybrain_url)

    sites = load_sites(Path(args.sites_file))
    headers = build_headers(token)
    LOGGER.info("Sitios piloto cargados: %s", len(sites))
    LOGGER.info("Conectando con HYNET...")
    total_hynet_sites = check_hynet_connection(headers)
    LOGGER.info("Conexion HYNET OK | directorio_sitios=%s", total_hynet_sites)

    end_local = local_now()
    alarms_dir = Path(args.alarms_dir)
    alarms_dir.mkdir(parents=True, exist_ok=True)
    output_file = alarm_year_path(alarms_dir, end_local)
    state = load_state(state_path)
    import_open_daily_alarms(alarms_dir, output_file, state)
    backfill_incident_comparisons(state, output_file)
    total_events = 0
    summary = {
        "NORMAL": 0,
        "EVALUACION_ABIERTA": 0,
        "EVALUACION_CONTINUA": 0,
        "EVALUACION_REINICIADA": 0,
        "DESCARTADA": 0,
        "ALARMA_CONFIRMADA": 0,
        "YA_NOTIFICADA": 0,
        "RECUPERADA": 0,
        "SITIO_LEVANTADO": 0,
        "SIN_PUNTOS_NUEVOS": 0,
        "ERROR": 0,
    }
    log_table_header(end_local)

    for site in sites:
        try:
            memory = site_memory(state, site.ps_id)
            last_processed = memory.get("last_processed_time")
            only_latest = not last_processed
            if last_processed:
                last_dt = to_utc_datetime(last_processed)
                gap_minutes = (end_local.astimezone(timezone.utc) - last_dt).total_seconds() / 60.0
                # Una pausa mayor a un ciclo no recorre el historial. Solo la muestra de esta hora.
                if gap_minutes > args.sample_minutes + 5:
                    only_latest = True
                    start_local = end_local - timedelta(minutes=args.sample_minutes)
                    LOGGER.info(
                        "Pausa de %.0f min en %s: se evalua solo la muestra mas reciente",
                        gap_minutes,
                        site.official_name,
                    )
                else:
                    start_local = last_dt.astimezone(LOCAL_TIMEZONE_OFFSET)
            else:
                start_local = end_local - timedelta(minutes=args.sample_minutes)

            df = fetch_site_telemetry(
                site=site,
                headers=headers,
                start_local=start_local,
                end_local=end_local,
                sample_minutes=args.sample_minutes,
            )
            if only_latest and not df.empty:
                latest_time = df["time"].max()
                df = df.loc[df["time"] == latest_time].copy()
            events, rows = process_new_samples(site, df, memory, thresholds)
            total_events += publish_alarm_file(
                output_file,
                events,
                end_local,
                args.sample_minutes,
                hybrain_url=hybrain_url,
            )
            if rows:
                final_row = rows[-1]
            else:
                final_row = {
                    "sitio": site.official_name,
                    "pais": site.country,
                    "topologia": site.topology,
                    "hora_sitio": "sin dato",
                    "estado": "SIN_PUNTOS_NUEVOS",
                    "alarma": "-",
                    "comparacion": "-",
                    "ventana_incidente": "-",
                    "ventana": "sin_puntos",
                    "dato_actual": "-",
                }
            summary[summary_bucket(final_row["estado"])] = summary.get(summary_bucket(final_row["estado"]), 0) + 1
            log_site_row(final_row)
            save_state(state_path, state)
        except Exception as exc:
            summary["ERROR"] += 1
            log_site_row(
                {
                    "sitio": site.official_name,
                    "pais": site.country,
                    "topologia": site.topology,
                    "hora_sitio": "error",
                    "estado": "ERROR",
                    "alarma": "-",
                    "comparacion": "-",
                    "ventana_incidente": "-",
                    "ventana": "sin_puntos",
                    "dato_actual": "-",
                }
            )
            LOGGER.exception("Error procesando ps_id=%s: %s", site.ps_id, exc)

    publish_alarm_file(output_file, [], end_local, args.sample_minutes, hybrain_url=hybrain_url)
    in_follow_up = (
        summary["EVALUACION_ABIERTA"]
        + summary["EVALUACION_CONTINUA"]
        + summary["EVALUACION_REINICIADA"]
    )
    log_plain(
        "Resumen | sitios={sites} | normales={normal} | en_seguimiento={follow} | "
        "confirmadas={confirmed} | levantados={lifted} | descartadas={discarded} | sin_datos={empty} | errores={errors}".format(
            sites=len(sites),
            normal=summary["NORMAL"] + summary["RECUPERADA"],
            follow=in_follow_up,
            confirmed=summary["ALARMA_CONFIRMADA"] + summary["YA_NOTIFICADA"],
            lifted=summary["SITIO_LEVANTADO"],
            discarded=summary["DESCARTADA"],
            empty=summary["SIN_PUNTOS_NUEVOS"],
            errors=summary["ERROR"],
        )
    )
    LOGGER.info(
        "Archivos | alarmas_jsonl=%s | estado=%s | log=%s",
        output_file,
        state_path,
        log_path,
    )
    return total_events


def next_aligned_run(now: datetime, sample_minutes: int, lag_minutes: int = 1) -> datetime:
    """
    Siguiente consulta un minuto despues de cada corte.

    Con ciclos de 15 minutos las horas fijas son :01, :16, :31 y :46.
    Si el ciclo termina despues de una cita, salta a la siguiente.
    """
    if sample_minutes <= 0 or sample_minutes > 60:
        raise ValueError("sample_minutes debe estar entre 1 y 60.")
    local_now = now.astimezone(LOCAL_TIMEZONE_OFFSET).replace(microsecond=0)
    slots = list(range(lag_minutes, 60, sample_minutes))
    day_start = local_now.replace(hour=0, minute=0, second=0)
    for day_offset in (0, 1):
        base_day = day_start + timedelta(days=day_offset)
        for hour in range(24):
            for slot in slots:
                candidate = base_day + timedelta(hours=hour, minutes=slot)
                if candidate > local_now:
                    return candidate
    return local_now + timedelta(minutes=sample_minutes)


def build_parser() -> argparse.ArgumentParser:
    """Define los argumentos disponibles desde terminal."""
    parser = argparse.ArgumentParser(description="Ingesta HYNET y generacion de alarmas para HYBRAIN.")
    parser.add_argument("--sites-file", default=str(DEFAULT_SITES_FILE), help="Ruta a SITIOS.xlsx.")
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT_DIR), help="Carpeta de la memoria alarm_state.json.")
    parser.add_argument("--alarms-dir", default=str(DEFAULT_ALARMS_DIR), help="Carpeta de los JSON diarios de alarmas.")
    parser.add_argument("--sample-minutes", type=int, default=15, help="Cada cuantos minutos se consulta HYNET.")
    parser.add_argument("--window-minutes", type=int, default=30, help="Ventana movil para confirmar una alarma.")
    parser.add_argument("--demo-alarm", action="store_true", help="Simula descarte y confirmacion de ALM-ENER-01.")
    parser.add_argument("--loop", action="store_true", help="Repite el ciclo a las :01, :16, :31 y :46.")
    parser.add_argument("--reset-state", action="store_true", help="Borra la memoria de evaluaciones antes de correr.")
    return parser


def ensure_console_logging() -> None:
    """Muestra el aviso de la proxima hora fija antes de abrir el log del ciclo."""
    LOGGER.setLevel(logging.INFO)
    if LOGGER.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    LOGGER.addHandler(handler)


def main() -> int:
    """
    Arranque del script.

    --demo-alarm corre datos simulados y termina.
    Sin --loop hace un solo ciclo y termina.
    Con --loop duerme hasta la siguiente cita :01, :16, :31 o :46 y repite run_once.
    """
    parser = build_parser()
    args = parser.parse_args()
    if args.demo_alarm:
        run_demo_alarm(args)
        return 0

    if args.loop:
        ensure_console_logging()

    while True:
        if args.loop:
            next_run = next_aligned_run(local_now(), args.sample_minutes)
            wait_seconds = (next_run - local_now()).total_seconds()
            LOGGER.info("Proxima consulta: %s", next_run.strftime("%Y-%m-%d %H:%M:%S"))
            if wait_seconds > 0:
                time.sleep(wait_seconds)
        run_once(args)
        if not args.loop:
            return 0


if __name__ == "__main__":
    raise SystemExit(main())
