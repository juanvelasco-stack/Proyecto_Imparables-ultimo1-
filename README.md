# HYNET Alarm Ingestion → HYBRAIN

Piloto operativo de **ingesta de telemetría HYNET** y **generación de alarmas energéticas** para **16 sitios** (CO / GT / HN), con publicación a **HYBRAIN** (Telegram / OT Hyforce).

> **Para un agente Cursor nuevo:** lee primero la sección [Contexto para el agente](#contexto-para-el-agente-cursor). Este README es la fuente de verdad del estado del piloto (nov 2026).

---

## Contexto para el agente Cursor

### Qué es este proyecto
- Script monolítico Python: `hynet_alarm_ingestion.py`.
- Ciclo cada **15 min** (`:01`, `:16`, `:31`, `:46` con `--loop`).
- Evalúa **12 alarmas** (`ALM-ENER-01` … `ALM-ENER-12` / A01–A12).
- Persistencia **30 min** antes de confirmar apertura o cierre.
- Al confirmar: escribe `alarmas/alarms_YYYY.jsonl` y hace **POST** a `HYBRAIN_URL`.
- Al cerrar: `status=normal` + `requiere_ot=false` + `cleared_at`; la línea se **borra a los 15 min**.
- Alarmas con **ventana horaria**: fuera de ventana no se cierra el incidente ni se crea OT nueva.
- Memoria entre ciclos: `output/alarm_state.json`.
- Modelo **deductivo** (topología + horario local + señales). **A12 es predictiva** (SOC bajo pre-noche).

### Qué NO hacer sin pedirlo
- No hardcodear el token en el `.py`.
- No borrar `SITIOS.xlsx`, `.env`, `output/` ni `alarmas/` sin confirmación.
- No cambiar umbrales globales sin validar con NOC/negocio.
- No inventar alarmas nuevas sin mapear operación del sitio.
- Commits solo si el usuario lo pide explícitamente.

### Tareas típicas que el usuario pedirá
1. Ajustar reglas A01–A12 / excepciones por sitio.
2. Revisar logs `logs/run_*.log` y `alarmas/alarms_2026.jsonl`.
3. Mejorar textos de la columna Alarma (`describe_alarm`).
4. Payload HYBRAIN (`build_hybrain_payload` / `post_alarm_to_hybrain`).
5. Escala a más sitios usando el Excel NOC `Mapeo_Operacion_Sitios_NOC.xlsx`.
6. Documentación / matrices Excel (`Matriz_Alarmas_HYNET_HYBRAIN.xlsx` si existe).

### Decisiones de negocio ya tomadas (no revertir sin preguntar)
- **Null ≠ cero.** Null → A11. Cero de carga → A04 (on-grid) / A06 (off-grid).
- **SOC no abre A01–A11** como trigger general; A12 sí usa SOC ≤ 1%.
- **Corriente de batería:** negativo = descarga; ≥ 0 = no descarga (A01/A08 off-grid). On-grid A08 usa `|I| ≤ 1 A` (reposo).
- **A08 on-grid:** no abrir solo porque `solar < carga`. Requiere solar ≤ 0.05, red 0–0.05, gen 0/ausente, I ≈ 0.
- **A08 near-zero solar** (solo si solar ≤ 0.05): **CUN7009** y **Los Tres Pinos** (solar &lt; carga con producción es normal).
- **A12:** solo CUN7009 y GUI7016, 15:00–&lt;19:00, SOC ≤ 1%, severidad **MAJOR**. A01–A11 = **CRITICAL**.
- **GUI7016:** carga esperada 05:00–15:00; solar desde 05:00 hasta &lt;16:00. Hay duda de negocio sobre A12 si el sitio no opera de noche (solar ~4am–4pm) — validar antes de quitar.
- **Ventana ≠ recuperación.** Fuera del horario de evaluación no se cierra un incidente confirmado (evita OT diaria por el mismo síntoma, p. ej. GUI7016 A11). El cierre solo cuenta **dentro** de ventana + 30 min sanos.
- **A07 (COMM_LOST)** no tiene ventana: cierra cuando vuelve online + 30 min sanos, a cualquier hora. No abre `A07` nueva si el sitio ya tiene `A11` confirmada sin telemetría principal (`carga=null` y `SOC=null`, o `carga=null` en `CUN7042`; evita OTs diarias por Edge oscilante en sitios inactivos como `MAG7002`). Si `A11` es solo parcial (p. ej. solo `red=null`), `A07` sí abre normal.
- **CUN7009 (madrugada):** carga esperada `05:00–01:00` y `SOC` en A11 ignorado de `01:00` a `06:00` (reposo nocturno).
- **JSONL al cerrar:** `status=normal` y `requiere_ot=false`. Tras **15 min** se elimina la línea. `lifted` es solo memoria interna (`alarm_state.json`), no va al JSONL.
- Payload HYBRAIN: campo `topología` **con tilde**, `severidad` en mayúsculas, **sin** `equipo`.
- `SITIOS.xlsx` vive **dentro** de `hynet_alarm_ingestion/` (no en el padre).
- Logs a archivo: `ENABLE_FILE_LOGS = True` (se puede suspender).

### Arranque rápido en PC nuevo
```powershell
cd "<ruta>\hynet_alarm_ingestion"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# Crear/editar .env: HYNET_API_TOKEN y HYBRAIN_URL
python .\hynet_alarm_ingestion.py --loop
```

Requiere: Python 3.10+, ZeroTier conectado si HYBRAIN está en `10.55.x.x`, y `SITIOS.xlsx` + `.env` presentes.

---

## Arquitectura

```text
SITIOS.xlsx
    │
    ▼
hynet_alarm_ingestion.py  ──ciclo 15 min──►  API HYNET
    │                                         /sites
    │                                         /ts/{ps_id}
    ├─► output/alarm_state.json     (memoria episodios)
    ├─► alarmas/alarms_YYYY.jsonl   (eventos confirmados)
    ├─► logs/run_YYYYMMDD_HHMMSS.log
    └─► POST HYBRAIN_URL            (/api/v1/alarmas/alerta)
              │
              ▼
         Telegram / OT Hyforce
```

### Flujo de un ciclo (`run_once`)
1. Carga token y sitios.
2. Prueba conexión HYNET `/sites`.
3. Por sitio: telemetría → flags A01–A12 → `advance_alarm_episode`.
4. Confirmación nueva → JSONL + POST HYBRAIN (una vez).
5. Guarda `alarm_state.json` y resumen en terminal/log.

### Estados de episodio
| Estado | Significado |
| --- | --- |
| idle / NORMAL | Sin condición |
| observing | Condición abierta; &lt; 30 min |
| descartada | Se recuperó antes de 30 min (o salió de ventana sin confirmar) |
| confirmed + notified | 30 min seguidos; JSONL + POST |
| ya notificada | Sigue crítica o fuera de ventana con OT abierta; no duplica POST |
| lifted | Condición cesó **dentro de ventana**; espera 30 min sanos (solo en `alarm_state.json`) |
| normal (cierre) | JSONL: `status=normal` + `requiere_ot=false` + `cleared_at`; se borra a los 15 min |

### Relojes
| Minutos | Parámetro | Uso |
| --- | --- | --- |
| 30 | `--window-minutes` | Confirmar apertura y confirmar cierre operativo |
| 15 | `--sample-minutes` | Ciclo de consulta; retención de la línea en `normal` antes de borrarla |

---

## Estructura de carpetas

```text
hynet_alarm_ingestion/
├── hynet_alarm_ingestion.py      # Motor principal
├── SITIOS.xlsx                   # 16 sitios piloto (obligatorio)
├── requirements.txt              # Dependencias pip
├── .env                          # Secretos locales (NO versionar)
├── README.md                     # Este archivo
├── .gitignore
├── output/
│   └── alarm_state.json          # Memoria entre ciclos
├── alarmas/
│   └── alarms_2026.jsonl         # Alarmas del año
├── logs/
│   └── run_*.log                 # Logs por ciclo
├── Mapeo_Operacion_Sitios_NOC.xlsx   # Formulario NOC (operación)
└── Matriz_Alarmas_HYNET_HYBRAIN.xlsx # Doc matriz (si existe)
```

---

## Dependencias

Archivo: `requirements.txt`

```text
pandas
requests
openpyxl
```

Instalación:

```powershell
pip install -r requirements.txt
```

---

## Configuración (`.env`)

```env
HYNET_API_TOKEN=...
HYBRAIN_URL=http://10.55.150.174:8000/api/v1/alarmas/alerta
```

- Token: header `Authorization: Token <valor>` hacia API Stellar/HYNET.
- HYBRAIN suele estar en red **ZeroTier** (`10.55.x.x`). Sin VPN, el POST falla pero el ciclo continúa.
- Default URL también está en código si falta la env.

---

## Cómo ejecutar

```powershell
cd "<ruta>\hynet_alarm_ingestion"

# Un ciclo
python .\hynet_alarm_ingestion.py

# Loop productivo
python .\hynet_alarm_ingestion.py --loop

# Borrar memoria de evaluaciones
python .\hynet_alarm_ingestion.py --reset-state

# Demo sin HYNET
python .\hynet_alarm_ingestion.py --demo-alarm
```

Opciones útiles: `--sites-file`, `--output-dir`, `--alarms-dir`, `--sample-minutes`, `--window-minutes`.

---

## Sitios piloto (16)

Leídos de `SITIOS.xlsx` (columnas: `Identificador hynet (ps_id)`, `Código Hyforce`, `Nombre Oficial`, `País`, `Topologia`, `Topología Operativa`).

| Sitio | País | Familia | Notas clave |
| --- | --- | --- | --- |
| CUN7042 | CO | OFF-GRID Full Solar | Cero carga 05–16; solar desde 05; sin A12; SOC vacío no se nombra |
| CUN7009 | CO | OFF-GRID Full Solar | Opera de noche; A08 solo solar≤0.05; A12 15–19 |
| BOY7022 | CO | OFF-GRID Full Solar | Sin A12; telemetría suele vacía → A11 |
| MAG7002 | CO | OFF-GRID Full Solar | Igual BOY |
| LOS TRES PINOS (QCH921) | GT | OFF-GRID Macro Solar | Cero/neg 09–17; solar desde 06; A08 solo solar≤0.05 |
| GUI7016 | CO | OFF-GRID Full Solar | Carga 05–15; solar 05–&lt;16; A12; load a menudo null |
| PLATO MOVIL | CO | ON-GRID | Sin gen |
| CAD7011 | CO | ON-GRID | Sin gen |
| COROZAL (S181) | CO | BadGrid / ON-GRID | Offline → A07 |
| 10 DE MAYO BARILLAS | GT | ON-GRID + gen | A05 aplica |
| FINCA MOJARRAS | GT | ON-GRID | Sin gen |
| EL PORTALITO | GT | ON-GRID | Sin gen |
| POLITRON | HN | ON-GRID + gen | A05 |
| ISLETAS | HN | ON-GRID + gen | A05 |
| EL CAJON | HN | ON-GRID + gen | Puede acumular A04+A05+A10 a la vez |
| CHIVANA | HN | Dual Completo + gen | A08 on-grid estricto |

Zonas horarias: **CO UTC−5**, **GT/HN UTC−6**.

Sitios con generador mapeados en código: 10 de Mayo, Politron, Isletas, El Cajón, Chivana.

---

## Catálogo de alarmas (A01–A12)

| ID | `tipo_alarma` | Severidad | Resumen |
| --- | --- | --- | --- |
| A01 | `OFFGRID_NIGHT_BATTERY_NOT_DELIVERING` | CRITICAL | Off-grid noche 17–08: carga viva, solar no cubre, I≥0 |
| A02 | `OFFGRID_NO_SOLAR` | CRITICAL | Día, solar≤0.05 y sitio sin servicio |
| A03 | `OFFGRID_SOLAR_NO_SERVICE` | CRITICAL | Día, solar&gt;0.05 y sitio sin servicio |
| A04 | `ONGRID_LOAD_DOWN` | CRITICAL | On-grid, carga 0–0.05 |
| A05 | `GENERATOR_NOT_BACKING` | CRITICAL | Con gen: debe respaldar y gen=0 |
| A06 | `OFFGRID_LOAD_DOWN` | CRITICAL | Off-grid, carga 0–0.05 en horario sitio |
| A07 | `COMM_LOST` | CRITICAL | `edgeOfflineAlarm=1` 30 min |
| A08 | `BATTERY_NOT_DELIVERING` | CRITICAL | Carga viva + batería no entrega (ver excepciones) |
| A09 | `GENERATOR_DELIVERS_NO_SERVICE` | CRITICAL | Gen&gt;0 y sitio sin servicio |
| A10 | `ONGRID_NO_BACKUP` | CRITICAL | On-grid sin red/solar/respaldo |
| A11 | `ONLINE_MISSING_DATA` | CRITICAL | En línea, falta medición esperada (null) |
| A12 | `OFFGRID_LOW_SOC_PRE_NIGHT` | MAJOR | CUN7009/GUI7016, 15–19, SOC≤1% |

Un sitio puede mostrar **varias alarmas a la vez** en la tabla (`tipo_alarma` unido con `+`). Solo las **confirmadas** van a JSONL/HYBRAIN.

### Umbrales default (`DEFAULT_THRESHOLDS`)
- Persistencia 30 min, muestra 15 min
- Carga caída / solar útil / red: **0.05 kW**
- Gen entregando: **0.10 kW**
- SOC extremo / A12: **1%**
- Batería reposo (A08 on-grid): **1 A**
- Solar default 08–17; noche A01 17–08; A12 15–19

---

## Payload JSON

### Local (`alarmas/alarms_YYYY.jsonl`) — una línea por evento
```json
{
  "sitio_codigo": "HN847",
  "tipo_alarma": "ONGRID_LOAD_DOWN",
  "pais": "HN",
  "requiere_ot": true,
  "detalle": "On-grid en linea con carga caida: (0 kW)",
  "timestamp": "2026-11-23T09:45:00-06:00",
  "evento_id": "HN847-ALM-ENER-04-2026-11-23T09:15:00-06:00",
  "topologia": "ON-GRID / Moto-Gen",
  "telemetria": {
    "load_kw": 0.0,
    "battery_soc": 69.2,
    "battery_voltage": 53.03,
    "battery_current": 2.15,
    "solar_kw": 0.272,
    "grid_kw": 0.0,
    "grid_present": null,
    "generator_kw": 0.0,
    "generator_running": null,
    "edge_offline": false
  },
  "ps_id": "hyb_el_cajon_-_hn847",
  "site_name": "EL CAJON",
  "alarm_id": "ALM-ENER-04",
  "status": "confirmed",
  "started_at": "2026-11-23T09:15:00-06:00",
  "confirmed_at": "2026-11-23T09:45:00-06:00",
  "cleared_at": null
}
```

### POST HYBRAIN
Igual que el local, más:
- `topología` (con tilde; se elimina `topologia`)
- `severidad`: `CRITICAL` o `MAJOR`
- sin campo `equipo`

Si HYBRAIN responde 200 pero Hyforce devuelve `VALIDATION_ERROR` al crear OT, el fallo suele ser **HYBRAIN→Hyforce**, no el POST de este script (revisar Trace ID / campos null / extras).

---

## Excel de mapeo NOC

`Mapeo_Operacion_Sitios_NOC.xlsx`

- Una hoja de trabajo: `Operacion_Sitios`
- Fila 1 = nombre columna, fila 2 = pregunta, fila 3 = ejemplo, desde fila 4 = sitios
- NOC llena **operación** (topología, equipos, horarios, umbrales, qué es/no es falla)
- NOC **no** llena alarmas A01–A12 ni variables de API (eso lo traduce ingeniería)

Objetivo: escalar reglas a más sitios sin hardcodear a ciegas.

---

## Señales HYNET usadas

`loadPower`, `solarChargerPower` (+ fallback `inverterArrayPower`), `batteryStateOfCharge`, `batteryCurrent`, `batteryVoltage`, `gridPower`, `generatorPower`, `edgeOfflineAlarm`, etc. (ver `HYNET_PARAMS` en el script).

API base: `https://api.stellar.newsunroad.com/api/v0`

---

## Checklist al migrar a otro computador

1. Copiar carpeta `hynet_alarm_ingestion/` completa (incluye `SITIOS.xlsx`).
2. Tener `.env` con `HYNET_API_TOKEN` y `HYBRAIN_URL` reales.
3. `pip install -r requirements.txt` (idealmente en venv).
4. Conectar ZeroTier si aplica.
5. Probar: `python hynet_alarm_ingestion.py` (un ciclo).
6. Productivo: `python hynet_alarm_ingestion.py --loop`.
7. Abrir Cursor en esa carpeta; el agente debe leer **este README** primero.

---

## Pendientes / tensiones abiertas (nov 2026)

- Validar si **GUI7016** debe seguir en **A12** (si no opera de noche, la premisa “autonomía pre-noche” puede no aplicar; el SOC/V muy bajos al atardecer igual son problema de día).
- Posible alinear horarios GUI7016 a **04:00–16:00** si NOC lo confirma.
- Escalamiento multi-sitio vía Excel NOC → reglas parametrizadas (hoy muchas excepciones están en código).
- Revisar con backend HYBRAIN qué campos del body acepta Hyforce (evitar `VALIDATION_ERROR` en OT).

---

## Historial útil de evolución

- De solo A01 → A01–A12 activas.
- Alarmas de `output/alarms_YYYYMMDD.jsonl` → `alarmas/alarms_YYYY.jsonl` anual.
- POST HYBRAIN con severidad + topología con tilde.
- A08 endurecida (on-grid + CUN7009 + Tres Pinos).
- Textos de Alarma humanizados (`describe_alarm` / A11 con `: Null`).
- `SITIOS.xlsx` movido dentro del paquete.
- Formulario NOC de operación creado.
- Ventanas horarias: fuera de ventana no cierra incidente ni OT nueva; A07 sí cierra a cualquier hora.
- Cierre JSONL: `normal` + `requiere_ot=false`; borrado tras 15 min de gracia.
- CUN7009: ventana de descanso en madrugada (`SOC` A11 ignorado 01:00–06:00; carga 05:00–01:00).
- A07 suprimida cuando ya existe A11 confirmada sin telemetría principal (`carga=null` y `SOC=null`), manteniendo A07 en A11 parcial.

Última actualización de este README: **2026-12-02**.
