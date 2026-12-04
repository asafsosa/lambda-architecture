# Reporte individual de mejora arquitectónica con apoyo de un LLM

## 1. Datos de identificación y versión evaluada

| Dato | Información |
|---|---|
| Nombre de quien entrega | Asaf Neftaly Sosa Ramírez |
| Grupo y equipo, si aplica | Individual · Ingeniería de Software (UAZ) |
| Repositorio o copia evaluada | `https://github.com/jrruiz68/lambda-architecture` (copia local `C:\Users\asafn\projects\college\lambda-architecture`) |
| Rama | `laboratorio-llm` |
| Commit inicial | `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (base original) · punto de control con cambios previos conservados: `3fece0d3c554ce729b84853c7dd7bcfef3f81313` (2026-12-03) |
| Commit final | `f07956272c206b4d248e67401279439d307e1e3b` (2026-12-03 — actualizar con el SHA del commit de código/pruebas antes del commit final de documentación) |
| Fecha de elaboración | 2026-12-03 |
| Agente/modelo y forma de acceso | Gemini (interfaz web conversacional con adjuntos de código; sin acceso directo a terminal local ni escritura directa en disco) |
| Sistema operativo usado | Microsoft Windows `[Versión 10.0.26300.9974]` (Windows 11) |

## 2. Resumen ejecutivo

- **Necesidad o problema observado:** En `data_sources/sensor_simulador.py`, el simulador ECG ejecutaba únicamente un ciclo infinito para `PACIENTE-100` cada `0.01s` sobre `ecg_raw`, sin aceptar parámetros por terminal, sin distinguir envíos confirmados de fallidos y sin liberar recursos del productor al terminar; esto obligaba a editar el código fuente para probar distintos pacientes o realizar envíos cortos.
- **Mejora propuesta e implementada:** Se implementó el **Reto A** agregando interfaz CLI en `data_sources/sensor_simulador.py` (`--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`), validación estricta de parámetros, confirmación por envío con conteo de muestras intentadas/confirmadas/fallidas y cierre ordenado (`flush`/`close`), junto con 6 pruebas unitarias en `tests/test_sensor_simulador.py`.
- **Resultado comprobado:** Pasaron las 6 pruebas unitarias con productor falso (`python -m unittest discover -s tests -v`, `OK` en `0.020s`), se verificó el rechazo controlado de `--max-samples 0` por CLI y se confirmaron 2 ejecuciones reales acotadas contra Kafka en Docker (`localhost:9092`) para `PRUEBA-A` y `PRUEBA-B` en el tópico aislado `ecg_raw_test` (`Intentadas: 5 | Confirmadas: 5 | Fallidas: 0` en ambos casos).
- **Limitación más importante:** No se ejecutó un consumidor leyendo `ecg_raw_test` ni se corrió la cadena completa hasta PostgreSQL/FastAPI durante esta validación (solo se confirmó la recepción por el broker Kafka), no se probó en Linux/macOS y `RECORD_PATH = "data/raw/100"` sigue dependiendo de ejecutarse desde la raíz del proyecto.

## 3. Estado inicial y alcance

### 3.1 Estado del proyecto antes de intervenir

- Commit y rama de partida: Rama `master` en el commit original `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`, desde la cual se creó la rama `laboratorio-llm` y el commit de punto de control `3fece0d3c554ce729b84853c7dd7bcfef3f81313` para resguardar los cambios previos.
- Cambios locales previos que se conservaron: Sustitución de `load_dotenv()` por `load_dotenv(override=True)` en 5 archivos (`batch/batch_daily_processor.py`, `data_sources/sensor_simulador.py`, `serving/query_api.py`, `streaming/anomaly_detector.py` y `streaming/raw_to_datalake.py`), comprobados mediante `git diff`.
- Entorno donde se inspeccionó y ejecutó: Windows 11 (`10.0.26300.9974`), terminal `cmd.exe` en VS Code, `Python 3.12.1` en `venv`, `Docker version 29.10.1` y `Docker Compose version v5.8.1` con los 5 contenedores (`kafka`, `zookeeper`, `postgres`, `mlflow`, `grafana`) en ejecución.
- Comportamiento inicial que se observó: Inspección estática de `data_sources/sensor_simulador.py` confirmó `run_sensor(patient_id="PACIENTE-100")` con bucle `while True`, `time.sleep(0.01)` fijo y envío asíncrono sin confirmación ni cierre del productor.

### 3.2 Alcance de la mejora

- **Problema y evidencia:** `data_sources/sensor_simulador.py` documentaba en su cabecera el escalado a múltiples `patient_id`, pero carecía de opciones CLI para parametrizar paciente, número de muestras, frecuencia o tópico de prueba.
- **Persona, proceso o calidad beneficiada:** Estudiantes/desarrolladores al realizar pruebas repetibles y demos multi-paciente; mejora los atributos de **probabilidad de prueba (testability)** y **operabilidad**.
- **Qué sí incluye:** Argumentos CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), validación de argumentos, confirmación por muestra con conteo (`attempted_samples`, `confirmed_samples`, `failed_samples`), `flush()`/`close()` en bloque `finally`, inyección opcional de `producer`/`signals`/`sleep_fn` en `run_sensor` y 6 pruebas unitarias en `tests/test_sensor_simulador.py`.
- **Qué queda fuera:** No se modifican el esquema JSON del payload, el comportamiento por defecto sin argumentos, `raw_to_datalake.py`, `anomaly_detector.py`, `batch_daily_processor.py`, `query_api.py`, el modelo de MLflow, `docker-compose.yml` ni la resolución relativa de `RECORD_PATH`.
- **Criterios de aceptación definidos antes de implementar:**
  1. Se pueden ejecutar dos pacientes distintos sin editar código y con límite finito de muestras que detiene el proceso y libera recursos.
  2. Un argumento inválido (por ejemplo `--max-samples 0` o intervalo negativo) produce una explicación clara y detiene la ejecución antes de conectar a Kafka.
  3. El comportamiento sin argumentos conserva `PACIENTE-100`, envío continuo, `0.01s` y tópico `ecg_raw`, y las pruebas unitarias con productor falso distinguen muestras intentadas, confirmadas y fallidas.

### 3.3 Decisión de diseño

| Alternativa considerada | Ventaja | Costo o riesgo | Decisión |
|---|---|---|---|
| **Reto A:** Simulador controlable por CLI y pruebas unitarias en `sensor_simulador.py` | Cambio localizado en un solo archivo de aplicación; sin nuevas dependencias; verificable tanto con productor falso como con Kafka real aislado. | El acuse síncrono (`future.get`) añade latencia de broker por muestra en envíos de muy alta frecuencia. | **Elegida** por su claridad arquitectónica, bajo riesgo de regresión y verificabilidad inmediata. |
| **Reto C:** Endpoints de estado `/health/live` y `/health/ready` en `serving/query_api.py` | Mejora la observabilidad de la API y corrige respuestas de error con HTTP 200. | Requiere dobles de prueba HTTP/BD y verificar el estado inicial de tablas en PostgreSQL. | **Descartada** para esta entrega acotada; queda como mejora recomendada para la siguiente iteración. |
| **Reto B:** Resolución portable de rutas relativas en varios scripts | Evita errores al ejecutar fuera de la raíz del repositorio. | Afecta múltiples módulos transversales y ofrece menor valor demostrativo sobre escenarios de ingesta Lambda. | **Descartada** para mantener un alcance pequeño. |

**Decisión final del estudiante/equipo:** Se implementó el Reto A en `data_sources/sensor_simulador.py` con pruebas unitarias en `tests/test_sensor_simulador.py` para habilitar pruebas reproducibles y demos multi-paciente sin alterar ninguna otra capa de Lambda.  
**Contratos o límites que se debían preservar:** Esquema JSON `{"patient_id", "ecg_value", "timestamp"}`, valores por defecto sin argumentos (`PACIENTE-100`, continuo, `0.01s`, tópico `ecg_raw`), `load_dotenv(override=True)` en los 5 scripts Python y separación estricta entre fuente de datos, capa Batch, capa Speed y capa Serving.

## 4. Arquitectura antes y después

Las tres vistas describen la **versión final** en la rama `laboratorio-llm` (commit de punto de control `3fece0d3c554ce729b84853c7dd7bcfef3f81313` + commit final `f07956272c206b4d248e67401279439d307e1e3b`). La vista física no cambió respecto a la versión inicial; las vistas estática y dinámica reflejan la ampliación controlada de `data_sources/sensor_simulador.py`.

### 4.1 Vista estática: componentes y dependencias

```mermaid
flowchart LR
  RAWDATA[("Dataset MIT-BIH
data/raw/100.{dat,hea}")] --> SIM["data_sources/sensor_simulador.py
(parse_args, run_sensor)
[Modificado: CLI + acotado + confirmación]"]
  TESTS["tests/test_sensor_simulador.py
(TestSensorSimulador)
[Nuevo: pruebas unitarias]"] -.->|"Importa y prueba con FakeProducer"| SIM
  SIM -->|"JSON: patient_id, ecg_value, timestamp
KafkaProducer -> ecg_raw (o --topic)"| KAFKA["Apache Kafka
topic: ecg_raw / ecg_raw_test"]

  KAFKA -->|"KafkaConsumer
auto_offset_reset=earliest
group: datalake-group"| INGEST["streaming/raw_to_datalake.py
(run_datalake_ingestion)"]
  INGEST -->|"Append JSONL"| LAKE[("Data Lake local
data/datalake/YYYY-MM-DD/raw_ecg.jsonl")]
  LAKE -->|"Lectura JSONL + Pandas groupby"| BATCH["batch/batch_daily_processor.py
(run_batch_processor)"]
  BATCH -->|"UPSERT vitals_daily_batch"| PG[("PostgreSQL
BD: medical_iot")]

  KAFKA -->|"KafkaConsumer
auto_offset_reset=latest"| SPEED["streaming/anomaly_detector.py
(run_anomaly_detector)"]
  MLFLOW["MLflow Registry
model_ecg (Isolation Forest)"] -->|"load_latest_model()"| SPEED
  SPEED -->|"INSERT cardiac_anomalies
(DatabaseManager)"| PG

  PG -->|"SELECT batch + speed
RealDictCursor"| API["serving/query_api.py
(FastAPI: /realtime, /batch, /summary, /unified/{id})"]
```

| Elemento del diagrama | Responsabilidad observada | Archivo, función o configuración | Cambio realizado |
|---|---|---|---|
| `data_sources/sensor_simulador.py` | Leer ECG del dataset MIT-BIH, validar opciones CLI y publicar telemetría continua o acotada con reporte de confirmaciones y cierre seguro. | `data_sources/sensor_simulador.py` (`build_arg_parser`, `parse_args`, `run_sensor`, `main`) | **Sí** — se agregaron opciones CLI, validación, confirmación `future.get`, conteo de fallos y `flush`/`close`. |
| `tests/test_sensor_simulador.py` | Verificar parseo, rechazos de entrada, límite de muestras, múltiples pacientes y conteo de fallos sin depender de Kafka. | `tests/test_sensor_simulador.py` (`TestSensorSimulador`, `FakeProducer`, `FakeFuture`) | **Sí (Nuevo)** — suite de 6 pruebas unitarias en `unittest`. |
| `Apache Kafka` | Bus de mensajería para desacoplar la ingesta hacia Batch y Speed. | `docker-compose.yml` (`kafka`, `zookeeper`, `init-kafka`) | **No** — intacto; en pruebas se usó el tópico aislado `ecg_raw_test`. |
| `streaming/raw_to_datalake.py` | Ingesta inmutable (append-only) desde `ecg_raw` al Data Lake diario en JSONL. | `streaming/raw_to_datalake.py` (`run_datalake_ingestion`) | **No** — conservado con `load_dotenv(override=True)`. |
| `batch/batch_daily_processor.py` | Agregación diaria por `patient_id` y `UPSERT` en `vitals_daily_batch`. | `batch/batch_daily_processor.py` (`run_batch_processor`) | **No** — conservado con `load_dotenv(override=True)`. |
| `streaming/anomaly_detector.py` | Inferencia en ventana deslizante de 100 muestras con `model_ecg` y escritura en `cardiac_anomalies`. | `streaming/anomaly_detector.py` (`load_latest_model`, `DatabaseManager`, `run_anomaly_detector`) | **No** — conservado con `load_dotenv(override=True)`. |
| `serving/query_api.py` | Exponer vistas Speed, Batch, resumen y Merge `/unified/{patient_id}` vía FastAPI. | `serving/query_api.py` (`get_realtime_view`, `get_batch_view`, `get_summary`, `get_unified_view`) | **No** — conservado con `load_dotenv(override=True)`. |

**Descripción y evidencia:** Todas las dependencias se confirmaron leyendo directamente los cinco módulos Python y `docker-compose.yml`. La mejora queda encapsulada dentro de la capa de fuente de datos (`data_sources/`) y su archivo de pruebas (`tests/`), manteniendo intactos el contrato JSON hacia Kafka y las responsabilidades de las capas Batch, Speed y Serving.

### 4.2 Vista física: despliegue y entorno de ejecución

```mermaid
flowchart TB
  subgraph HOST["Equipo local: Windows 11 (10.0.26300.9974) · venv Python 3.12.1"]
    SIM["data_sources/sensor_simulador.py"]
    TESTS["tests/test_sensor_simulador.py (unittest)"]
    INGEST["streaming/raw_to_datalake.py"]
    SPEED["streaming/anomaly_detector.py"]
    BATCH["batch/batch_daily_processor.py"]
    API["serving/query_api.py (Uvicorn :8000)"]
    FS[("Sistema de archivos local
data/raw/ · data/datalake/
batch/mlflow.db · batch/mlruns/")]
  end

  subgraph DOCKER["Docker Engine 29.10.1 / Compose v5.8.1 (local)"]
    ZK["zookeeper
cp-zookeeper:7.4.0 (:2181)"]
    KAFKA["kafka
cp-kafka:7.4.0 (:9092)"]
    INIT["init-kafka
(crea topics vital_signs y ecg_raw)"]
    PG[("postgres
postgres:15 (:5432)")]
    MLF["mlflow
ghcr.io/mlflow/mlflow (:5001->5000)"]
    GRAF["grafana
grafana:10.0.0 (:3000)"]
  end

  SIM & INGEST & SPEED -->|"TCP localhost:9092"| KAFKA
  INIT -->|"kafka:29092"| KAFKA
  KAFKA -->|"zookeeper:2181"| ZK
  SPEED -->|"HTTP localhost:5001"| MLF
  SPEED & BATCH & API -->|"TCP localhost:5432"| PG
  GRAF -->|"postgres:5432"| PG
  SIM & INGEST & BATCH --> FS
```

| Nodo o entorno | Elementos que ejecuta/aloja | Tecnología y versión confirmadas | Evidencia o estado |
|---|---|---|---|
| Anfitrión Windows local | Scripts Python de aplicación y suite `tests/` | Windows 11 (`10.0.26300.9974`), `Python 3.12.1` (`venv`) | Confirmado con `ver`, `python --version` y ejecución directa en `cmd.exe`. |
| Contenedor `lambda-architecture-kafka-1` | Broker Apache Kafka (`:9092`) | `confluentinc/cp-kafka:7.4.0` en Docker `29.10.1` / Compose `v5.8.1` | Confirmado con `docker ps` (`Up 6 hours`) y envío real confirmado en `ecg_raw_test`. |
| Contenedor `lambda-architecture-zookeeper-1` | Coordinación Kafka (`:2181`) | `confluentinc/cp-zookeeper:7.4.0` | Confirmado con `docker ps` (`Up 6 hours`). |
| Contenedor `lambda-architecture-postgres-1` | Base de datos `medical_iot` (`:5432`) | `postgres:15` | Confirmado con `docker ps` (`Up 6 hours`); no ejercitado en las pruebas del Reto A. |
| Contenedor `lambda-architecture-mlflow-1` | Registro de modelos ML (`:5001->5000`) | `ghcr.io/mlflow/mlflow:latest` | Confirmado con `docker ps` (`Up 6 hours`); no ejercitado en las pruebas del Reto A. |
| Contenedor `lambda-architecture-grafana-1` | Visualización (`:3000`) | `grafana/grafana:10.0.0` | Confirmado con `docker ps` (`Up 6 hours`); no ejercitado en las pruebas del Reto A. |

**Descripción, diferencias entre entornos y evidencia:** La vista física **no cambió** con la mejora: `sensor_simulador.py` continúa ejecutándose como proceso Python local en Windows conectándose a `localhost:9092`, mientras la infraestructura corre en contenedores Docker locales. No se probó en Linux ni macOS.

### 4.3 Vista dinámica: escenario en tiempo de ejecución

**Escenario elegido:** Envío acotado de 5 muestras ECG para un paciente parametrizado (`PRUEBA-A` y posteriormente `PRUEBA-B`) hacia el tópico de prueba `ecg_raw_test`, sin editar código y con liberación ordenada del productor.  
**Resultado esperado:** El script valida los argumentos CLI, se conecta a Kafka en `localhost:9092`, lee `data/raw/100`, envía 5 mensajes esperando confirmación de entrega por muestra (`future.get`), detiene el ciclo al llegar a 5, ejecuta `flush()` y `close()`, e imprime `Intentadas: 5 | Confirmadas: 5 | Fallidas: 0`.  
**Resultado observado:** Idéntico al esperado en ambas corridas (`PRUEBA-A` y `PRUEBA-B`) ejecutadas el 2026-12-03.

```mermaid
sequenceDiagram
  participant U as Estudiante (CMD Windows)
  participant CLI as sensor_simulador.py (parse_args)
  participant Sim as sensor_simulador.py (run_sensor)
  participant DS as Dataset MIT-BIH (data/raw/100)
  participant Kafka as Kafka Broker (localhost:9092)

  U->>CLI: python data_sources/sensor_simulador.py --patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test
  CLI->>CLI: Valida tipos y rangos (>0, >=0, no vacíos)
  CLI->>Sim: run_sensor(patient_id="PRUEBA-A", max_samples=5, interval_seconds=0.05, topic_name="ecg_raw_test")
  Sim->>Kafka: create_kafka_producer("localhost:9092")
  Kafka-->>Sim: Conexión establecida
  Sim->>DS: wfdb.rdrecord("data/raw/100")
  DS-->>Sim: Serie de señales ECG (canal 1)
  loop 5 iteraciones (hasta attempted_samples == max_samples)
    Sim->>Kafka: send("ecg_raw_test", {patient_id, ecg_value, timestamp})
    Kafka-->>Sim: Acuse de recibo vía future.get(timeout=10.0)
    Sim->>Sim: Incrementa confirmed_samples y pausa 0.05s (excepto tras la última muestra)
  end
  Sim->>Kafka: flush() y close()
  Sim-->>U: Resumen final (Intentadas: 5 | Confirmadas: 5 | Fallidas: 0)
```

**Descripción y evidencia por paso:** Cada mensaje del diagrama corresponde a funciones reales en `data_sources/sensor_simulador.py` y se respalda con las salidas de consola registradas en `docs/laboratorio_llm/PRUEBAS.md`. En caso de fallo del broker o timeout, el bloque `try/except` alrededor de `future.get` incrementa `failed_samples` sin abortar el resumen final ni omitir el bloque `finally` (`flush`/`close`), comportamiento verificado mediante `test_run_sensor_distinguishes_attempted_confirmed_and_failed`.

### 4.4 Correspondencia y efecto de la mejora

| Elemento o relación modificada | Vista estática | Vista física | Vista dinámica | Evidencia en código/prueba |
|---|---|---|---|---|
| `data_sources/sensor_simulador.py` | Agrega funciones de parseo/validación CLI y parámetros inyectables para prueba. | Sin cambios (sigue en Windows `venv`). | Habilita ejecución acotada con terminación determinista, confirmación síncrona y cierre limpio. | Diff de `data_sources/sensor_simulador.py`, 6 pruebas `unittest` (`OK`) y 2 corridas reales en Kafka. |
| `tests/test_sensor_simulador.py` | Nuevo módulo de pruebas que depende de `sensor_simulador.py`. | Se ejecuta en el mismo anfitrión Windows `venv` sin requerir Docker. | Ejercita el escenario de validación, límite y manejo de fallos mediante `FakeProducer`. | `python -m unittest discover -s tests -v` (`Ran 6 tests in 0.020s - OK`). |
| Conexión `sensor_simulador.py -> Kafka` | Mantiene el mismo contrato JSON; el tópico ahora es configurable (`--topic`). | Mismo endpoint `localhost:9092`. | Cambia de envío fire-and-forget a envío con confirmación `future.get(timeout=10.0)` y cierre explícito. | Salidas reales `PRUEBA-A` y `PRUEBA-B` en `ecg_raw_test`. |
| Capas Batch, Speed y Serving | Sin cambios. | Sin cambios. | Sin alteraciones en su recorrido normal sobre `ecg_raw`. | `git status` / `git diff` confirman 0 modificaciones sobre esas capas tras el punto de control. |

**Coherencia entre las vistas:** Los mismos nombres de módulos y nodos aparecen de forma consistente: `data_sources/sensor_simulador.py` (componente estático) corre en el anfitrión Windows `venv` (nodo físico) y protagoniza la validación, publicación y cierre (flujo dinámico) conectándose al contenedor `kafka` en `localhost:9092`.  
**Pendientes o inferencias:** `batch/train_model.py`, `batch/scheduler.py`, `main_launcher.py` y `clean_project.py` no fueron inspeccionados a nivel de código en esta entrega. En la integración real con Kafka no se verificó la lectura desde un consumidor de `ecg_raw_test`.

## 5. Implementación y cuidado de la arquitectura

### 5.1 Cambios realizados

| Archivo | Cambio realizado | Razón | Efecto arquitectónico esperado |
|---|---|---|---|
| `data_sources/sensor_simulador.py` | Se añadieron `build_arg_parser`, `parse_args`, validadores (`_validate_*`), soporte para `--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`, confirmación por envío (`future.get`), contadores de intentadas/confirmadas/fallidas y `flush`/`close` en `finally`. | Permitir pruebas y demos repetibles sin editar código, cumpliendo los criterios del Reto A. | Mejora testability y operabilidad en la fuente de datos sin modificar responsabilidades ni contratos de otras capas. |
| `tests/test_sensor_simulador.py` | Se crearon 6 pruebas unitarias en `unittest` con `FakeProducer` y `FakeFuture`. | Validar parseo, rechazos de argumentos, límite de muestras, multi-paciente y conteo de fallos de forma rápida y repetible. | Agrega cobertura de pruebas aisladas sin introducir dependencias externas. |

- **Responsabilidad que se mantuvo o se reasignó:** `sensor_simulador.py` conserva exclusivamente su responsabilidad como fuente generadora de telemetría ECG hacia Kafka; no asume lógica de persistencia en Data Lake, inferencia ni consultas.
- **Interfaces/formato/configuración que se conservaron:** Se preservaron el payload JSON (`patient_id`, `ecg_value`, `timestamp`), las variables `.env` con `load_dotenv(override=True)` y la ejecución sin argumentos (`PACIENTE-100`, continuo, `0.01s`, `ecg_raw`), verificada en `test_parse_args_defaults_preserve_original_behavior`.
- **Cambios descartados por quedar fuera de alcance:** Resolución de rutas relativas (`RECORD_PATH`) y modificaciones a `serving/query_api.py` o `docker-compose.yml`.
- **Revisión del diff:** Revisado el 2026-12-03 tras ejecutar las 4 comprobaciones. Hallazgos registrados:
  1. Confirmación síncrona (`future.get`) garantiza conteo veraz de envíos confirmados/fallidos, pero añade latencia de ida y vuelta al broker en cada muestra (aceptable para demos/pruebas acotadas; documentado como límite para streaming continuo de alta frecuencia).
  2. `RECORD_PATH = "data/raw/100"` continúa siendo relativo al directorio actual (comportamiento preexistente, fuera de alcance).
  3. No se detectaron regresiones en el contrato JSON ni sobrescritura de `load_dotenv(override=True)`.

### 5.2 Pruebas y comprobaciones

| Comando o paso reproducible | Entorno | Resultado esperado | Resultado observado | Evidencia/archivo | Estado |
|---|---|---|---|---|---|
| `python -m unittest discover -s tests -v` (pruebas unitarias automatizadas) | Windows 11 (`10.0.26300.9974`), Python `3.12.1` (`venv`), sin dependencia de Docker | 6 pruebas en verde validando defaults, CLI, errores, límite, 2 pacientes y fallos con `FakeProducer`. | `Ran 6 tests in 0.020s` — `OK`. | `tests/test_sensor_simulador.py`, `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| `python data_sources/sensor_simulador.py --max-samples 0` (comprobación manual CLI) | Windows 11, Python `3.12.1` (`venv`) | Rechazo inmediato con mensaje explicativo antes de conectar a Kafka. | `sensor_simulador.py: error: argument --max-samples: --max-samples debe ser un número entero mayor que 0.` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| `python data_sources/sensor_simulador.py --patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test` (integración con Kafka real) | Windows 11 + Kafka Docker (`localhost:9092`) | Conexión real, lectura de `data/raw/100`, 5 muestras confirmadas y salida limpia. | `Intentadas: 5 | Confirmadas: 5 | Fallidas: 0`, fin automático. | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| `python data_sources/sensor_simulador.py --patient-id PRUEBA-B --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test` (integración con Kafka real) | Windows 11 + Kafka Docker (`localhost:9092`) | Segundo paciente distinto sin editar código, 5 muestras confirmadas y salida limpia. | `Intentadas: 5 | Confirmadas: 5 | Fallidas: 0`, fin automático. | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| Consumo de `ecg_raw_test` / flujo E2E en PostgreSQL y FastAPI | N/A | Lectura y persistencia en Batch/Speed/Serving. | No ejecutado durante esta prueba para aislar el tópico principal `ecg_raw`. | `docs/laboratorio_llm/PRUEBAS.md` | **NO PROBADO** |

### 5.3 Portabilidad y diferencias entre sistemas operativos

No se realizaron cambios nuevos de portabilidad en el Reto A; únicamente se preservó el ajuste previo `load_dotenv(override=True)` en los 5 scripts Python (documentado en `docs/laboratorio_llm/PORTABILIDAD.md` y resguardado en el commit `3fece0d3c554ce729b84853c7dd7bcfef3f81313`).

- **Problema reproducible:** No se reprodujo un error de SO en esta iteración; el ajuste previo `load_dotenv(override=True)` se conservó tal como estaba en el directorio de trabajo.
- **Causa confirmada o hipótesis:** Hipótesis retrospectiva documentada: forzar la lectura de `.env` local sobre variables de entorno previas en Windows.
- **Ajuste realizado:** Ninguno adicional en esta mejora; se evitó usar herramientas específicas de Windows en `sensor_simulador.py` y `tests/`.
- **Sistemas/entornos probados:** Windows 11 (`10.0.26300.9974`) con Python `3.12.1` y Docker `29.10.1`. Linux y macOS: `NO PROBADO`.
- **Límite de la afirmación de compatibilidad:** Solo se garantiza el comportamiento verificado en Windows 11 ejecutando los comandos desde la raíz del repositorio.

| Entorno probado | Versión | Comando/caso | Resultado | Evidencia |
|---|---|---|---|---|
| Windows 11 | `10.0.26300.9974` (Python `3.12.1`) | Suite `unittest` + CLI error + 2 envíos a Kafka local | **PASA** | `docs/laboratorio_llm/PRUEBAS.md` |
| Linux / macOS | N/A | N/A | **NO PROBADO** | Sin ejecución en esos SO |

## 6. Uso del agente de LLM

| Tarea solicitada | Qué contexto/instrucción le diste | Qué generó o modificó | Qué verificaste y qué corregiste |
|---|---|---|---|
| Exploración y análisis de arquitectura | Se compartieron el manual, plantillas, lista de archivos (`git ls-files`), `README.md`, `docker-compose.yml`, los 5 scripts modificados y `git diff`. | Identificación exacta de los cambios previos (`load_dotenv(override=True)`), vistas estática/física/dinámica en Mermaid y 3 propuestas acotadas. | Verifiqué en mi copia local que los archivos, rutas y servicios Docker coincidieran antes de aceptar la opción recomendada. |
| Diseño e implementación del Reto A | Aprobación del Reto A y comandos paso a paso para proteger cambios previos en una rama antes de editar. | Plan de cambios, código actualizado de `data_sources/sensor_simulador.py` y 6 pruebas en `tests/test_sensor_simulador.py`. | Creé la rama `laboratorio-llm`, hice el commit de punto de control (`3fece0d3`), guardé los archivos localmente y ejecuté manualmente las 4 comprobaciones. |
| Revisión crítica y documentación final | Entrega del hash de punto de control y salidas completas de consola de las 4 pruebas reales. | Revisión de hallazgos (confirmación síncrona, ruta relativa, límites de prueba) y generación de los archivos en `docs/laboratorio_llm/` y `AGENTS.md`. | Comprobé que los resultados, comandos, versiones y limitaciones declaradas correspondieran estrictamente a lo ejecutado en mi equipo. |

- **Una sugerencia del agente que acepté:** Usar el Reto A (simulador CLI con `argparse` y `unittest` estándar) y aislar las demos reales en el tópico `--topic ecg_raw_test` para no contaminar el flujo principal `ecg_raw`, porque permitió comprobar integración real con Kafka sin alterar ni ensuciar las tablas de PostgreSQL.
- **Una sugerencia que adapté o rechacé:** Al ejecutar comandos en bloque en la terminal de VS Code se cortaba la salida / pegado multilínea, por lo que adapté el flujo ejecutando comandos línea por línea y redirigiendo `git ls-files` y `git diff` a portapapeles/archivo temporal en lugar de usar `tree /F` directo en consola.
- **Cómo comprobé que el agente trabajó sobre mi repositorio y versión:** Le proporcioné las salidas reales de `git status`, `git rev-parse HEAD`, `git diff` y los archivos de mi copia local; sus diagramas y propuestas citaron funciones exactas de mi código (`load_dotenv(override=True)`, `get_unified_view`, `DatabaseManager`, `run_sensor`).
- **Información que no se compartió con el agente:** El archivo `.env` real y cualquier credencial privada o datos personales sensibles no necesarios para el código.

## 7. Reflexión individual

1. **¿Qué entendiste sobre la arquitectura que no tenías claro antes?** Que en esta implementación concreta los contenedores Docker solo alojan la infraestructura (Kafka, Zookeeper, PostgreSQL, MLflow y Grafana), mientras que toda la lógica de las capas Lambda (`sensor_simulador.py`, `raw_to_datalake.py`, `anomaly_detector.py`, `batch_daily_processor.py` y `query_api.py`) corre directamente como procesos Python en Windows comunicándose por puertos `localhost`, y que el desacoplamiento de Kafka permite bifurcar el mismo evento hacia `earliest` (Batch/Data Lake) y `latest` (Speed) sin modificar al productor.
2. **¿Qué decisión de diseño tomaste o defendiste personalmente?** Elegir el Reto A acotado exclusivamente al productor y proteger primero mis 5 cambios previos (`load_dotenv(override=True)`) en un commit separado en la rama `laboratorio-llm`, manteniendo intacto el comportamiento por defecto sin banderas y aislando las corridas de prueba en `--topic ecg_raw_test`.
3. **¿Qué evidencia te permite decir que la mejora funciona o qué te impide afirmarlo todavía?** Puedo afirmar que la validación CLI, el límite de muestras, el cambio de paciente sin editar código, el conteo de fallos y la confirmación contra Kafka local funcionan gracias a las 6 pruebas unitarias (`OK` en `0.020s`), el rechazo controlado de `--max-samples 0` y las 2 corridas reales (`PRUEBA-A` y `PRUEBA-B` con 5/5 muestras confirmadas en `localhost:9092`). Lo que no puedo afirmar todavía es el comportamiento de consumo downstream en PostgreSQL/FastAPI con esos mensajes específicos ni el rendimiento a 100 Hz continuo bajo confirmación síncrona.
4. **¿Qué límite o riesgo arquitectónico revisarías en una siguiente iteración?** Dos puntos concretos: (a) implementar endpoints de salud reales (`/health/live` y `/health/ready`) en `serving/query_api.py` para dejar de responder HTTP 200 cuando falla PostgreSQL, y (b) resolver las rutas relativas (`data/raw/100`, `data/datalake`) con respecto a la raíz del proyecto para ejecutar scripts desde cualquier directorio.
5. **¿Qué harías distinto al trabajar con un agente la próxima vez?** Proteger los cambios previos con un commit desde el minuto uno, usar comandos cortos exportando salidas largas a archivo cuando la terminal de VS Code recorta el historial, y añadir una comprobación breve de lectura con un consumidor de Kafka para cerrar también la verificación del lado receptor.

## 8. Reproducción y archivos de entrega

1. **Prerrequisitos:** Windows 11, `Python 3.12.1` en entorno virtual `venv`, dependencias de `requirements.txt` y Docker Desktop con `docker compose up -d` activo (para la prueba con Kafka).
2. **Preparación:** Ubicarse en la raíz `lambda-architecture`, activar `venv` (`venv\Scripts\activate.bat`) y confirmar que exista `.env` con `KAFKA_BROKER=localhost:9092` y `KAFKA_TOPIC_RAW=ecg_raw` (sin secretos de producción).
3. **Comandos exactos desde la raíz del proyecto:**
   - Pruebas unitarias (sin Docker): `python -m unittest discover -s tests -v`
   - Rechazo de argumento inválido: `python data_sources/sensor_simulador.py --max-samples 0`
   - Envío acotado real a Kafka: `python data_sources/sensor_simulador.py --patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test`
4. **Señal de éxito:** `Ran 6 tests ... OK` en unitarias; mensaje de error claro en `--max-samples 0`; y `Intentadas: 5 | Confirmadas: 5 | Fallidas: 0` con terminación automática en Kafka real.
5. **Cómo detener / limpiar:** Los envíos acotados terminan automáticamente y cierran el productor; para detener los contenedores Docker ejecutar `docker compose down`.
6. **Límites no reproducidos:** Validación en Linux/macOS y lectura de `ecg_raw_test` por un consumidor externo.

### Lista de archivos enlazados

- [Código modificado del simulador](../../data_sources/sensor_simulador.py)
- [Pruebas unitarias del simulador](../../tests/test_sensor_simulador.py)
- [Avance inicial y vistas antes del cambio](AVANCE_SABADO.md)
- [Propuesta y decisión de diseño](PROPUESTA.md)
- [Pruebas y evidencias de ejecución](PRUEBAS.md)
- [Arquitectura actualizada](ARQUITECTURA.md)
- [Portabilidad y entorno probado](PORTABILIDAD.md)
- [Guía de inicio rápido](INICIO_RAPIDO.md)
- [Contexto de trabajo](CONTEXTO.md)
- [Registro de conexión del agente](CONEXION.md)
- [Acuerdos del agente](../../AGENTS.md)
- Commit punto de control: `3fece0d3c554ce729b84853c7dd7bcfef3f81313`
- Commit final de implementación: `f07956272c206b4d248e67401279439d307e1e3b`

## 9. Lista de revisión antes de entregar

- [x] El reporte identifica el commit final y el entorno realmente usado *(actualizar `f07956272c206b4d248e67401279439d307e1e3b` tras el commit de código/pruebas)*.
- [x] La vista estática muestra responsabilidades y dependencias rastreables al código.
- [x] La vista física separa los nodos/entornos reales y no confunde componente con contenedor Docker.
- [x] La vista dinámica explica un escenario observable en tiempo de ejecución.
- [x] Las tres vistas describen la misma versión y usan nombres coherentes.
- [x] Cada caja y relación importante tiene evidencia o está marcada como pendiente/inferencia.
- [x] La mejora y sus exclusiones están delimitadas.
- [x] Los criterios de aceptación se relacionan con pruebas ejecutadas.
- [x] Los resultados no probados y las limitaciones se declaran claramente.
- [x] Los cambios previos del repositorio se conservaron y los cambios propios se identifican.
- [x] Revisé personalmente los diagramas, el diff, las pruebas y las conclusiones.
- [x] El reporte incluye mi análisis individual aunque la implementación sea compartida.
