# Registro de portabilidad y entorno probado

## 1. Entorno confirmado

- **Sistema operativo:** Microsoft Windows `[Versión 10.0.26300.9974]` (Windows 11).
- **Shell / editor:** Terminal integrada (`cmd.exe`) en Visual Studio Code.
- **Intérprete Python:** `Python 3.12.1` dentro del entorno virtual local `venv`.
- **Servicios en contenedores:** `Docker version 29.10.1, build c48360f` y `Docker Compose version v5.8.1` (`kafka`, `zookeeper`, `postgres`, `mlflow`, `grafana`).

## 2. Ajuste previo de entorno conservado (antes de esta mejora)

Durante el trabajo previo en Windows, el repositorio contenía una modificación local verificada con `git diff` y resguardada en el commit `3fece0d3c554ce729b84853c7dd7bcfef3f81313` (rama `laboratorio-llm`):

- **Archivos afectados:**
  - `batch/batch_daily_processor.py`
  - `data_sources/sensor_simulador.py`
  - `serving/query_api.py`
  - `streaming/anomaly_detector.py`
  - `streaming/raw_to_datalake.py`
- **Cambio realizado:** Sustitución de `load_dotenv()` por `load_dotenv(override=True)`.
- **Motivo (hipótesis retrospectiva basada en comportamiento de `python-dotenv`):** En Windows, si existen variables de entorno previas en el sistema o sesión (por ejemplo, variables de base de datos o puertos), `load_dotenv()` sin `override=True` no sobrescribe los valores existentes con los del archivo `.env` local del proyecto. Usar `override=True` asegura que prevalezca la configuración de `.env`.
- **Estado:** Conservado intacto en los cinco archivos; no fue revertido ni sobrescrito durante la implementación del Reto A.

## 3. Portabilidad de la mejora (Reto A)

- No se realizaron cambios adicionales específicos de sistema operativo en el Reto A: se emplearon exclusivamente módulos estándar de Python (`argparse`, `math`, `unittest`) compatibles con Python 3.12.
- **Limitación conocida de portabilidad (fuera de alcance):** `RECORD_PATH = "data/raw/100"` sigue siendo una ruta relativa al directorio de trabajo actual; el script debe ejecutarse desde la raíz del repositorio `lambda-architecture`.

## 4. Matriz de compatibilidad probada y no probada

| Entorno | Versión | Caso comprobado | Resultado | Observación |
|---|---|---|---|---|
| Windows 11 (`cmd.exe` + `venv`) | `10.0.26300.9974` · Python `3.12.1` | `python -m unittest discover -s tests -v` | **PASA** | 6/6 pruebas unitarias en 0.020s. |
| Windows 11 + Docker Desktop | Docker `29.10.1` / Compose `v5.8.1` | Ejecución CLI acotada a `localhost:9092` (`PRUEBA-A` y `PRUEBA-B`) | **PASA** | 5/5 muestras confirmadas en cada corrida. |
| Linux (nativo / WSL) | N/A | N/A | **NO PROBADO** | No se ejecutó en Linux durante esta práctica. |
| macOS | N/A | N/A | **NO PROBADO** | No se dispone de entorno macOS para validación. |
