# Contexto del laboratorio Lambda

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | `https://github.com/jrruiz68/lambda-architecture` · rama `laboratorio-llm` · commit base `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` · punto de control `3fece0d3c554ce729b84853c7dd7bcfef3f81313` · commit final de código: `f07956272c206b4d248e67401279439d307e1e3b` |
| Cambios locales que debemos conservar | `load_dotenv(override=True)` en `batch/batch_daily_processor.py`, `data_sources/sensor_simulador.py`, `serving/query_api.py`, `streaming/anomaly_detector.py` y `streaming/raw_to_datalake.py` (resguardados en commit `3fece0d3c554ce729b84853c7dd7bcfef3f81313`). |
| SO y versión; arquitectura CPU | Microsoft Windows `[Versión 10.0.26300.9974]` (Windows 11); arquitectura CPU: `PENDIENTE` (no consultada por comando en esta sesión). |
| Terminal y shell | Terminal integrada de Visual Studio Code (`cmd.exe`) en la raíz del proyecto `lambda-architecture`. |
| Python, intérprete y entorno virtual | `Python 3.12.1` ejecutado dentro del entorno virtual local `(venv)`. |
| Docker/Compose, WSL o VM | `Docker version 29.10.1, build c48360f` y `Docker Compose version v5.8.1` ejecutando en local. Contenedores activos verificados: `kafka`, `zookeeper`, `postgres`, `mlflow`, `grafana`. |
| Capacidad del agente | Lectura vía archivos adjuntos y generación de código/documentación. Sin acceso directo a terminal ni disco local; comandos y escrituras ejecutados manualmente por el estudiante. |

## Estado actual

- **Funciona:**
  - Infraestructura Docker (`kafka`, `zookeeper`, `postgres`, `mlflow`, `grafana`) activa y accesible localmente.
  - Mejora implementada en `data_sources/sensor_simulador.py` (argumentos CLI `--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`, validación, confirmación por envío y cierre seguro).
  - 6 pruebas unitarias en `tests/test_sensor_simulador.py` pasando (`Ran 6 tests in 0.020s - OK`).
  - Rechazo controlado de `--max-samples 0` desde CLI.
  - Envío acotado real a Kafka en `localhost:9092` para `PRUEBA-A` y `PRUEBA-B` (5 muestras confirmadas y 0 fallidas cada uno) en el tópico aislado `ecg_raw_test`.
- **Ajustes realizados:** Conservación de `load_dotenv(override=True)` y documentación en `docs/laboratorio_llm/PORTABILIDAD.md`. Implementación del Reto A en `data_sources/sensor_simulador.py` y pruebas en `tests/test_sensor_simulador.py`.
- **Pruebas ejecutadas:** Ver detalle completo en `docs/laboratorio_llm/PRUEBAS.md`.
- **Efectos en las vistas:**
  - **Estática:** Se agregan funciones de parseo/validación CLI y pruebas unitarias asociadas a `data_sources/sensor_simulador.py`; no cambian responsabilidades ni dependencias entre capas.
  - **Física:** Sin cambios de despliegue ni nodos.
  - **Dinámica:** Se habilita un escenario de ejecución acotada con terminación automática, acuse de recibo síncrono por muestra (`future.get`) y tópico configurable para demos aisladas.
- **Decisión de mejora:** Reto A — Simulador controlable por CLI, elegido por su bajo riesgo de regresión, cero dependencias externas adicionales y verificabilidad tanto unitaria como contra Kafka real.
- **Pendientes o límites:**
  - No se ejecutó consumidor sobre `ecg_raw_test` ni prueba extremo a extremo contra PostgreSQL/FastAPI durante la validación del simulador.
  - `RECORD_PATH = "data/raw/100"` sigue siendo relativo al directorio de trabajo actual.
  - No se inspeccionaron en código `batch/train_model.py`, `batch/scheduler.py`, `main_launcher.py` ni `clean_project.py`.
  - No se probó en Linux ni macOS.

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Pruebas unitarias del simulador | Raíz del repo (`venv`, CMD VS Code) | `python -m unittest discover -s tests -v` | 6 pruebas `OK` en 0.020s (productor falso). |
| Validación de argumento inválido | Raíz del repo (`venv`, CMD VS Code) | `python data_sources/sensor_simulador.py --max-samples 0` | Error controlado de `argparse`, sin iniciar transmisión. |
| Envío acotado a Kafka (Paciente A) | Raíz del repo (`venv`, CMD VS Code) | `python data_sources/sensor_simulador.py --patient-id PRUEBA-A --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test` | Conectado a `localhost:9092`; Intentadas: 5, Confirmadas: 5, Fallidas: 0. |
| Envío acotado a Kafka (Paciente B) | Raíz del repo (`venv`, CMD VS Code) | `python data_sources/sensor_simulador.py --patient-id PRUEBA-B --max-samples 5 --interval-seconds 0.05 --topic ecg_raw_test` | Conectado a `localhost:9092`; Intentadas: 5, Confirmadas: 5, Fallidas: 0. |

## Continuación

**Siguiente tarea:** Realizar commit de `data_sources/sensor_simulador.py` y `tests/test_sensor_simulador.py`, actualizar el SHA del commit final en `REPORTE_INDIVIDUAL.md` / `CONTEXTO.md` / `ENTREGA.md` y guardar el commit de documentación en la rama `laboratorio-llm`.  
**Resultado esperado:** Rama `laboratorio-llm` limpia (`git status --short` vacío) con código, pruebas y reporte individual trazables a commits reales.  
**Última actualización:** 2026-12-03 · Asaf Neftaly Sosa Ramírez.
