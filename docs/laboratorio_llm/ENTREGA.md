# Índice de entrega · Laboratorio Lambda con agente LLM

**Estudiante:** Asaf Neftaly Sosa Ramírez (entrega individual)  
**Rama:** `laboratorio-llm`  
**Commit base del repositorio:** `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`  
**Commit punto de control (cambios previos conservados):** `3fece0d3c554ce729b84853c7dd7bcfef3f81313`  
**Commit final de implementación:** `f07956272c206b4d248e67401279439d307e1e3b`

## Resumen breve

Se implementó el **Reto A (Simulador controlable por CLI)** en `data_sources/sensor_simulador.py`, agregando los parámetros `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`, validación estricta de entradas, contabilización diferenciada de muestras intentadas/confirmadas/fallidas y cierre ordenado del productor Kafka, preservando el comportamiento por defecto sin argumentos y todos los contratos de la arquitectura Lambda. La mejora se verificó mediante 6 pruebas unitarias con productor falso (`tests/test_sensor_simulador.py`), prueba CLI de rechazo de error y dos ejecuciones acotadas reales contra Kafka en Docker sobre el tópico aislado `ecg_raw_test`.

## Documentos y artefactos

- **Punto de entrada individual:** [REPORTE_INDIVIDUAL.md](REPORTE_INDIVIDUAL.md)
- **Avance inicial y vistas antes del cambio:** [AVANCE_SABADO.md](AVANCE_SABADO.md)
- **Propuesta y decisión de diseño:** [PROPUESTA.md](PROPUESTA.md)
- **Arquitectura actualizada:** [ARQUITECTURA.md](ARQUITECTURA.md)
- **Registro de pruebas y salidas observadas:** [PRUEBAS.md](PRUEBAS.md)
- **Portabilidad y entorno probado:** [PORTABILIDAD.md](PORTABILIDAD.md)
- **Guía de reproducción:** [INICIO_RAPIDO.md](INICIO_RAPIDO.md)
- **Contexto y memoria de sesión:** [CONTEXTO.md](CONTEXTO.md)
- **Registro de capacidades del agente:** [CONEXION.md](CONEXION.md)
- **Acuerdos del agente (raíz):** [../../AGENTS.md](../../AGENTS.md)
- **Código modificado:** [../../data_sources/sensor_simulador.py](../../data_sources/sensor_simulador.py)
- **Suite de pruebas unitarias:** [../../tests/test_sensor_simulador.py](../../tests/test_sensor_simulador.py)
