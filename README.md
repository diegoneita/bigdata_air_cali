# 🌎 Análisis de la calidad del aire en Cali con Apache Spark y Kafka

Este proyecto implementa un flujo completo de **procesamiento batch y en tiempo real** usando **Apache Spark** y **Kafka**, para analizar la calidad del aire en la ciudad de Cali, Colombia.

---

## 🧩 1. Descripción del Proyecto

El objetivo es demostrar cómo integrar herramientas de **Big Data** para procesar y analizar datos ambientales de forma escalable.

Se utilizan datos abiertos de la Alcaldía de Cali (https://datos.cali.gov.co) sobre **niveles de contaminación atmosférica**.

El proyecto realiza:

- **Procesamiento batch**: Limpieza y transformación de datos históricos.
- **Streaming en tiempo real**: Simulación de sensores con Kafka y análisis en vivo con Spark Streaming.
- **Visualización básica**: Promedios de temperatura y humedad actualizados dinámicamente.

---

## ⚙️ 2. Requisitos del entorno

### Software necesario

| Herramienta | Versión recomendada |
|--------------|--------------------|
| Python | 3.10+ |
| Apache Spark | 4.0.1 |
| Apache Kafka | 3.7.0 |
| Java | 17 |
| Matplotlib | 3.x |
| Pandas | 2.x |

Instala dependencias de Python:

```bash
pip install pandas matplotlib kafka-python

