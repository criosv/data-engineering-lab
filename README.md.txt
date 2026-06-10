# Financial ETL Pipeline - Local to Cloud Architecture

Este proyecto implementa un pipeline ETL (Extracción, Transformación y Carga) automatizado utilizando **Apache Airflow** para la orquestación y **PostgreSQL** como base de datos de destino. El objetivo es procesar transacciones financieras, aplicar reglas de calidad de datos (Data Quality) y almacenar la data limpia para analítica avanzada.



## 🛠️ Arquitectura y Equivalencias en la Nube

El diseño de este pipeline fue desarrollado localmente utilizando **Docker Compose**, pero sigue los patrones de diseño de las principales plataformas de nube pública (**Microsoft Azure** y **AWS**):

| Componente Local | Función | Equivalente Microsoft Azure | Equivalente AWS |
| :--- | :--- | :--- | :--- |
| **Apache Airflow** | Orquestador y administrador de tareas (DAGs) | Azure Data Factory / Azure Data Manager for Airflow | AWS Step Functions / Amazon MWAA |
| **Python (Pandas)** | Extracción y Limpieza (Data Quality) | Azure Databricks / Azure Synapse Analytics | AWS Glue (PySpark) / AWS Lambda |
| **File System (`.csv`)** | Almacenamiento intermedio (Data Lake) | Azure Blob Storage (ADLS Gen2) | Amazon S3 |
| **PostgreSQL Container**| Data Warehouse / Almacenamiento Relacional | Azure Database for PostgreSQL | Amazon RDS for PostgreSQL |

## 🚀 Flujo del DAG (Pipeline)

1. **`crear_tabla_postgres`**: Garantiza de forma idempotente que la estructura relacional exista en el destino.
2. **`extraer_y_limpiar_data`**: Remueve valores nulos y filtra transacciones con montos negativos (Regla de negocio).
3. **`cargar_data_postgres`**: Inyecta la data optimizada mediante conexiones directas de SQLAlchemy utilizando el puente de red de Docker.

## 📦 Cómo Ejecutar Localmente

1. Clonar el repositorio.
2. Asegurarse de estar en la carpeta del proyecto y ejecutar:
   ```bash
   docker compose up -d