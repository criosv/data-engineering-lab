from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
from sqlalchemy import create_engine

# Ruta de conexión directa al contenedor Postgres definido en tu YAML
URL_CONEXION = 'postgresql://airflow:airflow_password@postgres:5432/financial_db'

def crear_tabla_directa():
    # Creamos el motor de conexión
    engine = create_engine(URL_CONEXION)
    
    # Query SQL para asegurar que la tabla exista
    query_tabla = """
    CREATE TABLE IF NOT EXISTS transacciones_fact (
        transaccion_id INT PRIMARY KEY,
        cliente_id INT,
        monto NUMERIC(10,2),
        fecha DATE
    );
    """
    # Ejecutamos el query directamente
    with engine.connect() as conn:
        conn.execute(query_tabla)
    print("¡Tabla verificada/creada con éxito en financial_db!")

def extraer_y_limpiar_datos():
    ruta_destino = '/opt/airflow/data/transacciones_limpias.csv'
    
    # Data simulada de origen
    data_cruda = {
        'transaccion_id': [101, 102, 103, 104, 105],
        'cliente_id': [5001, 5002, 5003, 5001, 5004],
        'monto': [150.50, -20.00, 340.00, None, 89.90],
        'fecha': ['2026-06-09', '2026-06-09', '2026-06-09', '2026-06-09', '2026-06-09']
    }
    df = pd.DataFrame(data_cruda)
    
    # Limpieza básica de datos
    df_limpio = df.dropna(subset=['monto'])
    df_limpio = df_limpio[df_limpio['monto'] > 0]
    
    df_limpio.to_csv(ruta_destino, index=False)
    print("¡Archivo CSV de transacciones limpias creado con éxito!")

def cargar_csv_a_postgres():
    ruta_origen = '/opt/airflow/data/transacciones_limpias.csv'
    df = pd.read_csv(ruta_origen)
    
    engine = create_engine(URL_CONEXION)
    
    # Insertamos la data directo a la tabla
    df.to_sql('transacciones_fact', con=engine, if_exists='append', index=False)
    print("¡Datos inyectados en PostgreSQL exitosamente!")


# Definición del DAG autónomo
with DAG(
    dag_id='pipeline_integracion_financiera_v1',
    start_date=datetime(2026, 6, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    # Convertimos la primera tarea a PythonOperator para no depender de la conexión Web
    tarea_1 = PythonOperator(
        task_id='crear_tabla_postgres',
        python_callable=crear_tabla_directa
    )

    tarea_2 = PythonOperator(
        task_id='extraer_y_limpiar_data',
        python_callable=extraer_y_limpiar_datos
    )

    tarea_3 = PythonOperator(
        task_id='cargar_data_postgres',
        python_callable=cargar_csv_a_postgres
    )

    # Flujo secuencial
    tarea_1 >> tarea_2 >> tarea_3